import asyncio
import json
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import httpx
import yaml
from pipeline_ui import app as api
from pipeline_ui import konflux_activity as activity
from pipeline_ui.cluster import UpstreamError

NOW = datetime(2026, 12, 10, 3, tzinfo=timezone.utc)


def run(name="build", state=None, started=None, **extra):
    return {
        "metadata": {"name": name, "uid": name, "creationTimestamp": "2026-12-10T02:30:00Z"},
        "status": {
            "conditions": [{"type": "Succeeded", "status": state}],
            **({"startTime": started} if started else {}),
        },
        **extra,
    }


class ClassificationTests(unittest.TestCase):
    def test_requested_architectures_normalize_worker_platforms_and_preserve_exact_subsets(self):
        for platforms, expected in [
            (
                ["linux-d160-m2xlarge/amd64", "linux-d160-m2xlarge/arm64", "linux/ppc64le", "linux/s390x"],
                ["x86_64", "arm64", "ppc64le", "s390x"],
            ),
            (["linux/x86_64", "linux/ppc64le"], ["x86_64", "ppc64le"]),
            (["linux/amd64", "linux/x86_64"], ["x86_64"]),
            (["linux/aarch64"], ["arm64"]),
            (["linux/riscv64"], []),
            (["linux-m2xlarge-arm64", "arm64", "aarch64"], ["arm64"]),
            (["unknown-vm"], []),
            ([None, {}, "", "linux/"], []),
            ("linux/x86_64", []),
            ([], []),
        ]:
            candidate = run(spec={"params": [{"name": "build-platforms", "value": platforms}]})
            self.assertEqual(activity.active_build(candidate, NOW)["architectures"], expected)
        self.assertEqual(activity.active_build(run(), NOW)["architectures"], [])

    def test_kueue_priority_label_is_reported_without_guessing_missing_values(self):
        for value, expected in [
            ("build-priority-1", 1),
            ("build-priority-10", 10),
            ("custom-priority", None),
            ("", None),
        ]:
            candidate = run()
            candidate["metadata"]["labels"] = {"kueue.x-k8s.io/priority-class": value}
            build = activity.active_build(candidate, NOW)
            self.assertEqual(build["priority"], expected)
            self.assertEqual(build["priorityClass"], value)

    def test_terminal_runs_are_excluded_even_without_completion_time(self):
        for state in ("True", "False"):
            self.assertIsNone(activity.active_build(run(state=state), NOW))
        self.assertIsNone(activity.active_build(run(status={"completionTime": NOW.isoformat()}), NOW))

    def test_missing_status_is_pending_and_uses_creation_time(self):
        build = activity.active_build(run(status={}), NOW)
        self.assertEqual((build["status"], build["ageSeconds"]), ("Pending", 1800))

    def test_succeeded_condition_is_selected_by_type_and_pending_reason_is_preserved(self):
        value = run(started="2026-12-10T02:45:00Z")
        value["status"]["conditions"] = [
            {"type": "Other", "status": "False"},
            {"type": "Succeeded", "status": "Unknown"},
        ]
        build = activity.active_build(value, NOW)
        self.assertEqual((build["status"], build["ageSeconds"]), ("Running", 900))
        value["status"]["conditions"][1]["reason"] = "Pending"
        self.assertEqual(activity.active_build(value, NOW)["status"], "Pending")

    def test_cancelling_is_active_but_not_pending_or_running(self):
        self.assertEqual(activity.active_build(run(spec={"status": "Cancelled"}), NOW)["status"], "Cancelling")

    def test_invalid_dates_do_not_invent_wait_times(self):
        value = run()
        value["metadata"]["creationTimestamp"] = "invalid"
        self.assertIsNone(activity.active_build(value, NOW)["ageSeconds"])


class ReadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        capacity = patch.object(
            activity.konflux_capacity, "read_capacity", new=AsyncMock(return_value={"available": False})
        )
        capacity.start()
        self.addCleanup(capacity.stop)

    async def test_access_check_transport_failure_preserves_other_tenant_results(self):
        gateway = MagicMock(kube_json=AsyncMock(side_effect=[httpx.ConnectTimeout("Timed out"), {"items": []}]))
        good = {
            "counts": {"Running": 2, "Pending": 0, "Cancelling": 0},
            "active": 2,
            "oldestPendingSeconds": None,
            "builds": [],
        }
        with patch.object(activity, "read_tenant", new=AsyncMock(return_value=good)) as read:
            result = await activity.snapshot(gateway, ["art-acm-tenant", "art-openshift-tenant"])
        self.assertEqual(result["summary"]["active"], 2)
        self.assertEqual(result["coverage"], {"configured": 2, "available": 1, "complete": False})
        self.assertEqual(
            next(row for row in result["tenants"] if not row["available"])["error"],
            "ART tenant access could not be verified",
        )
        read.assert_awaited_once()

    async def test_scoped_workers_only_read_the_selected_authorized_tenant(self):
        gateway = MagicMock(kube_json=AsyncMock(return_value={"items": []}))
        client = MagicMock()

        @asynccontextmanager
        async def connection(_namespace):
            yield client

        good = {
            "counts": {"Running": 2, "Pending": 0, "Cancelling": 0},
            "active": 2,
            "oldestPendingSeconds": None,
            "builds": [],
        }
        usage = {
            "available": True,
            "byPlatform": [{"platform": "linux/x86_64", "local": True, "assigned": 3, "waiting": 0}],
        }
        with (
            patch.object(activity, "konflux_client", connection),
            patch.object(activity, "read_tenant", new=AsyncMock(return_value=good)),
            patch.object(activity.konflux_workers, "read_tenant", new=AsyncMock(return_value=usage)) as read_workers,
        ):
            result = await activity.snapshot(
                gateway,
                ["art-acm-tenant", "art-openshift-tenant"],
                include_worker_usage=True,
                worker_namespace="art-acm-tenant",
            )
        read_workers.assert_awaited_once_with(client, "art-acm-tenant")
        self.assertEqual(result["summary"]["active"], 4)
        self.assertEqual(result["workerUsage"]["coverage"], {"configured": 1, "available": 1, "complete": True})
        self.assertEqual(result["workerUsage"]["namespace"], "art-acm-tenant")
        self.assertEqual(result["workerUsage"]["localAssigned"], 3)
        self.assertNotIn(
            "workerUsage", next(row for row in result["tenants"] if row["artNamespace"] == "art-openshift-tenant")
        )

    async def test_denied_worker_scope_never_reads_worker_credentials_or_other_tenants_workers(self):
        async def authorize(_method, path, **_kwargs):
            if "/art-acm-tenant/" in path:
                raise UpstreamError(403, "Denied")
            return {"items": []}

        gateway = MagicMock(kube_json=AsyncMock(side_effect=authorize))
        good = {
            "counts": {"Running": 2, "Pending": 0, "Cancelling": 0},
            "active": 2,
            "oldestPendingSeconds": None,
            "builds": [],
        }
        with (
            patch.object(activity, "read_tenant", new=AsyncMock(return_value=good)),
            patch.object(activity, "konflux_client") as connection,
        ):
            result = await activity.snapshot(
                gateway,
                ["art-acm-tenant", "art-openshift-tenant"],
                include_worker_usage=True,
                worker_namespace="art-acm-tenant",
            )
        connection.assert_not_called()
        self.assertEqual(result["summary"]["active"], 2)
        self.assertEqual(result["workerUsage"]["namespace"], "art-acm-tenant")
        self.assertFalse(result["workerUsage"]["available"])
        self.assertIsNone(result["workerUsage"]["assigned"])

    async def test_ordinary_snapshots_do_not_fetch_or_return_worker_usage_or_limits(self):
        gateway = MagicMock(kube_json=AsyncMock(return_value={"items": []}))
        result = {
            "counts": {"Running": 1, "Pending": 0, "Cancelling": 0},
            "active": 1,
            "oldestPendingSeconds": None,
            "builds": [],
        }
        with (
            patch.object(activity, "read_tenant", new=AsyncMock(return_value=result)),
            patch.object(activity.konflux_workers, "read_tenant", new_callable=AsyncMock) as workers,
            patch.object(activity.konflux_capacity, "read_capacity", new_callable=AsyncMock) as capacity,
        ):
            snapshot = await activity.snapshot(gateway, ["art-acm-tenant"])
        workers.assert_not_awaited()
        capacity.assert_not_awaited()
        self.assertNotIn("workerUsage", snapshot)
        self.assertNotIn("capacity", snapshot)

    async def test_worker_coverage_is_independent_of_build_coverage(self):
        gateway = MagicMock(kube_json=AsyncMock(return_value={"items": []}))

        @asynccontextmanager
        async def connection(_namespace):
            yield MagicMock()

        good = {
            "counts": {"Running": 2, "Pending": 0, "Cancelling": 0},
            "active": 2,
            "oldestPendingSeconds": None,
            "builds": [],
        }
        usage = {
            "available": True,
            "byPlatform": [{"platform": "linux/s390x", "local": False, "assigned": 3, "waiting": 0}],
        }
        with (
            patch.object(activity, "konflux_client", connection),
            patch.object(
                activity, "read_tenant", new=AsyncMock(side_effect=[good, UpstreamError(503, "Build read failed")])
            ),
            patch.object(
                activity.konflux_workers,
                "read_tenant",
                new=AsyncMock(side_effect=[UpstreamError(503, "Worker read failed"), usage]),
            ),
        ):
            result = await activity.snapshot(
                gateway, ["art-acm-tenant", "art-openshift-tenant"], include_worker_usage=True
            )
        self.assertEqual(result["summary"]["active"], 2)
        self.assertEqual(result["coverage"]["available"], 1)
        self.assertEqual(result["workerUsage"]["assigned"], 3)
        self.assertEqual(result["workerUsage"]["coverage"], {"configured": 2, "available": 1, "complete": False})
        self.assertEqual(result["workerUsage"]["errors"], [{"name": "ACM / MCE", "error": "Worker read failed"}])

    async def test_denied_art_tenant_never_reads_worker_credentials(self):
        gateway = MagicMock(kube_json=AsyncMock(side_effect=UpstreamError(403, "Denied")))
        with patch.object(activity, "konflux_client") as connection:
            result = await activity.snapshot(gateway, ["art-acm-tenant"], include_worker_usage=True)
        connection.assert_not_called()
        self.assertFalse(result["workerUsage"]["available"])
        self.assertIsNone(result["workerUsage"]["assigned"])

    async def read(self, pages):
        client = MagicMock()
        client.get = AsyncMock(side_effect=[httpx.Response(200, json=page) for page in pages])

        @asynccontextmanager
        async def connection(_namespace):
            yield client

        with patch.object(activity, "konflux_client", connection):
            result = await activity.read_tenant("ocp-art-tenant", NOW)
        return result, client

    async def test_all_pages_are_counted_with_uid_deduplication_and_completed_runs_excluded(self):
        first = run("one", "Unknown", started="2026-12-10T02:45:00Z")
        second = run("two", "Unknown")
        result, client = await self.read(
            [
                {"items": [first, run("done", "True")], "metadata": {"continue": "next"}},
                {"items": [first, second], "metadata": {}},
            ]
        )
        self.assertEqual(result["active"], 2)
        self.assertEqual(result["counts"], {"Running": 1, "Pending": 1, "Cancelling": 0})
        self.assertEqual(result["oldestPendingSeconds"], 1800)
        self.assertEqual(result["builds"][0]["name"], "two")
        self.assertEqual(client.get.call_args_list[1].kwargs["params"]["continue"], "next")
        self.assertEqual(client.get.call_args.kwargs["params"]["labelSelector"], activity.BUILD_SELECTOR)

    async def test_repeated_pagination_is_reported_instead_of_hanging(self):
        with self.assertRaises(UpstreamError):
            await self.read(
                [{"items": [], "metadata": {"continue": "same"}}, {"items": [], "metadata": {"continue": "same"}}]
            )

    async def test_all_active_details_are_available_for_priority_and_time_sorting(self):
        result, _client = await self.read([{"items": [run(str(index)) for index in range(1003)]}])
        self.assertEqual(result["active"], 1003)
        self.assertEqual(len(result["builds"]), 1003)
        self.assertFalse(result["detailsTruncated"])

    async def test_partial_failure_discards_incomplete_tenant_counts(self):
        gateway = MagicMock(kube_json=AsyncMock(return_value={"items": []}))
        good = {
            "counts": {"Running": 2, "Pending": 3, "Cancelling": 0},
            "active": 5,
            "oldestPendingSeconds": 9,
            "builds": [],
        }
        with patch.object(
            activity, "read_tenant", new_callable=AsyncMock, side_effect=[good, UpstreamError(503, "Unavailable")]
        ):
            result = await activity.snapshot(gateway, ["art-openshift-tenant", "art-acm-tenant"])
        self.assertEqual(result["summary"]["active"], 5)
        self.assertEqual(result["coverage"], {"configured": 2, "available": 1, "complete": False})
        failed = next(row for row in result["tenants"] if not row["available"])
        self.assertNotIn("counts", failed)
        self.assertEqual(result["tenants"][0]["namespace"], "ocp-art-tenant")
        self.assertEqual(
            result["tenants"][0]["consoleUrl"],
            f"{activity.CONSOLE_URL}/k8s/ns/ocp-art-tenant/tekton.dev~v1~PipelineRun",
        )

    async def test_denied_art_tenant_never_uses_service_credentials_and_honors_impersonation_gateway(self):
        gateway = MagicMock(kube_json=AsyncMock(side_effect=UpstreamError(403, "Denied")))
        with patch.object(activity, "read_tenant", new_callable=AsyncMock) as read:
            result = await activity.snapshot(gateway, ["art-acm-tenant"])
        read.assert_not_awaited()
        self.assertFalse(result["coverage"]["complete"])
        self.assertNotIn("builds", result["tenants"][0])

    async def test_expired_art_session_propagates_for_existing_login_recovery(self):
        gateway = MagicMock(kube_json=AsyncMock(side_effect=UpstreamError(401, "Expired")))
        with self.assertRaises(UpstreamError) as error:
            await activity.snapshot(gateway, ["art-acm-tenant"])
        self.assertEqual(error.exception.status, 401)

    async def test_invalid_access_json_preserves_other_tenants_without_service_reads(self):
        gateway = MagicMock(kube_json=AsyncMock(side_effect=[ValueError("Invalid JSON"), {"items": []}]))
        good = {
            "counts": {"Running": 1, "Pending": 0, "Cancelling": 0},
            "active": 1,
            "builds": [],
            "oldestPendingSeconds": None,
        }
        with patch.object(activity, "read_tenant", new=AsyncMock(return_value=good)) as read:
            result = await activity.snapshot(gateway, ["art-acm-tenant", "art-quay-tenant"])
        self.assertEqual(result["summary"]["active"], 1)
        self.assertEqual(result["coverage"]["available"], 1)
        self.assertEqual(
            next(r for r in result["tenants"] if not r["available"])["error"], "ART tenant access could not be verified"
        )
        self.assertEqual(read.await_args.args[0], "art-quay-tenant")
        read.assert_awaited_once()

    async def test_fatal_access_error_cancels_and_awaits_sibling_reads(self):
        started, worker_started = asyncio.Event(), asyncio.Event()
        cancelled, worker_cancelled = asyncio.Event(), asyncio.Event()

        async def access(_method, path, **_kwargs):
            if "art-quay-tenant" in path:
                await started.wait()
                await worker_started.wait()
                raise UpstreamError(401, "Expired")
            return {"items": []}

        async def blocked_read(*_args):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        async def blocked_worker(*_args):
            worker_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                worker_cancelled.set()

        @asynccontextmanager
        async def connection(_namespace):
            yield MagicMock()

        gateway = MagicMock(kube_json=AsyncMock(side_effect=access))
        with (
            patch.object(activity, "read_tenant", new=AsyncMock(side_effect=blocked_read)),
            patch.object(activity, "konflux_client", connection),
            patch.object(activity.konflux_workers, "read_tenant", new=AsyncMock(side_effect=blocked_worker)),
        ):
            with self.assertRaises(UpstreamError) as error:
                await activity.snapshot(gateway, ["art-acm-tenant", "art-quay-tenant"], include_worker_usage=True)
        self.assertEqual(error.exception.status, 401)
        self.assertTrue(cancelled.is_set())
        self.assertTrue(worker_cancelled.is_set())

    async def test_deadline_keeps_each_completed_read_when_its_partner_is_unfinished(self):
        good = {
            "counts": {"Running": 1, "Pending": 0, "Cancelling": 0},
            "active": 1,
            "builds": [],
            "oldestPendingSeconds": None,
        }
        usage = {
            "available": True,
            "byPlatform": [{"platform": "linux/x86_64", "local": True, "assigned": 3, "waiting": 0}],
        }
        wait = asyncio.wait
        for slow_builds in (True, False):
            started, completed, cleaned = asyncio.Event(), asyncio.Event(), asyncio.Event()

            async def blocked(*_args):
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cleaned.set()

            async def ready(*_args):
                completed.set()
                return usage if slow_builds else good

            async def cutoff(tasks, **_kwargs):
                await asyncio.wait_for(started.wait(), 5)
                await asyncio.wait_for(completed.wait(), 5)
                return await wait(tasks, timeout=0, return_when=asyncio.FIRST_EXCEPTION)

            @asynccontextmanager
            async def connection(_namespace):
                yield MagicMock()

            with (
                patch.object(activity.asyncio, "wait", side_effect=cutoff),
                patch.object(activity, "konflux_client", connection),
                patch.object(activity, "read_tenant", new=AsyncMock(side_effect=blocked if slow_builds else ready)),
                patch.object(
                    activity.konflux_workers,
                    "read_tenant",
                    new=AsyncMock(side_effect=ready if slow_builds else blocked),
                ),
            ):
                result = await activity.snapshot(
                    MagicMock(kube_json=AsyncMock(return_value={"items": []})),
                    ["art-acm-tenant"],
                    include_worker_usage=True,
                    worker_namespace="art-acm-tenant",
                    deadline=float("inf"),
                )
            self.assertTrue(cleaned.is_set())
            self.assertEqual(result["coverage"]["complete"], not slow_builds)
            self.assertEqual(result["workerUsage"]["coverage"]["complete"], slow_builds)
            if slow_builds:
                self.assertEqual(result["workerUsage"]["localAssigned"], 3)
                self.assertIsNone(result["summary"]["active"])
            else:
                self.assertEqual(result["summary"]["active"], 1)
                self.assertIsNone(result["workerUsage"]["localAssigned"])

    async def test_snapshot_deadline_preserves_completed_rows_and_drains_queued_reads(self):
        selected = list(activity.TENANTS)[:6]
        entered, cleaned = [], []
        ready = asyncio.Event()
        good = {
            "counts": {"Running": 1, "Pending": 0, "Cancelling": 0},
            "active": 1,
            "builds": [],
            "oldestPendingSeconds": None,
        }
        wait = asyncio.wait

        async def read(namespace, _now):
            entered.append(namespace)
            if len(entered) == 5:
                ready.set()
            if namespace == activity.TENANTS[selected[0]][0]:
                return good
            try:
                await asyncio.Event().wait()
            finally:
                cleaned.append(namespace)

        async def cutoff(tasks, **_kwargs):
            await asyncio.wait_for(ready.wait(), 5)
            return await wait(tasks, timeout=0, return_when=asyncio.FIRST_EXCEPTION)

        with (
            patch.object(activity.asyncio, "wait", side_effect=cutoff),
            patch.object(activity, "read_tenant", new=AsyncMock(side_effect=read)),
        ):
            result = await activity.snapshot(
                MagicMock(kube_json=AsyncMock(return_value={"items": []})), selected, deadline=float("inf")
            )
        self.assertEqual(result["coverage"], {"configured": 6, "available": 1, "complete": False})
        self.assertEqual(result["summary"]["active"], 1)
        self.assertEqual(len(entered), 5)
        self.assertEqual(len(cleaned), 4)
        self.assertTrue(all("deadline" in row["error"] for row in result["tenants"] if not row["available"]))

    async def test_each_child_rechecks_cutoff_after_it_has_been_queued(self):
        loop = asyncio.get_running_loop()
        clock = [loop.time()]
        deadline = clock[0] + 0.01
        gather = activity.gather_owned

        async def delayed(*coroutines):
            clock[0] = deadline + 0.01
            return await gather(*coroutines)

        with (
            patch.object(loop, "time", side_effect=lambda: clock[0]),
            patch.object(activity, "gather_owned", side_effect=delayed),
            patch.object(activity, "read_tenant", new_callable=AsyncMock) as read,
            patch.object(activity, "konflux_client") as credentials,
        ):
            result = await activity.snapshot(
                MagicMock(kube_json=AsyncMock(return_value={"items": []})),
                ["art-acm-tenant"],
                include_worker_usage=True,
                deadline=deadline,
            )
        read.assert_not_awaited()
        credentials.assert_not_called()
        self.assertFalse(result["coverage"]["complete"])
        self.assertFalse(result["workerUsage"]["coverage"]["complete"])

    async def test_malformed_detailed_access_response_never_reads_service_credentials(self):
        for access in ({}, [], None, {"items": None}):
            with (
                self.subTest(access=access),
                patch.object(activity, "read_tenant", new_callable=AsyncMock) as read,
                patch.object(activity, "konflux_client") as credentials,
            ):
                result = await activity.snapshot(
                    MagicMock(kube_json=AsyncMock(return_value=access)), ["art-acm-tenant"], include_worker_usage=True
                )
            read.assert_not_awaited()
            credentials.assert_not_called()
            self.assertFalse(result["coverage"]["complete"])

    async def test_active_builds_without_usable_identity_do_not_produce_complete_counts(self):
        for identity in (None, True, 42, {}, ["invalid"], "   "):
            candidate = run()
            candidate["metadata"] = {"uid": identity, "creationTimestamp": "2026-12-10T02:30:00Z"}
            with self.subTest(identity=identity), self.assertRaises(ValueError):
                await self.read([{"items": [candidate, candidate]}])

    async def test_results_finishing_synchronous_work_after_cutoff_are_not_published(self):
        good = {
            "active": 0,
            "counts": {"Running": 0, "Pending": 0, "Cancelling": 0},
            "builds": [],
            "oldestPendingSeconds": None,
        }
        usage = {"available": True, "byPlatform": []}
        for late in ("builds", "workers", "capacity"):
            loop = asyncio.get_running_loop()
            clock = [loop.time()]
            deadline = clock[0] + 1

            async def build_read(*_args):
                if late == "builds":
                    clock[0] = deadline + 1
                return good

            async def worker_read(*_args):
                if late == "workers":
                    clock[0] = deadline + 1
                return usage

            async def capacity_read():
                if late == "capacity":
                    clock[0] = deadline + 1
                return {"available": True, "byPlatform": []}

            @asynccontextmanager
            async def connection(_namespace):
                yield MagicMock()

            with (
                self.subTest(late=late),
                patch.object(loop, "time", side_effect=lambda: clock[0]),
                patch.object(activity, "read_tenant", side_effect=build_read),
                patch.object(activity, "konflux_client", connection),
                patch.object(activity.konflux_workers, "read_tenant", side_effect=worker_read),
                patch.object(activity.konflux_capacity, "read_capacity", side_effect=capacity_read),
            ):
                result = await activity.snapshot(
                    MagicMock(kube_json=AsyncMock(return_value={"items": []})),
                    ["art-acm-tenant"],
                    include_worker_usage=True,
                    deadline=deadline,
                )
            if late == "capacity":
                self.assertFalse(result["capacity"]["available"])
            else:
                key = "coverage" if late == "builds" else "workerUsage"
                self.assertFalse(result[key]["available"])
                if late == "workers":
                    self.assertTrue(result["coverage"]["complete"])

    async def test_authorization_finishing_after_cutoff_never_dispatches_service_reads(self):
        for worker_usage in (False, True):
            loop = asyncio.get_running_loop()
            clock = [loop.time()]
            deadline = clock[0] + 0.01

            async def access(*_args, **_kwargs):
                clock[0] = deadline + 0.01
                return {"items": []}

            with (
                self.subTest(workers=worker_usage),
                patch.object(loop, "time", side_effect=lambda: clock[0]),
                patch.object(activity, "read_tenant", new_callable=AsyncMock) as read,
                patch.object(activity, "gather_owned", new_callable=AsyncMock) as paired,
                patch.object(activity, "konflux_client") as credentials,
            ):
                result = await activity.snapshot(
                    MagicMock(kube_json=AsyncMock(side_effect=access)),
                    ["art-acm-tenant"],
                    include_worker_usage=worker_usage,
                    deadline=deadline,
                )
            read.assert_not_awaited()
            paired.assert_not_awaited()
            credentials.assert_not_called()
            self.assertEqual(result["coverage"], {"configured": 1, "available": 0, "complete": False})

    async def test_missing_mapping_is_an_explicit_unavailable_tenant(self):
        with patch.object(activity, "read_tenant", new_callable=AsyncMock) as read:
            result = await activity.snapshot(
                MagicMock(kube_json=AsyncMock(return_value={"items": []})), ["art-new-tenant"]
            )
        read.assert_not_awaited()
        self.assertEqual(result["coverage"], {"configured": 1, "available": 0, "complete": False})
        self.assertIn("mapping", result["tenants"][0]["error"])

    async def test_pending_age_uses_snapshot_completion_including_runs_created_during_collection(self):
        times = iter([NOW, NOW + timedelta(seconds=50)])

        class Clock(datetime):
            @classmethod
            def now(cls, _zone=None):
                return next(times)

        good = {
            "counts": {"Running": 1, "Pending": 1, "Cancelling": 0},
            "active": 2,
            "builds": [],
            "oldestPendingSeconds": 0,
            "oldestPendingCreated": (NOW + timedelta(seconds=10)).isoformat(),
        }
        pending = run("new")
        pending["metadata"]["creationTimestamp"] = (NOW + timedelta(seconds=10)).isoformat()
        running = run("started", started=(NOW + timedelta(seconds=20)).isoformat())
        good["builds"] = [activity.active_build(pending, NOW), activity.active_build(running, NOW)]
        with (
            patch.object(activity, "datetime", Clock),
            patch.object(activity, "read_tenant", new=AsyncMock(return_value=good)),
        ):
            result = await activity.snapshot(
                MagicMock(kube_json=AsyncMock(return_value={"items": []})), ["art-acm-tenant"]
            )
        self.assertEqual(
            {build["name"]: build["ageSeconds"] for build in result["tenants"][0]["builds"]}, {"new": 40, "started": 30}
        )
        self.assertEqual(result["summary"]["oldestPendingSeconds"], 40)
        self.assertEqual(result["tenants"][0]["oldestPendingSeconds"], 40)
        self.assertEqual(result["fetchedAt"], (NOW + timedelta(seconds=50)).isoformat())

    async def test_owned_child_reads_are_cancelled_and_drained_on_unexpected_failure(self):
        started, cleaned = asyncio.Event(), asyncio.Event()

        async def blocked():
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaned.set()

        async def failed():
            await started.wait()
            raise RuntimeError("Unexpected failure")

        with self.assertRaises(RuntimeError):
            await activity.gather_owned(blocked(), failed())
        self.assertTrue(cleaned.is_set())

    async def test_malformed_and_missing_pipeline_pages_are_rejected_without_partial_counts(self):
        for page in (
            {},
            [],
            {"items": None},
            {"items": [], "metadata": None},
            *({"items": [], "metadata": {"continue": token}} for token in (False, None, 0, [], {})),
        ):
            with self.subTest(page=page), self.assertRaises(ValueError):
                await self.read([{"items": [run("first")], "metadata": {"continue": "next"}}, page])
        result, _ = await self.read([{"items": []}])
        self.assertEqual(result["active"], 0)

    async def test_no_readable_tenants_have_unknown_totals(self):
        gateway = MagicMock(kube_json=AsyncMock(side_effect=UpstreamError(403, "Denied")))
        result = await activity.snapshot(gateway, ["art-acm-tenant"])
        self.assertIsNone(result["summary"]["active"])
        self.assertEqual(result["summary"]["counts"], dict.fromkeys(("Running", "Pending", "Cancelling")))


class SharedLoadTests(unittest.IsolatedAsyncioTestCase):
    async def test_tenant_viewer_gets_shared_totals_without_other_tenant_details(self):
        async def access(_method, path, **_kwargs):
            if "/art-acm-tenant/" not in path:
                raise UpstreamError(403, "Denied")
            return {"items": []}

        async def builds(namespace, _now):
            running, pending = (1, 10) if namespace == "art-acm-tenant" else (5, 20)
            return {
                "counts": {"Running": running, "Pending": pending, "Cancelling": 0},
                "active": running + pending,
                "oldestPendingSeconds": None,
                "builds": [
                    {
                        "name": "secret-build-" + namespace,
                        "component": "secret-component",
                        "uid": "secret-uid",
                        "status": "Running",
                        "started": "2026-12-10T02:00:00Z",
                        "architectures": ["x86_64", "s390x"] if namespace == "art-acm-tenant" else ["x86_64"],
                    },
                    *[
                        {"name": str(index), "status": state, "architectures": []}
                        for state, size in (("Running", running - 1), ("Pending", pending))
                        for index in range(size)
                    ],
                ],
            }

        async def workers(_client, namespace):
            return {
                "available": True,
                "byPlatform": [
                    {
                        "platform": "linux/x86_64",
                        "local": True,
                        "assigned": 3 if namespace == "art-acm-tenant" else 7,
                        "waiting": 0,
                    }
                ],
            }

        @asynccontextmanager
        async def connection(_namespace):
            yield MagicMock()

        gateway = MagicMock(kube_json=AsyncMock(side_effect=access))
        names = ("art-acm-tenant", "art-openshift-tenant")
        with (
            patch.object(activity, "konflux_client", connection),
            patch.object(activity, "read_tenant", new=AsyncMock(side_effect=builds)) as read,
            patch.object(activity.konflux_workers, "read_tenant", new=AsyncMock(side_effect=workers)),
            patch.object(
                activity.konflux_capacity,
                "read_capacity",
                new=AsyncMock(
                    return_value={
                        "available": True,
                        "minimum": 40,
                        "byArchitecture": [
                            {"architecture": "x86_64", "slots": 40},
                            {"architecture": "ppc64le", "slots": 104},
                            {"architecture": "s390x", "slots": 120},
                        ],
                    }
                ),
            ),
        ):
            shared = await activity.shared_load(gateway, "art-acm-tenant", names)
            self.assertEqual(read.await_count, 2)
            gateway.kube_json.assert_awaited_once()
            self.assertEqual(shared["summary"]["counts"], {"Running": 6, "Pending": 30, "Cancelling": 0})
            self.assertEqual(shared["workerUsage"]["localAssigned"], 10)
            self.assertEqual(shared["coverage"], {"configured": 2, "available": 2, "complete": True})
            self.assertEqual(shared["scope"], "tracked-art-tenants")
            self.assertEqual(shared["capacity"], {"available": True, "minimum": 40, "ibmMinimum": 104})
            self.assertEqual(
                shared["summary"]["byBuildType"],
                {
                    "multiArch": {"Running": 1, "Pending": 0, "Cancelling": 0},
                    "singleArch": {"Running": 1, "Pending": 0, "Cancelling": 0},
                    "unreported": {"Running": 4, "Pending": 30, "Cancelling": 0},
                },
            )
            self.assertNotIn("tenants", shared)
            raw = json.dumps(shared)
            for private in (
                "secret-build",
                "secret-component",
                "secret-uid",
                "art-acm-tenant",
                "ocp-art-tenant",
                "art-openshift-tenant",
            ):
                self.assertNotIn(private, raw)
            detailed = await activity.snapshot(gateway, names)
        denied = next(row for row in detailed["tenants"] if row["artNamespace"] == "art-openshift-tenant")
        self.assertFalse(denied["available"])
        self.assertNotIn("builds", denied)
        self.assertEqual(detailed["summary"]["counts"]["Running"], 1)

    async def test_shared_coverage_errors_do_not_disclose_tenant_names(self):
        gateway = MagicMock(kube_json=AsyncMock(return_value={"items": []}))
        with (
            patch.object(activity, "konflux_client"),
            patch.object(
                activity.konflux_workers,
                "read_tenant",
                new=AsyncMock(return_value={"available": False, "error": "secret-tenant-name"}),
            ),
            patch.object(activity, "read_tenant", new=AsyncMock(side_effect=UpstreamError(503, "secret-tenant-name"))),
            patch.object(activity.konflux_capacity, "read_capacity", new=AsyncMock(return_value={"available": False})),
        ):
            result = await activity.shared_load(gateway, "art-acm-tenant", ["art-acm-tenant"])
        self.assertFalse(result["coverage"]["complete"])
        self.assertFalse(result["workerUsage"]["coverage"]["complete"])
        self.assertNotIn("art-acm-tenant", json.dumps(result))
        self.assertNotIn("secret-tenant-name", json.dumps(result))
        self.assertIsNone(result["summary"]["active"])
        for counts in result["summary"]["byBuildType"].values():
            self.assertEqual(counts, dict.fromkeys(("Running", "Pending", "Cancelling")))

    async def test_architecture_split_uses_deduplicated_runs_and_excludes_unavailable_tenants(self):
        candidates = [
            run(
                "multi",
                "Unknown",
                started="2026-12-10T02:45:00Z",
                spec={"params": [{"name": "build-platforms", "value": ["linux/amd64", "linux/s390x"]}]},
            ),
            run(
                "single",
                "Unknown",
                spec={"params": [{"name": "build-platforms", "value": ["linux/amd64", "linux/x86_64"]}]},
            ),
            run(
                "ibm-single",
                "Unknown",
                started="2026-12-10T02:45:00Z",
                spec={"params": [{"name": "build-platforms", "value": ["linux/ppc64le"]}]},
            ),
            run(
                "cancel",
                "Unknown",
                spec={
                    "status": "Cancelled",
                    "params": [{"name": "build-platforms", "value": ["linux/arm64", "linux/s390x"]}],
                },
            ),
            run("unreported", "Unknown"),
        ]
        client = MagicMock(
            get=AsyncMock(
                side_effect=[
                    httpx.Response(200, json={"items": candidates[:2], "metadata": {"continue": "next"}}),
                    httpx.Response(200, json={"items": candidates + [run("done", "True")], "metadata": {}}),
                ]
            )
        )

        @asynccontextmanager
        async def connection(namespace):
            if namespace != "art-acm-tenant":
                raise UpstreamError(503, "Unavailable")
            yield client

        with (
            patch.object(activity, "konflux_client", connection),
            patch.object(
                activity.konflux_workers,
                "read_tenant",
                new=AsyncMock(return_value={"available": True, "byPlatform": []}),
            ),
            patch.object(
                activity.konflux_capacity,
                "read_capacity",
                new=AsyncMock(
                    return_value={
                        "available": True,
                        "minimum": 104,
                        "byArchitecture": [{"architecture": "ppc64le", "slots": 104}],
                    }
                ),
            ),
        ):
            result = await activity.shared_load(
                MagicMock(kube_json=AsyncMock(return_value={"items": []})),
                "art-acm-tenant",
                ["art-acm-tenant", "art-openshift-tenant"],
            )
        self.assertEqual(result["coverage"]["available"], 1)
        self.assertEqual(
            result["summary"]["byBuildType"],
            {
                "multiArch": {"Running": 1, "Pending": 0, "Cancelling": 1},
                "singleArch": {"Running": 1, "Pending": 1, "Cancelling": 0},
                "unreported": {"Running": 0, "Pending": 1, "Cancelling": 0},
            },
        )
        self.assertEqual(result["summary"]["counts"], {"Running": 2, "Pending": 2, "Cancelling": 1})
        self.assertIsNone(result["capacity"]["ibmMinimum"])

    async def test_aggregate_service_reads_require_successful_tenant_authorization(self):
        for denied in (
            UpstreamError(403, "Denied"),
            UpstreamError(401, "Expired"),
            ValueError("Bad JSON"),
            httpx.ConnectTimeout("Timeout"),
        ):
            gateway = MagicMock(kube_json=AsyncMock(side_effect=denied))
            with self.subTest(error=type(denied)), patch.object(activity, "_snapshot", new_callable=AsyncMock) as read:
                with self.assertRaises(UpstreamError):
                    await activity.shared_load(gateway, "art-acm-tenant", ["art-acm-tenant", "art-openshift-tenant"])
                read.assert_not_awaited()
        for malformed in (None, {}, [], {"items": None}):
            with self.subTest(response=malformed), patch.object(activity, "_snapshot", new_callable=AsyncMock) as read:
                with self.assertRaises(UpstreamError):
                    await activity.shared_load(
                        MagicMock(kube_json=AsyncMock(return_value=malformed)), "art-acm-tenant", ["art-acm-tenant"]
                    )
                read.assert_not_awaited()

    async def test_expired_shared_cutoff_never_starts_authorization_or_service_reads(self):
        gateway = MagicMock(kube_json=AsyncMock())
        with patch.object(activity, "_snapshot", new_callable=AsyncMock) as read:
            with self.assertRaises(UpstreamError) as error:
                await activity.shared_load(
                    gateway, "art-acm-tenant", ["art-acm-tenant"], deadline=asyncio.get_running_loop().time() - 1
                )
            self.assertEqual(error.exception.status, 503)
        gateway.kube_json.assert_not_awaited()
        read.assert_not_awaited()

    async def test_shared_probe_timeout_is_cancelled_before_service_collection(self):
        started, cleaned = asyncio.Event(), asyncio.Event()

        async def probe(*_args, **_kwargs):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaned.set()

        deadline = asyncio.get_running_loop().time() + 60
        timeout = asyncio.timeout(None)
        with (
            patch.object(activity.asyncio, "timeout_at", return_value=timeout) as timeout_at,
            patch.object(activity, "_snapshot", new_callable=AsyncMock) as read,
        ):
            task = asyncio.create_task(
                activity.shared_load(
                    MagicMock(kube_json=AsyncMock(side_effect=probe)),
                    "art-acm-tenant",
                    ["art-acm-tenant"],
                    deadline=deadline,
                )
            )
            await asyncio.wait_for(started.wait(), 5)
            timeout.reschedule(asyncio.get_running_loop().time() - 1)
            with self.assertRaises(UpstreamError) as error:
                await asyncio.wait_for(task, 5)
            self.assertEqual(error.exception.status, 503)
            timeout_at.assert_called_once_with(deadline)
            self.assertTrue(cleaned.is_set())
            read.assert_not_awaited()


class CredentialsTests(unittest.IsolatedAsyncioTestCase):
    async def test_unmapped_names_cannot_reach_the_filesystem_or_fallback(self):
        for namespace in (
            "../config",
            "/etc/passwd",
            "art-acm-tenant/../../config",
            "..\\config",
            "%2e%2e%2fconfig",
            "art-acm-tenant%2f..%2fconfig",
            "art-acm-tenant\x00",
            "unknown-tenant",
            "art-openshift-tenant",
            "",
        ):
            with (
                self.subTest(namespace=namespace),
                patch.dict(
                    "os.environ",
                    {
                        "KONFLUX_ACTIVITY_KUBECONFIG_DIR": "/credentials",
                        "KONFLUX_ACTIVITY_KUBECONFIG": "/fallback/config",
                    },
                ),
                patch.object(activity, "Path") as path,
                patch.object(activity.httpx, "AsyncClient") as client,
            ):
                with self.assertRaises(UpstreamError) as error:
                    async with activity.konflux_client(namespace):
                        self.fail("An unmapped namespace was accepted")
                self.assertEqual(error.exception.status, 503)
                path.assert_not_called()
                client.assert_not_called()

    async def test_unsafe_mapped_filenames_are_rejected_before_filesystem_access(self):
        for filename in ("../config", "/etc/passwd", "tenant/config", "tenant\\config", "..", "tenant\n", "a" * 64):
            with (
                self.subTest(filename=filename),
                patch.dict("os.environ", {"KONFLUX_ACTIVITY_KUBECONFIG_DIR": "/credentials"}),
                patch.object(activity, "TENANTS", {"art-test-tenant": (filename, "Test")}),
                patch.object(activity, "Path") as path,
                patch.object(activity.httpx, "AsyncClient") as client,
            ):
                with self.assertRaises(UpstreamError) as error:
                    async with activity.konflux_client(filename):
                        self.fail("An unsafe credential filename was accepted")
                self.assertEqual(error.exception.status, 503)
                path.assert_not_called()
                client.assert_not_called()

    async def test_mapped_tenants_load_their_directory_credentials(self):
        config = yaml.safe_dump(
            {
                "current-context": "monitor",
                "contexts": [{"name": "monitor", "context": {"cluster": "konflux", "user": "reader"}}],
                "clusters": [{"name": "konflux", "cluster": {"server": activity.API_URL}}],
                "users": [{"name": "reader", "user": {"token": "test-secret"}}],
            }
        )
        with TemporaryDirectory() as directory:
            for namespace, _name in activity.TENANTS.values():
                with self.subTest(namespace=namespace):
                    (Path(directory) / namespace).write_text(config)
                    with (
                        patch.dict("os.environ", {"KONFLUX_ACTIVITY_KUBECONFIG_DIR": directory}),
                        patch.object(activity.httpx, "AsyncClient") as client,
                    ):
                        async with activity.konflux_client(namespace):
                            pass
                        self.assertEqual(client.call_args.kwargs["headers"]["Authorization"], "Bearer test-secret")

    async def test_explicit_kubeconfig_ca_is_a_verified_trust_anchor(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "config"
            path.write_text(
                yaml.safe_dump(
                    {
                        "current-context": "monitor",
                        "contexts": [{"name": "monitor", "context": {"cluster": "konflux", "user": "reader"}}],
                        "clusters": [
                            {
                                "name": "konflux",
                                "cluster": {"server": activity.API_URL, "certificate-authority-data": "dGVzdC1jYQ=="},
                            }
                        ],
                        "users": [{"name": "reader", "user": {"token": "test-secret"}}],
                    }
                )
            )
            context = MagicMock(verify_flags=0)
            with (
                patch.dict(
                    "os.environ",
                    {
                        "KONFLUX_ACTIVITY_KUBECONFIG": str(path),
                        "KONFLUX_ACTIVITY_KUBECONFIG_DIR": "",
                        "KONFLUX_ACTIVITY_CA_FILE": "",
                    },
                ),
                patch.object(activity.ssl, "create_default_context", return_value=context) as tls,
                patch.object(activity.httpx, "AsyncClient") as client,
            ):
                async with activity.konflux_client("art-acm-tenant"):
                    pass
            tls.assert_called_once_with(cadata="test-ca")
            self.assertTrue(context.verify_flags & activity.ssl.VERIFY_X509_PARTIAL_CHAIN)
            self.assertIs(client.call_args.kwargs["verify"], context)

    async def test_service_credentials_are_scoped_to_the_expected_verified_endpoint(self):
        for cluster in (
            {"server": None},
            {"server": 123},
            {"server": "https://unexpected.example"},
            {"server": activity.API_URL, "insecure-skip-tls-verify": True},
        ):
            with TemporaryDirectory() as directory:
                path = Path(directory) / "config"
                path.write_text(
                    yaml.safe_dump(
                        {
                            "current-context": "monitor",
                            "contexts": [{"name": "monitor", "context": {"cluster": "konflux", "user": "reader"}}],
                            "clusters": [{"name": "konflux", "cluster": cluster}],
                            "users": [{"name": "reader", "user": {"token": "test-secret"}}],
                        }
                    )
                )
                with (
                    patch.dict(
                        "os.environ",
                        {
                            "KONFLUX_ACTIVITY_KUBECONFIG": str(path),
                            "KONFLUX_ACTIVITY_KUBECONFIG_DIR": "",
                            "KONFLUX_ACTIVITY_CA_FILE": "",
                        },
                    ),
                    patch.object(activity.httpx, "AsyncClient") as client,
                ):
                    with self.assertRaises(UpstreamError) as error:
                        async with activity.konflux_client("art-acm-tenant"):
                            self.fail("An unexpected cluster was accepted")
                    self.assertEqual(error.exception.status, 503)
                    self.assertNotIn("test-secret", error.exception.message)
                    client.assert_not_called()

    async def test_invalid_user_entries_are_sanitized_and_token_files_remain_supported(self):
        for user in (None, [], "invalid", {"token": 123}, {"tokenFile": "token"}):
            with self.subTest(user=user), TemporaryDirectory() as directory:
                path = Path(directory) / "config"
                (Path(directory) / "token").write_text("test-secret\n")
                path.write_text(
                    yaml.safe_dump(
                        {
                            "current-context": "monitor",
                            "contexts": [{"name": "monitor", "context": {"cluster": "konflux", "user": "reader"}}],
                            "clusters": [{"name": "konflux", "cluster": {"server": activity.API_URL}}],
                            "users": [{"name": "reader", "user": user}],
                        }
                    )
                )
                with (
                    patch.dict(
                        "os.environ",
                        {
                            "KONFLUX_ACTIVITY_KUBECONFIG": str(path),
                            "KONFLUX_ACTIVITY_KUBECONFIG_DIR": "",
                            "KONFLUX_ACTIVITY_CA_FILE": "",
                        },
                    ),
                    patch.object(activity.httpx, "AsyncClient") as client,
                ):
                    if isinstance(user, dict) and "tokenFile" in user:
                        async with activity.konflux_client("art-acm-tenant"):
                            pass
                        self.assertEqual(client.call_args.kwargs["headers"]["Authorization"], "Bearer test-secret")
                    else:
                        with self.assertRaises(UpstreamError) as error:
                            async with activity.konflux_client("art-acm-tenant"):
                                self.fail("Invalid user was accepted")
                        self.assertEqual(error.exception.status, 503)
                        self.assertNotIn("test-secret", error.exception.message)
                        client.assert_not_called()

    async def test_token_file_precedes_inline_token_and_falls_back_when_unreadable(self):
        for file_value, inline, expected in (
            ("rotated-token\n", "stale-token", "rotated-token"),
            (None, "inline-token", "inline-token"),
            ("", "inline-token", "inline-token"),
            (None, None, None),
        ):
            with self.subTest(file=file_value, inline=bool(inline)), TemporaryDirectory() as directory:
                path = Path(directory) / "config"
                if file_value is not None:
                    (path.parent / "token").write_text(file_value)
                user = {"tokenFile": "token", **({"token": inline} if inline else {})}
                path.write_text(
                    yaml.safe_dump(
                        {
                            "current-context": "monitor",
                            "contexts": [{"name": "monitor", "context": {"cluster": "konflux", "user": "reader"}}],
                            "clusters": [{"name": "konflux", "cluster": {"server": activity.API_URL}}],
                            "users": [{"name": "reader", "user": user}],
                        }
                    )
                )
                with (
                    patch.dict(
                        "os.environ",
                        {
                            "KONFLUX_ACTIVITY_KUBECONFIG": str(path),
                            "KONFLUX_ACTIVITY_KUBECONFIG_DIR": "",
                            "KONFLUX_ACTIVITY_CA_FILE": "",
                        },
                    ),
                    patch.object(activity.httpx, "AsyncClient") as client,
                ):
                    if expected is None:
                        with self.assertRaises(UpstreamError) as error:
                            async with activity.konflux_client("art-acm-tenant"):
                                self.fail("Missing credentials were accepted")
                        self.assertEqual(error.exception.status, 503)
                        client.assert_not_called()
                    else:
                        async with activity.konflux_client("art-acm-tenant"):
                            pass
                        self.assertEqual(client.call_args.kwargs["headers"]["Authorization"], f"Bearer {expected}")
                        (path.parent / "token").write_text("next-rotation")
                        async with activity.konflux_client("art-acm-tenant"):
                            pass
                        self.assertEqual(client.call_args.kwargs["headers"]["Authorization"], "Bearer next-rotation")

    async def test_tenant_ca_precedes_mounted_fallback_and_fallback_remains_supported(self):
        for cluster, expected in [
            ({"certificate-authority-data": "dGVzdC1jYQ=="}, {"cadata": "test-ca"}),
            ({"certificate-authority": "tenant-ca"}, None),
            ({}, {"cafile": "/mounted/fallback-ca"}),
        ]:
            with self.subTest(cluster=cluster), TemporaryDirectory() as directory:
                path = Path(directory) / "config"
                path.write_text(
                    yaml.safe_dump(
                        {
                            "current-context": "monitor",
                            "contexts": [{"name": "monitor", "context": {"cluster": "konflux", "user": "reader"}}],
                            "clusters": [{"name": "konflux", "cluster": {"server": activity.API_URL, **cluster}}],
                            "users": [{"name": "reader", "user": {"token": "test-secret"}}],
                        }
                    )
                )
                with (
                    patch.dict(
                        "os.environ",
                        {
                            "KONFLUX_ACTIVITY_KUBECONFIG": str(path),
                            "KONFLUX_ACTIVITY_KUBECONFIG_DIR": "",
                            "KONFLUX_ACTIVITY_CA_FILE": "/mounted/fallback-ca",
                        },
                    ),
                    patch.object(activity.ssl, "create_default_context", return_value=MagicMock(verify_flags=0)) as tls,
                    patch.object(activity.httpx, "AsyncClient"),
                ):
                    async with activity.konflux_client("art-acm-tenant"):
                        pass
                tls.assert_called_once_with(**(expected or {"cafile": str(Path(directory) / "tenant-ca")}))

    async def test_missing_credentials_are_reported_without_a_network_call(self):
        with patch.dict(
            "os.environ",
            {"KONFLUX_ACTIVITY_KUBECONFIG": "", "KONFLUX_ACTIVITY_KUBECONFIG_DIR": "", "KONFLUX_ACTIVITY_CA_FILE": ""},
        ):
            with self.assertRaises(UpstreamError) as error:
                async with activity.konflux_client("art-acm-tenant"):
                    self.fail("Missing credentials were accepted")
            self.assertEqual(error.exception.status, 503)


class RouteTests(unittest.IsolatedAsyncioTestCase):
    async def test_worker_usage_scope_requires_tenant_selection_or_real_art_membership(self):
        for query, groups, cookies, expected, scope, names in [
            ("?worker_usage=true", ["art-members"], {}, 200, None, ("art-acm-tenant", "art-openshift-tenant")),
            ("?worker_usage=true", ["art-acm-team-members"], {}, 403, None, ()),
            (
                "?worker_usage=true&namespace=art-acm-tenant",
                ["art-acm-team-members"],
                {},
                200,
                "art-acm-tenant",
                ("art-acm-tenant",),
            ),
            (
                "?worker_usage=true&worker_namespace=art-acm-tenant",
                ["art-acm-team-members"],
                {},
                200,
                "art-acm-tenant",
                ("art-acm-tenant", "art-openshift-tenant"),
            ),
            (
                "?worker_usage=true&namespace=art-acm-tenant",
                ["art-members"],
                {api.IMPERSONATION_COOKIE: "art-acm-team-members"},
                200,
                "art-acm-tenant",
                ("art-acm-tenant",),
            ),
            ("?worker_usage=true", ["art-members"], {api.IMPERSONATION_COOKIE: "art-acm-team-members"}, 403, None, ()),
            ("?worker_usage=true&worker_namespace=unknown", ["art-members"], {}, 404, None, ()),
            (
                "?worker_usage=true&namespace=art-acm-tenant&worker_namespace=art-openshift-tenant",
                ["art-members"],
                {},
                400,
                None,
                (),
            ),
            ("?worker_namespace=art-acm-tenant", ["art-members"], {}, 400, None, ()),
        ]:
            gateway = MagicMock(kube_json=AsyncMock(return_value={"groups": groups}))

            @asynccontextmanager
            async def scoped_gateway(_request):
                yield gateway

            with (
                patch.object(api, "request_gateway", scoped_gateway),
                patch.object(api, "NAMESPACES", ("art-acm-tenant", "art-openshift-tenant")),
                patch.object(
                    activity, "snapshot", new_callable=AsyncMock, return_value={"workerUsage": {}}
                ) as snapshot,
            ):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=api.app),
                    base_url="https://test",
                    headers={"x-forwarded-access-token": "viewer", "x-forwarded-groups": "art-members"},
                    cookies=cookies,
                ) as client:
                    response = await client.get(f"/api/konflux-activity{query}")
                self.assertEqual(response.status_code, expected, query)
                if expected != 404:
                    self.assertEqual(response.headers["cache-control"], "no-store")
                if expected == 200:
                    snapshot.assert_awaited_once_with(
                        gateway, names, include_worker_usage=True, worker_namespace=scope, deadline=ANY
                    )
                    if scope:
                        gateway.kube_json.assert_not_awaited()
                else:
                    snapshot.assert_not_awaited()

    async def test_delegate_unauthorized_becomes_service_error_while_viewer_unauthorized_remains_401(self):
        for cookies, identity_expired, expected in [
            ({}, False, 401),
            ({api.IMPERSONATION_COOKIE: "art-acm-team-members"}, False, 503),
            ({api.IMPERSONATION_COOKIE: "art-acm-team-members"}, True, 401),
        ]:

            @asynccontextmanager
            async def gateway(_request):
                if identity_expired:
                    raise UpstreamError(401, "Viewer expired")
                yield MagicMock()

            with (
                patch.object(api, "request_gateway", gateway),
                patch.object(api, "NAMESPACES", ("art-acm-tenant",)),
                patch.object(
                    activity, "snapshot", new=AsyncMock(side_effect=UpstreamError(401, "secret delegate error"))
                ),
            ):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=api.app), base_url="https://test", cookies=cookies
                ) as client:
                    response = await client.get("/api/konflux-activity?namespace=art-acm-tenant")
            self.assertEqual(response.status_code, expected)
            self.assertEqual(response.headers["cache-control"], "no-store")
            if expected == 503:
                self.assertIn("impersonation is temporarily unavailable", response.json()["detail"])
                self.assertNotIn("secret", response.json()["detail"])

    async def test_membership_json_decode_error_is_a_sanitized_no_store_upstream_error(self):
        @asynccontextmanager
        async def gateway(_request):
            yield MagicMock(kube_json=AsyncMock(side_effect=ValueError("secret malformed JSON")))

        with (
            patch.object(api, "request_gateway", gateway),
            patch.object(api, "NAMESPACES", ("art-acm-tenant",)),
            patch.object(activity, "snapshot", new_callable=AsyncMock) as snapshot,
        ):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="https://test") as client:
                response = await client.get("/api/konflux-activity?worker_usage=true")
        self.assertEqual(response.status_code, 502)
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertEqual(response.json()["detail"], "ART membership could not be verified")
        snapshot.assert_not_awaited()

    async def test_request_budget_includes_gateway_setup_and_membership_check(self):
        loop = asyncio.get_running_loop()
        started = float(int(loop.time()))
        clock = [started]
        received = []

        async def membership(*_args, **_kwargs):
            clock[0] += 35
            return {"groups": ["art-members"]}

        @asynccontextmanager
        async def gateway(_request):
            clock[0] += 25
            yield MagicMock(kube_json=AsyncMock(side_effect=membership))

        async def snapshot(*_args, deadline, **_kwargs):
            received.append((deadline, deadline - loop.time()))
            return {"tenants": []}

        with (
            patch.object(loop, "time", side_effect=lambda: clock[0]),
            patch.object(api, "request_gateway", gateway),
            patch.object(activity, "snapshot", new=AsyncMock(side_effect=snapshot)),
            patch.object(api, "NAMESPACES", ("art-acm-tenant",)),
        ):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="https://test") as client:
                response = await client.get("/api/konflux-activity?worker_usage=true")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(received, [(started + 95, 35)])

    async def test_malformed_membership_replies_fail_closed_before_service_reads(self):
        for user in (None, [], {"groups": None}, {"groups": "art-members"}, {"groups": ["art-members", None]}):

            @asynccontextmanager
            async def gateway(_request):
                yield MagicMock(kube_json=AsyncMock(return_value=user))

            with (
                self.subTest(user=user),
                patch.object(api, "request_gateway", gateway),
                patch.object(activity, "snapshot", new_callable=AsyncMock) as snapshot,
                patch.object(api, "NAMESPACES", ("art-acm-tenant",)),
            ):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=api.app), base_url="https://test"
                ) as client:
                    response = await client.get("/api/konflux-activity?worker_usage=true")
                self.assertEqual(response.status_code, 502)
                self.assertEqual(response.json()["detail"], "ART membership could not be verified")
                snapshot.assert_not_awaited()

    async def test_stalled_gateway_setup_is_bounded_without_starting_snapshot(self):
        cleaned = asyncio.Event()

        @asynccontextmanager
        async def gateway(_request):
            try:
                await asyncio.Event().wait()
                yield MagicMock()
            finally:
                cleaned.set()

        with (
            patch.object(activity, "SNAPSHOT_TIMEOUT", 0.02),
            patch.object(api, "request_gateway", gateway),
            patch.object(activity, "snapshot", new_callable=AsyncMock) as snapshot,
            patch.object(api, "NAMESPACES", ("art-acm-tenant",)),
        ):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="https://test") as client:
                response = await client.get("/api/konflux-activity?namespace=art-acm-tenant")
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.headers["cache-control"], "no-store")
        snapshot.assert_not_awaited()
        self.assertTrue(cleaned.is_set())

    async def test_shared_load_route_is_available_to_tenant_groups_and_impersonation(self):
        for cookies in ({}, {api.IMPERSONATION_COOKIE: "art-acm-team-members"}):
            effective_gateway = MagicMock()

            @asynccontextmanager
            async def gateway(_request):
                yield effective_gateway

            with (
                self.subTest(cookies=cookies),
                patch.object(api, "request_gateway", gateway),
                patch.object(api, "NAMESPACES", ("art-acm-tenant", "art-openshift-tenant")),
                patch.object(
                    activity, "shared_load", new=AsyncMock(return_value={"scope": "tracked-art-tenants"})
                ) as shared,
            ):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=api.app), base_url="https://test", cookies=cookies
                ) as client:
                    response = await client.get("/api/konflux-load?access_namespace=art-acm-tenant")
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.headers["cache-control"], "no-store")
                shared.assert_awaited_once_with(
                    effective_gateway, "art-acm-tenant", ("art-acm-tenant", "art-openshift-tenant"), deadline=ANY
                )
                effective_gateway.kube_json.assert_not_called()

    async def test_shared_load_route_rejects_unconfigured_access_and_preserves_auth_errors(self):
        @asynccontextmanager
        async def gateway(_request):
            yield MagicMock()

        with (
            patch.object(api, "NAMESPACES", ("art-acm-tenant",)),
            patch.object(activity, "shared_load", new_callable=AsyncMock) as shared,
        ):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="https://test") as client:
                response = await client.get("/api/konflux-load?access_namespace=not-configured")
            self.assertEqual(response.status_code, 404)
            shared.assert_not_awaited()
        for cookies, expected in [({}, 401), ({api.IMPERSONATION_COOKIE: "art-acm-team-members"}, 503)]:
            with (
                patch.object(api, "request_gateway", gateway),
                patch.object(api, "NAMESPACES", ("art-acm-tenant",)),
                patch.object(activity, "shared_load", new=AsyncMock(side_effect=UpstreamError(401, "secret delegate"))),
            ):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=api.app), base_url="https://test", cookies=cookies
                ) as client:
                    response = await client.get("/api/konflux-load?access_namespace=art-acm-tenant")
                self.assertEqual(response.status_code, expected)
                if expected == 503:
                    self.assertNotIn("secret", response.json()["detail"])

    async def test_route_requires_login_and_only_uses_configured_namespaces(self):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="https://test") as client:
            response = await client.get("/api/konflux-activity")
            self.assertEqual(response.status_code, 401)
            with patch.object(api, "NAMESPACES", ("art-acm-tenant",)):
                response = await client.get(
                    "/api/konflux-activity?namespace=unconfigured", headers={"x-forwarded-access-token": "viewer"}
                )
                self.assertEqual(response.status_code, 404)

    async def test_route_passes_viewer_gateway_and_disables_caching(self):
        gateway = MagicMock()
        gateway.__aenter__.return_value = gateway
        with (
            patch.object(api, "Gateway", return_value=gateway),
            patch.object(api, "NAMESPACES", ("art-acm-tenant",)),
            patch.object(activity, "snapshot", new_callable=AsyncMock, return_value={"tenants": []}) as snapshot,
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=api.app),
                base_url="https://test",
                headers={"x-forwarded-access-token": "viewer"},
            ) as client:
                response = await client.get("/api/konflux-activity?namespace=art-acm-tenant")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["cache-control"], "no-store")
        snapshot.assert_awaited_once_with(gateway, ("art-acm-tenant",), deadline=ANY)
