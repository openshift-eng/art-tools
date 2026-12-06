import asyncio
import base64
import unittest
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import yaml
from pipeline_ui import release_cache, releases
from pipeline_ui.gitlab_read import GitLabReadError
from pipeline_ui.release_cache import GITLAB_KEY, SharedReleaseCache, collect_release_health

TENANTS = ("art-acm-tenant", "art-quay-tenant")
GROUPS = dict(zip(TENANTS, ("acm-5.0", "quay-3.18"), strict=True))


class ReleaseCollectorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.enterContext(patch.dict(release_cache.os.environ, {"HEALTH_CACHE_TOKEN_FILE": "/unused"}))
        self.enterContext(patch.object(release_cache, "Path")).return_value.read_text.return_value = "collector"
        self.enterContext(patch.object(release_cache, "Gateway", return_value=AsyncMock()))
        self.enterContext(patch.object(release_cache, "service_token", return_value="gitlab-reader"))
        self.preparation = self.enterContext(patch.object(release_cache, "preparation_runs", new_callable=AsyncMock))
        self.preparation.side_effect = lambda _gateway, _errors, namespace: [{"namespace": namespace}]
        self.pipelines = self.enterContext(
            patch.object(release_cache, "release_pipeline_groups", new_callable=AsyncMock)
        )
        self.pipelines.side_effect = lambda _gateway, namespace, _errors, **_kwargs: {GROUPS[namespace]}
        self.reader = MagicMock()
        self.reader.__aenter__ = AsyncMock(return_value=self.reader)
        self.reader.__aexit__ = AsyncMock(return_value=None)
        self.reader.project_path = "/projects/1"
        self.reader.cache_key = (self.id(),)
        self.reader.safe_url.side_effect = lambda value: value
        self.enterContext(patch.object(release_cache, "GitLabReader", return_value=self.reader))

    async def test_incomplete_shipments_leave_verified_mrs_and_preparation_publishable(self):
        mrs = {
            iid: {
                "iid": iid,
                "state": "opened",
                "sha": str(iid),
                "project_id": 1,
                "source_project_id": 1,
            }
            for iid in (1, 2, 3)
        }
        self.reader.pages = AsyncMock(return_value=(list(mrs.values()), False))

        async def diff(path):
            iid = int(path.split("/")[-2])
            group = "acm-5.0" if iid == 1 else "quay-3.18"
            return [
                {"new_path": f"shipment/product/{group}/app/prod/5.0.0.image.{index}.yaml"}
                for index in range(51 if iid == 2 else 1)
            ]

        async def obj(path):
            if "/repository/files/" not in path:
                return mrs[int(path.rsplit("/", 1)[-1])]
            iid = int(path.rsplit("=", 1)[-1])
            shipment = {
                "metadata": {
                    "product": "product",
                    "group": "acm-5.0" if iid == 1 else "quay-3.18",
                    "application": "app",
                    "assembly": "5.0.0",
                },
                "environments": {"stage": "invalid"} if iid == 3 else {},
            }
            return {"content": base64.b64encode(yaml.safe_dump({"shipment": shipment}).encode()).decode()}

        self.reader.all = AsyncMock(side_effect=diff)
        self.reader.object = AsyncMock(side_effect=obj)
        with self.assertLogs("pipeline_ui.releases", level="WARNING"):
            collected = await collect_release_health(TENANTS, (*TENANTS, GITLAB_KEY))

        self.assertTrue(all(not entry["errors"] for entry in collected.values()))
        self.assertEqual(collected[TENANTS[0]]["items"], [{"namespace": TENANTS[0]}])
        self.assertEqual(collected[TENANTS[1]]["items"], [{"namespace": TENANTS[1]}])
        gitlab = collected[GITLAB_KEY]["items"]
        self.assertEqual([item["mr"]["iid"] for item in gitlab["shipments"]], [1])
        self.assertEqual([item["groups"] for item in gitlab["issues"]], [["quay-3.18"], ["quay-3.18"]])

        acm_errors = []
        self.assertEqual(len(releases.scoped_releases(gitlab, {"acm-5.0": {TENANTS[0]}}, acm_errors)), 1)
        self.assertEqual(acm_errors, [])
        quay_errors = []
        self.assertEqual(releases.scoped_releases(gitlab, {"quay-3.18": {TENANTS[1]}}, quay_errors), [])
        self.assertEqual(quay_errors, ["Some shipment merge requests could not be verified"])

    async def test_unreadable_mr_diff_marks_the_result_incomplete_without_revealing_the_mr(self):
        mr = {"iid": 501, "state": "opened", "sha": "unreadable", "updated_at": "2026-11-01T12:00:00+00:00"}
        self.reader.pages = AsyncMock(return_value=([mr], False))
        self.reader.all = AsyncMock(side_effect=GitLabReadError("GitLab returned HTTP 503"))

        with self.assertLogs("pipeline_ui.releases", level="WARNING"):
            collected = await collect_release_health(TENANTS, (*TENANTS, GITLAB_KEY))

        self.assertTrue(all(not entry["errors"] for entry in collected.values()))
        snapshot = collected[GITLAB_KEY]["items"]
        self.assertEqual(snapshot["issues"], [{"groups": [], "state": "opened", "updated": mr["updated_at"]}])
        errors = []
        rows = releases.scoped_releases(snapshot, {"acm-5.0": {TENANTS[0]}}, errors, cutoff="2026-12-01T00:00:00+00:00")
        self.assertEqual(rows, [])
        self.assertEqual(errors, ["Some shipment merge requests could not be verified"])

    def test_warning_allows_shared_group_ownership_and_requires_access_to_every_group(self):
        snapshot = {
            "shipments": [],
            "truncation": {},
            "issues": [{"groups": ["acm-5.0", "quay-3.18"], "state": "opened", "updated": None}],
        }
        owners = {"acm-5.0": set(TENANTS), "quay-3.18": {TENANTS[1]}}
        errors = []
        self.assertEqual(releases.scoped_releases(snapshot, owners, errors), [])
        self.assertEqual(errors, ["Some shipment merge requests could not be verified"])

        del owners["quay-3.18"]
        errors = []
        self.assertEqual(releases.scoped_releases(snapshot, owners, errors), [])
        self.assertEqual(errors, [])

    async def test_gitlab_source_failures_do_not_discard_preparation(self):
        for exception in (GitLabReadError("GitLab is temporarily unreachable"), RuntimeError("unexpected failure")):
            with self.subTest(error=type(exception).__name__):
                self.reader.pages = AsyncMock(side_effect=exception)
                with self.assertLogs("pipeline_ui.release_cache", level="WARNING"):
                    collected = await collect_release_health(TENANTS, (*TENANTS, GITLAB_KEY))
                self.assertEqual(collected[GITLAB_KEY]["errors"], ["GitLab release discovery failed"])
                for tenant in TENANTS:
                    self.assertEqual(collected[tenant], {"items": [{"namespace": tenant}], "errors": []})

    async def test_gitlab_timeout_does_not_discard_preparation(self):
        async def wait_for_gitlab(*_args, **_kwargs):
            await asyncio.Future()

        self.reader.pages = AsyncMock(side_effect=wait_for_gitlab)
        with patch.object(release_cache, "GITLAB_TIMEOUT", 0.05):
            with self.assertLogs("pipeline_ui.release_cache", level="WARNING"):
                collected = await asyncio.wait_for(collect_release_health(TENANTS, (*TENANTS, GITLAB_KEY)), timeout=2)
        self.assertEqual(collected[GITLAB_KEY]["errors"], ["GitLab release discovery failed"])
        for tenant in TENANTS:
            self.assertEqual(collected[tenant], {"items": [{"namespace": tenant}], "errors": []})

    async def test_pipeline_phase_deadline_preserves_completed_tenant_lookups(self):
        cancelled = asyncio.Event()

        async def lookup(_gateway, namespace, _errors, **_kwargs):
            if namespace == TENANTS[0]:
                return {GROUPS[namespace]}
            try:
                await asyncio.Future()
            finally:
                cancelled.set()

        self.pipelines.side_effect = lookup
        with patch.object(release_cache, "PIPELINE_LOOKUP_TIMEOUT", 0.05):
            with self.assertLogs("pipeline_ui.release_cache", level="WARNING"):
                collected = await asyncio.wait_for(collect_release_health(TENANTS, (*TENANTS, GITLAB_KEY)), timeout=2)
        self.assertTrue(cancelled.is_set())
        self.assertEqual(collected[TENANTS[0]]["items"], [{"namespace": TENANTS[0]}])
        self.assertEqual(collected[TENANTS[0]]["errors"], [])
        self.assertTrue(collected[TENANTS[1]]["errors"])
        self.assertEqual(collected[GITLAB_KEY]["errors"], ["Release tenant ownership could not be verified"])

    async def test_preparation_timeout_starts_when_the_read_gets_a_slot(self):
        started = asyncio.Event()
        finish = asyncio.Event()
        timeout_entries = []
        real_timeout = asyncio.timeout

        @asynccontextmanager
        async def track_timeout(seconds):
            if seconds == release_cache.PREPARATION_TIMEOUT:
                timeout_entries.append(seconds)
            async with real_timeout(seconds):
                yield

        async def collect(_gateway, _errors, namespace):
            if namespace == TENANTS[0]:
                started.set()
                await finish.wait()
            return [{"namespace": namespace}]

        self.preparation.side_effect = collect
        with (
            patch.object(release_cache, "TENANT_CONCURRENCY", 1),
            patch.object(release_cache.asyncio, "timeout", side_effect=track_timeout),
        ):
            task = asyncio.create_task(collect_release_health(TENANTS, TENANTS))
            try:
                await asyncio.wait_for(started.wait(), timeout=2)
                self.assertEqual(timeout_entries, [release_cache.PREPARATION_TIMEOUT])
            finally:
                finish.set()
                collected = await asyncio.wait_for(task, timeout=2)
        self.assertEqual(len(timeout_entries), 2)
        self.assertTrue(all(not item["errors"] for item in collected.values()))

    def test_outer_timeout_covers_lookup_and_all_preparation_batches(self):
        keys = (*(f"tenant-{number}" for number in range(14)), GITLAB_KEY)
        store = SharedReleaseCache(keys, None)
        self.assertGreater(
            store.collection_timeout,
            release_cache.PIPELINE_LOOKUP_TIMEOUT + 4 * release_cache.PREPARATION_TIMEOUT,
        )
        self.assertGreater(
            store.collection_timeout,
            release_cache.PIPELINE_LOOKUP_TIMEOUT + release_cache.GITLAB_TIMEOUT,
        )
