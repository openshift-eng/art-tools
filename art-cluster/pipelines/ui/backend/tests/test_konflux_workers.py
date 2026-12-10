import unittest
from unittest.mock import AsyncMock, MagicMock

import httpx
from pipeline_ui import konflux_workers as workers
from pipeline_ui.cluster import UpstreamError


def task(uid, *, platform="linux-ppc64le", host="host", waiting=None, done=False, version="1"):
    labels = {workers.TARGET: platform}
    if host is not None:
        labels[workers.ASSIGNED] = host
    if waiting:
        labels[workers.WAITING] = waiting
    return {
        "metadata": {"name": uid, "uid": uid, "resourceVersion": version, "labels": labels},
        "status": {"conditions": [{"type": "Succeeded", "status": "True" if done else "Unknown"}]},
    }


class ClassificationTests(unittest.TestCase):
    def test_only_nonterminal_allocations_and_waiting_tasks_are_counted(self):
        self.assertIsNone(workers.classify(task("completed", done=True)))
        self.assertIsNone(workers.classify(task("unassigned", host=None)))
        assigned = workers.classify(task("assigned", waiting="linux-ppc64le"))
        self.assertEqual(assigned, {"platform": "linux/ppc64le", "state": "assigned", "local": False})
        self.assertEqual(workers.classify(task("waiting", host=None, waiting="linux-s390x"))["platform"], "linux/s390x")
        self.assertEqual(workers.classify(task("waiting", host=None, waiting="linux-s390x"))["state"], "waiting")

    def test_platform_classes_and_local_workers_are_preserved_without_aliasing_pool_names(self):
        self.assertEqual(workers.normalize_platform("linux-d160-m2xlarge-amd64"), "linux-d160-m2xlarge/amd64")
        self.assertEqual(workers.normalize_platform("linux/x86_64"), "linux/x86_64")
        self.assertTrue(workers.classify(task("local", host="localhost", platform="linux-x86_64"))["local"])
        self.assertEqual(workers.architecture("linux-d160-m2xlarge/amd64"), "x86_64")

    def test_cancelled_waiters_and_missing_platform_metadata_do_not_invent_usage(self):
        candidate = task("cancelled", host=None, waiting="linux-arm64")
        candidate["spec"] = {"status": "TaskRunCancelled"}
        self.assertIsNone(workers.classify(candidate))
        candidate = task("unknown", platform=None)
        self.assertEqual(workers.classify(candidate)["platform"], "unreported")


class ReadTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_pages_and_selectors_use_the_same_collection_version(self):
        first = task("one", waiting="linux-ppc64le")
        second = task("two", host=None, waiting="linux-s390x")
        pages = [
            {
                "items": [first, task("done", done=True)],
                "metadata": {"continue": "next", "resourceVersion": "snapshot"},
            },
            {
                "items": [first, task("local", platform="linux-x86_64", host="localhost")],
                "metadata": {"resourceVersion": "snapshot"},
            },
            {"items": [first], "metadata": {"continue": "waiting-next", "resourceVersion": "snapshot"}},
            {"items": [second], "metadata": {"resourceVersion": "snapshot"}},
        ]
        client = MagicMock(get=AsyncMock(side_effect=[httpx.Response(200, json=page) for page in pages]))
        result = await workers.read_tenant(client, "art-acm-tenant")
        rows = {row["platform"]: row for row in result["byPlatform"]}
        self.assertEqual(rows["linux/ppc64le"]["assigned"], 1)
        self.assertEqual(rows["linux/ppc64le"]["waiting"], 0)
        self.assertEqual(rows["linux/s390x"]["waiting"], 1)
        self.assertTrue(rows["linux/x86_64"]["local"])
        calls = client.get.call_args_list
        self.assertEqual(calls[1].kwargs["params"]["continue"], "next")
        self.assertEqual(
            calls[2].kwargs["params"],
            {
                "limit": 200,
                "labelSelector": workers.WAITING,
                "resourceVersion": "snapshot",
                "resourceVersionMatch": "Exact",
            },
        )
        self.assertEqual(calls[3].kwargs["params"]["continue"], "waiting-next")
        self.assertNotIn("resourceVersion", calls[3].kwargs["params"])

    async def test_waiting_to_assigned_transition_cannot_disappear_between_selectors(self):
        async def get(_path, *, params):
            if params["labelSelector"] == workers.ASSIGNED:
                return httpx.Response(200, json={"items": [], "metadata": {"resourceVersion": "42"}})
            items = [task("moving", host=None, waiting="linux-s390x")] if params.get("resourceVersion") == "42" else []
            return httpx.Response(200, json={"items": items, "metadata": {"resourceVersion": "42"}})

        result = await workers.read_tenant(MagicMock(get=AsyncMock(side_effect=get)), "art-acm-tenant")
        self.assertEqual(result["byPlatform"][0]["waiting"], 1)

    async def test_repeated_pagination_denied_and_inconsistent_reads_fail_the_whole_tenant(self):
        initial = httpx.Response(200, json={"items": [], "metadata": {"resourceVersion": "1"}})
        for responses in (
            [httpx.Response(403)],
            [httpx.Response(200, json={"items": [], "metadata": {"continue": "same", "resourceVersion": "1"}})] * 2,
            [initial, httpx.Response(200, json={"items": [], "metadata": {"resourceVersion": "2"}})],
            [initial, httpx.Response(410)],
            [httpx.Response(200, json={})],
        ):
            client = MagicMock(get=AsyncMock(side_effect=responses))
            with self.assertRaises(UpstreamError):
                await workers.read_tenant(client, "art-acm-tenant")

    async def test_missing_items_on_a_continuation_page_is_not_a_complete_worker_read(self):
        first = {"items": [task("one")], "metadata": {"resourceVersion": "snapshot", "continue": "next"}}
        for malformed in (
            {"metadata": {"resourceVersion": "snapshot"}},
            {"items": None, "metadata": {"resourceVersion": "snapshot"}},
            [],
            *(
                {"items": [], "metadata": {"resourceVersion": "snapshot", "continue": token}}
                for token in (False, None, 0, [], {})
            ),
        ):
            client = MagicMock(
                get=AsyncMock(side_effect=[httpx.Response(200, json=first), httpx.Response(200, json=malformed)])
            )
            with self.subTest(page=malformed), self.assertRaises(UpstreamError):
                await workers.read_tenant(client, "art-acm-tenant")
        empty = {"items": [], "metadata": {"resourceVersion": "snapshot"}}
        client = MagicMock(
            get=AsyncMock(
                side_effect=[
                    httpx.Response(200, json=first),
                    httpx.Response(200, json=empty),
                    httpx.Response(200, json=empty),
                ]
            )
        )
        result = await workers.read_tenant(client, "art-acm-tenant")
        self.assertTrue(result["available"])
        self.assertEqual(
            result["byPlatform"], [{"platform": "linux/ppc64le", "local": False, "assigned": 1, "waiting": 0}]
        )

    async def test_active_worker_entries_require_a_usable_identity(self):
        for identity in (None, True, 42, {}, ["invalid"], "   "):
            candidate = task("one")
            candidate["metadata"].pop("name")
            candidate["metadata"]["uid"] = identity
            page = {"items": [candidate], "metadata": {"resourceVersion": "snapshot"}}
            empty = {"items": [], "metadata": {"resourceVersion": "snapshot"}}
            client = MagicMock(
                get=AsyncMock(side_effect=[httpx.Response(200, json=page), httpx.Response(200, json=empty)])
            )
            with self.subTest(identity=identity), self.assertRaises(ValueError):
                await workers.read_tenant(client, "art-acm-tenant")


class SummaryTests(unittest.TestCase):
    def test_platform_limits_do_not_cross_pools_and_local_workers_never_get_a_vm_limit(self):
        capacity = {
            "available": True,
            "byPlatform": [
                {"platform": "linux-m2xlarge/amd64", "architecture": "x86_64", "limit": 250, "kind": "cloud"},
                {"platform": "linux/ppc64le", "architecture": "ppc64le", "limit": 104, "kind": "static"},
            ],
            "localPlatforms": ["linux/x86_64"],
        }
        data = [
            {
                "name": "ACM",
                "workerUsage": {
                    "available": True,
                    "byPlatform": [
                        {"platform": "linux-m2xlarge/amd64", "assigned": 3, "waiting": 0, "local": False},
                        {"platform": "linux-m2xlarge/amd64", "assigned": 4, "waiting": 0, "local": True},
                        {"platform": "linux/x86_64", "assigned": 2, "waiting": 0, "local": False},
                        {"platform": "linux/new-arm64", "assigned": 1, "waiting": 2, "local": False},
                    ],
                },
            },
            {"name": "OpenShift", "workerUsage": {"available": False, "error": "Unavailable"}},
        ]
        result = workers.summarize(data, capacity)
        self.assertFalse(result["coverage"]["complete"])
        self.assertEqual((result["assigned"], result["localAssigned"], result["waiting"]), (4, 6, 2))
        rows = {(row["platform"], row["local"]): row for row in result["byPlatform"]}
        self.assertEqual(rows["linux-m2xlarge/amd64", False]["limit"], 250)
        self.assertEqual(rows["linux-m2xlarge/amd64", False]["assigned"], 3)
        self.assertIsNone(rows["linux-m2xlarge/amd64", True]["limit"])
        self.assertEqual(rows["linux-m2xlarge/amd64", True]["assigned"], 4)
        self.assertIsNone(rows["linux/x86_64", True]["limit"])
        self.assertIsNone(rows["linux/new-arm64", False]["limit"])
        self.assertEqual(rows["linux/ppc64le", False]["assigned"], 0)

    def test_no_readable_tenants_have_unknown_counts_instead_of_idle_zeros(self):
        result = workers.summarize([{"name": "ACM", "available": False, "error": "Denied"}], {"available": False})
        self.assertFalse(result["available"])
        self.assertIsNone(result["assigned"])
        self.assertEqual(result["byPlatform"], [])
