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
    async def test_all_pages_and_selectors_deduplicate_by_uid_and_keep_the_latest_state(self):
        first = task("one", waiting="linux-ppc64le")
        second = task("two", host=None, waiting="linux-s390x")
        client = MagicMock(
            get=AsyncMock(
                side_effect=[
                    httpx.Response(
                        200, json={"items": [first, task("done", done=True)], "metadata": {"continue": "next"}}
                    ),
                    httpx.Response(
                        200, json={"items": [first, task("local", platform="linux-x86_64", host="localhost")]}
                    ),
                    httpx.Response(200, json={"items": [task("one", done=True, version="2"), second]}),
                ]
            )
        )
        result = await workers.read_tenant(client, "art-acm-tenant")
        rows = {row["platform"]: row for row in result["byPlatform"]}
        self.assertNotIn("linux/ppc64le", rows)
        self.assertEqual(rows["linux/s390x"]["waiting"], 1)
        self.assertTrue(rows["linux/x86_64"]["local"])
        self.assertEqual(client.get.call_args_list[1].kwargs["params"]["continue"], "next")
        self.assertEqual(client.get.call_args.kwargs["params"]["labelSelector"], workers.WAITING)

    async def test_repeated_pagination_and_denied_reads_fail_the_whole_tenant(self):
        for responses in ([httpx.Response(403)], [httpx.Response(200, json={"metadata": {"continue": "same"}})] * 2):
            client = MagicMock(get=AsyncMock(side_effect=responses))
            with self.assertRaises(UpstreamError):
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
                        {"platform": "linux/x86_64", "assigned": 4, "waiting": 0, "local": False},
                        {"platform": "linux/new-arm64", "assigned": 1, "waiting": 2, "local": False},
                    ],
                },
            },
            {"name": "OpenShift", "workerUsage": {"available": False, "error": "Unavailable"}},
        ]
        result = workers.summarize(data, capacity)
        self.assertFalse(result["coverage"]["complete"])
        self.assertEqual((result["assigned"], result["localAssigned"], result["waiting"]), (4, 4, 2))
        rows = {row["platform"]: row for row in result["byPlatform"]}
        self.assertEqual(rows["linux-m2xlarge/amd64"]["limit"], 250)
        self.assertIsNone(rows["linux/x86_64"]["limit"])
        self.assertIsNone(rows["linux/new-arm64"]["limit"])
        self.assertEqual(rows["linux/ppc64le"]["assigned"], 0)

    def test_no_readable_tenants_have_unknown_counts_instead_of_idle_zeros(self):
        result = workers.summarize([{"name": "ACM", "available": False, "error": "Denied"}], {"available": False})
        self.assertFalse(result["available"])
        self.assertIsNone(result["assigned"])
        self.assertEqual(result["byPlatform"], [])
