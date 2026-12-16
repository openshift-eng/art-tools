from unittest import IsolatedAsyncioTestCase

import httpx
from pipeline_ui.resource_averages import read_average


class RunPointTests(IsolatedAsyncioTestCase):
    async def test_multiple_pods_are_averaged_without_treating_missing_as_zero(self):
        from pipeline_ui.resource_averages import run_sample

        point = run_sample(
            {
                "uid": "run-1",
                "outcome": "Failed",
                "summary": {
                    "name": "build-123",
                    "pods": [
                        {
                            "startedAt": "2026-12-16T01:00:00Z",
                            "finishedAt": "2026-12-16T01:02:00Z",
                            "average": {"cpu": 0, "cpuRequest": 0.1, "memory": 100, "memoryRequest": 200},
                        },
                        {
                            "startedAt": "2026-12-16T01:01:00Z",
                            "finishedAt": "2026-12-16T01:03:00Z",
                            "average": {"cpu": 0.4, "cpuRequest": 0.3},
                        },
                        {"average": {}},
                    ],
                },
            }
        )
        self.assertEqual(point["outcome"], "Failed")
        self.assertEqual(point["pods"], 3)
        self.assertEqual(point["cpu"], {"usage": 0.2, "pods": 2, "request": 0.2, "limit": None})
        self.assertEqual(point["memory"]["usage"], 100)
        self.assertEqual(point["memory"]["pods"], 1)
        self.assertEqual(point["startedAt"], "2026-12-16T01:00:00Z")
        self.assertEqual(point["finishedAt"], "2026-12-16T01:03:00Z")

    async def test_partial_requests_are_not_used_for_run_comparisons(self):
        from pipeline_ui.resource_averages import run_sample

        point = run_sample(
            {
                "summary": {
                    "name": "run",
                    "pods": [
                        {"average": {"cpu": 0.1, "cpuRequest": 0.1}},
                        {"average": {"cpu": 0.3}},
                    ],
                }
            }
        )
        self.assertIsNone(point["cpu"]["request"])
        self.assertIsNone(point["memory"]["usage"])


class AverageTests(IsolatedAsyncioTestCase):
    async def test_queries_scoped_pod_window_and_keeps_missing_limits(self):
        queries = []

        async def respond(request):
            queries.append(request.url.params["query"])
            self.assertEqual(request.url.params["namespace"], "tenant-a")
            self.assertEqual(request.url.params["time"], "1797397200.0")
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {"result": [{"value": [1797397200, "0"]}]},
                },
            )

        pod = {
            "name": "task-pod",
            "startedAt": "2026-12-16T04:30:00Z",
            "finishedAt": "2026-12-16T05:00:00Z",
            "containers": [{"cpuRequest": 0.1, "cpuLimit": None, "memoryRequest": 512, "memoryLimit": None}],
        }
        async with httpx.AsyncClient(base_url="https://monitoring", transport=httpx.MockTransport(respond)) as client:
            result = await read_average(client, "tenant-a", pod)
        self.assertEqual(result["cpu"], 0)
        self.assertEqual(result["memory"], 0)
        self.assertEqual(result["cpuRequest"], 0.1)
        self.assertNotIn("cpuLimit", result)
        self.assertEqual(len(queries), 2)
        self.assertTrue(all('pod="task-pod"' in query and "[1800s:30s]" in query for query in queries))

    async def test_missing_execution_window_skips_monitoring(self):
        self.assertEqual(await read_average(None, "tenant-a", {"name": "old-pod"}), {})
