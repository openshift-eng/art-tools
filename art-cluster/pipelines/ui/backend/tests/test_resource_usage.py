from datetime import datetime, timezone
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pipeline_ui import app as api
from pipeline_ui.resource_usage import (
    eligible_runs,
    pod_execution_window,
    quantity,
    ratio,
    reduce_timeline,
    summarize_pod,
)


class ResourceSummaryTests(TestCase):
    def test_completed_failed_and_successful_runs_are_both_eligible(self):
        runs = [
            {
                "status": {
                    "completionTime": "2026-12-16T01:00:00Z",
                    "conditions": [{"type": "Succeeded", "status": status, "reason": reason}],
                }
            }
            for status, reason in (("True", "Succeeded"), ("False", "Failed"), ("Unknown", "Running"))
        ]
        found = list(eligible_runs(runs, datetime(2026, 12, 16, 2, tzinfo=timezone.utc)))
        self.assertEqual([entry[2] for entry in found], ["Succeeded", "Failed"])

    def test_quantity_and_missing_denominator(self):
        self.assertEqual(quantity("750m"), 0.75)
        self.assertEqual(quantity("2Gi"), 2**31)
        self.assertEqual(ratio(1.4, 2), 70)
        self.assertIsNone(ratio(1, None))
        self.assertIsNone(ratio(None, 2))

    def test_execution_window_uses_step_transitions_and_leaves_active_finish_unknown(self):
        completed = {
            "state": {
                "terminated": {
                    "startedAt": "2026-12-15T03:01:00Z",
                    "finishedAt": "2026-12-15T03:04:00Z",
                }
            }
        }
        restarted = {
            "state": {
                "terminated": {
                    "startedAt": "2026-12-15T03:06:00Z",
                    "finishedAt": "2026-12-15T03:09:00Z",
                }
            },
            "lastState": {"terminated": {"startedAt": "2026-12-15T03:00:00Z"}},
        }
        active = {"state": {"running": {"startedAt": "2026-12-15T03:10:00Z"}}}
        self.assertEqual(
            pod_execution_window([completed, restarted]),
            {
                "startedAt": "2026-12-15T03:00:00+00:00",
                "finishedAt": "2026-12-15T03:09:00+00:00",
            },
        )
        self.assertIsNone(pod_execution_window([completed, active])["finishedAt"])
        self.assertEqual(pod_execution_window([]), {"startedAt": None, "finishedAt": None})

    def test_timeline_reduction_preserves_both_peaks_and_missing_data(self):
        samples = [{"time": i * 30, "cpu": 0.2, "memory": 100} for i in range(3000)]
        samples[519]["cpu"] = 3.75
        samples[1503]["memory"] = 999
        samples[1200].pop("cpu")
        reduced = reduce_timeline(samples, 30)
        self.assertLessEqual(len(reduced), 240)
        self.assertEqual(max(row.get("cpu", 0) for row in reduced), 3.75)
        self.assertEqual(max(row.get("memory", 0) for row in reduced), 999)
        self.assertTrue(any("cpu" in row.get("breakBefore", []) for row in reduced))
        self.assertEqual(reduced[0]["time"], samples[0]["time"])
        self.assertEqual(reduced[-1]["time"], samples[-1]["time"])

    def test_uses_admitted_limits_and_distinguishes_no_samples(self):
        pod = {
            "metadata": {"name": "pod", "labels": {"tekton.dev/taskRun": "task"}},
            "spec": {
                "containers": [
                    {
                        "name": "step-build",
                        "resources": {
                            "requests": {"cpu": "500m", "memory": "1Gi"},
                            "limits": {"cpu": "1", "memory": "2Gi"},
                        },
                    },
                    {"name": "step-check"},
                ]
            },
            "status": {"containerStatuses": [{"name": "step-build", "state": {"terminated": {"reason": "OOMKilled"}}}]},
        }
        result = summarize_pod(pod, {"step-build": {"cpu": 0.7, "memory": 2**30, "memorySamples": 5}})
        build, check = result["containers"]
        self.assertEqual(build["cpuRequestPct"], 140)
        self.assertEqual(build["cpuLimitPct"], 70)
        self.assertEqual(build["memoryLimitPct"], 50)
        self.assertTrue(build["oom"])
        self.assertIsNone(check["cpuRequestPct"])


class DashboardAccessTests(IsolatedAsyncioTestCase):
    async def test_run_graph_includes_failed_run_and_keeps_ninety_day_view_aggregated(self):
        connection = MagicMock()
        connection.fetchval = AsyncMock(return_value=None)
        pool = MagicMock()
        pool.acquire.return_value.__aenter__.return_value = connection
        sample = {
            "uid": "run-1",
            "namespace": "art-acm-tenant",
            "pipeline": "build",
            "completed": "2026-12-16T01:00:00Z",
            "outcome": "Failed",
            "summary": '{"name":"failed-build","pods":[{"average":{"cpu":0.2}}]}',
        }
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api.app), base_url="https://ui.example"
        ) as client:
            with patch.object(api, "resource_usage_pool", new=AsyncMock(return_value=pool)):
                connection.fetch = AsyncMock(side_effect=[[], [], [sample]])
                response = await client.get("/api/resource-usage?days=7&mode=all")
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["samples"][0]["outcome"], "Failed")
                self.assertEqual(response.json()["samples"][0]["cpu"]["usage"], 0.2)
                self.assertFalse(response.json()["samplesTruncated"])
                connection.fetch = AsyncMock(side_effect=[[], []])
                response = await client.get("/api/resource-usage?days=90&mode=all")
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["samples"], [])

    async def test_api_denies_non_members_and_impersonated_members(self):
        gateway = MagicMock()
        gateway.__aenter__.return_value = gateway
        gateway.kube_json = AsyncMock(return_value={"groups": ["art-quay-team-members"]})
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api.app),
            base_url="https://ui.example",
            headers={"x-forwarded-access-token": "viewer", "x-forwarded-groups": "art-members"},
        ) as client:
            with patch.object(api, "Gateway", return_value=gateway):
                for path in (
                    "/api/resource-usage",
                    "/api/resource-usage/runs/9f384e94-b775-4906-8f01-1933d80eba85",
                    "/api/observability/rightsizing",
                ):
                    response = await client.get(path)
                    self.assertEqual(response.status_code, 403)
                    self.assertEqual(response.headers["cache-control"], "no-store")
                    gateway.kube_json.return_value = {"groups": ["art-members"]}
                    client.cookies.set(api.IMPERSONATION_COOKIE, "art-quay-team-members")
                    response = await client.get(path)
                    self.assertEqual(response.status_code, 403)
                    client.cookies.clear()
                    gateway.kube_json.return_value = {"groups": ["art-quay-team-members"]}
