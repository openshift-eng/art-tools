import copy
from datetime import datetime, timedelta, timezone
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock

from pipeline_ui import resource_rightsizing
from pipeline_ui.resource_rightsizing import recommendations

NOW = datetime(2026, 12, 16, 12, tzinfo=timezone.utc)


def observation(index=0, **step_changes):
    return {
        "uid": str(index),
        "namespace": "tenant",
        "pipeline": "build",
        "completed": NOW - timedelta(days=index % 8),
        "outcome": "Succeeded",
        "run_name": "build-123",
        "group_name": "product-1",
        "pod_name": "pod",
        "task_run": "build-123-rebase",
        "pipeline_task": None,
        "window_verified": True,
        "step": {
            "name": "step-run",
            "cpu": 0.2,
            "memory": 100 * 2**20,
            "memoryLifetime": 110 * 2**20,
            "cpuRequest": 2,
            "cpuLimit": 4,
            "memoryRequest": 2**30,
            "memoryLimit": 2 * 2**30,
            "cpuSamples": 10,
            "memorySamples": 10,
            "throttledPeriods": 0,
            "oom": False,
            "restarts": 0,
            **step_changes,
        },
    }


class RecommendationTests(TestCase):
    def test_unverified_historical_window_blocks_reductions(self):
        old = observation()
        old.pop("window_verified")
        (row,) = recommendations([old], {})
        self.assertIsNone(row["cpu"]["suggestedRequest"])
        self.assertIsNone(row["memory"]["suggestedLimit"])
        self.assertIn("window", " ".join(row["cpu"]["warnings"]))

    def test_oom_floor_covers_the_limit_even_without_a_peak(self):
        (row,) = recommendations([observation(oom=True, memory=None, memoryLifetime=None)], {})
        self.assertEqual(row["memory"]["basis"], 2 * 2**30)
        self.assertIsNone(row["memory"]["peak"])

    def test_short_history_is_provisional_with_conservative_rounded_estimates(self):
        (row,) = recommendations([observation()], {})
        self.assertEqual(row["task"], "rebase")
        self.assertEqual(row["confidence"], "Provisional")
        self.assertEqual(row["cpu"]["suggestedRequest"], 0.25)
        self.assertEqual(row["memory"]["suggestedRequest"], 160 * 2**20)
        self.assertGreaterEqual(row["memory"]["suggestedLimit"], row["memory"]["suggestedRequest"])

    def test_failed_run_peaks_are_included_and_profiles_do_not_mix(self):
        failed = observation(1, cpu=0.9)
        failed["outcome"] = "Failed"
        other_profile = observation(2, cpuRequest=1)
        rows = recommendations([observation(), failed, other_profile], {})
        self.assertEqual(len(rows), 2)
        combined = next(row for row in rows if row["observations"] == 2)
        self.assertEqual(combined["failedRuns"], 1)
        self.assertEqual(combined["cpu"]["peak"], 0.9)
        self.assertEqual(combined["cpu"]["suggestedRequest"], 1.1)

    def test_missing_is_not_zero_and_zero_gets_a_positive_floor(self):
        (row,) = recommendations([observation(cpu=0, memory=None, memoryLifetime=None)], {})
        self.assertEqual(row["cpu"]["peak"], 0)
        self.assertEqual(row["cpu"]["suggestedRequest"], 0.05)
        self.assertIsNone(row["memory"]["suggestedRequest"])

    def test_throttling_missing_coverage_oom_and_restarts_block_reductions(self):
        for changes in ({"throttledPeriods": 1}, {"restarts": 1}):
            (row,) = recommendations([observation(**changes)], {})
            self.assertIsNone(row["cpu"]["suggestedRequest"])
            self.assertTrue(row["cpu"]["warnings"])
        (row,) = recommendations([observation(oom=True)], {})
        self.assertGreater(row["memory"]["suggestedRequest"], row["memory"]["request"])
        self.assertGreater(row["memory"]["suggestedLimit"], row["memory"]["limit"])
        self.assertIn("OOM", " ".join(row["memory"]["warnings"]))
        missing = observation(1, cpu=None)
        (row,) = recommendations([observation(), missing], {})
        self.assertIsNone(row["cpu"]["suggestedRequest"])
        self.assertEqual(row["cpu"]["coverage"], 0.5)

    def test_broader_history_requires_representative_data_and_inputs_are_unchanged(self):
        rows = [observation(i) for i in range(32)]
        original = copy.deepcopy(rows)
        (row,) = recommendations(rows, {})
        self.assertEqual(row["confidence"], "Broader history")
        self.assertEqual(rows, original)
        (clipped,) = recommendations([observation(cpu=3.9)], {})
        self.assertIn("limit", " ".join(clipped["cpu"]["warnings"]).lower())

    def test_sparse_sampling_truncation_and_pipeline_gaps_withhold_reductions(self):
        for rows, stats, truncated in [
            ([observation(cpuSamples=1)], {}, False),
            ([observation()], {}, True),
            ([observation()], {('tenant', 'build'): {'runs': 10, 'complete_runs': 2}}, False),
        ]:
            (row,) = recommendations(rows, stats, truncated)
            self.assertIsNone(row["cpu"]["suggestedRequest"])
            self.assertEqual(row["confidence"], "Provisional")

    def test_unset_limits_stay_unset_and_withheld_requests_cannot_create_invalid_memory_limits(self):
        (row,) = recommendations([observation(memoryLimit=None)], {})
        self.assertIsNone(row["memory"]["suggestedLimit"])
        (row,) = recommendations([observation(restarts=1, memoryLimit=512 * 2**20)], {})
        self.assertIsNone(row["memory"]["suggestedRequest"])
        if row["memory"]["suggestedLimit"] is not None:
            self.assertGreaterEqual(row["memory"]["suggestedLimit"], row["memory"]["request"])


class RecommendationQueryTests(IsolatedAsyncioTestCase):
    async def test_archive_options_include_pipelines_without_step_observations(self):
        connection = MagicMock()
        connection.fetch = AsyncMock(
            side_effect=[[], [{"namespace": "tenant", "pipeline": "missing-steps", "runs": 5, "complete_runs": 0}]]
        )
        pool = MagicMock()
        pool.acquire.return_value.__aenter__.return_value = connection
        data = await resource_rightsizing.load(pool, ['tenant'], '', 30)
        self.assertEqual(data['pipelines'], ['missing-steps'])
        self.assertEqual(data['analysedRuns'], 0)
        self.assertEqual(data['archivedRuns'], 5)
