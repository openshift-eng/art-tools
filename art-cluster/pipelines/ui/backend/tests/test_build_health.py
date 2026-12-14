import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pipeline_ui import app as api
from pipeline_ui import build_health as health
from pipeline_ui.cluster import UpstreamError

NOW = datetime(2026, 12, 9, 3, tzinfo=timezone.utc)
NS = "art-acm-tenant"


class StatisticsTests(unittest.TestCase):
    def setUp(self):
        self.filters = health.HealthQuery(namespace=NS)

    def test_type_selection_is_deduplicated_and_legacy_all_is_supported(self):
        self.assertEqual(health.HealthQuery(namespace=NS).build_type, [])
        self.assertEqual(health.HealthQuery(namespace=NS, build_type="all").build_type, [])
        self.assertEqual(
            health.HealthQuery(namespace=NS, build_type=["image", "image", "fbc"]).build_type, ["image", "fbc"]
        )

    def test_query_deduplicates_before_counting_and_reads_metadata_only(self):
        pipeline = health.metadata_pipeline(self.filters, ["acm-5.0", "mce-5.0"], NOW)
        self.assertEqual(pipeline[0]["$match"]["group"], {"$in": ["acm-5.0", "mce-5.0"]})
        self.assertEqual(pipeline[0]["$match"]["embargoed"], {"$ne": True})
        self.assertEqual(pipeline[0]["$match"]["engine"], "konflux")
        self.assertEqual(pipeline[3]["$group"]["_id"], {"$ifNull": ["$build_id", "$record_id"]})
        self.assertNotIn("containers", pipeline[1]["$project"])
        self.assertNotIn("installed_rpms", pipeline[1]["$project"])
        self.assertFalse(any("$limit" in stage for stage in pipeline))
        self.assertNotIn("outcome", pipeline[0]["$match"])
        with self.assertRaises(UpstreamError):
            health.metadata_pipeline(health.HealthQuery(namespace=NS, group="foreign"), ["acm-5.0"], NOW)

    def test_denominator_percentiles_unknown_outcomes_and_invalid_durations(self):
        records = [
            {
                "type": "image",
                "group": "acm-5.0",
                "name": "operator",
                "record_id": str(i),
                "outcome": value,
                "start_time": NOW - timedelta(hours=1),
                "end_time": NOW - timedelta(hours=1) + timedelta(seconds=seconds) if seconds is not None else None,
            }
            for i, (value, seconds) in enumerate(
                [
                    ("success", 60),
                    ("build_error", 120),
                    ("post_build_error", 180),
                    ("pending", None),
                    ("cancelled", 240),
                    ("new_unknown_outcome", 300),
                    ("Success", -10),
                ]
            )
        ]
        result = health.summarize(records, self.filters, ["acm-5.0"], NOW)
        self.assertEqual(result["summary"]["total"], 7)
        self.assertEqual(result["summary"]["successRate"], 50)
        self.assertEqual(result["summary"]["counts"]["Unknown"], 1)
        self.assertEqual(result["summary"]["medianSeconds"], 120)
        self.assertEqual(result["summary"]["p95Seconds"], 180)
        self.assertEqual(result["summary"]["timedBuilds"], 3)
        self.assertEqual(sum(r["total"] for r in result["timeline"]), 7)
        self.assertEqual(len(result["recentFailures"]), 2)

    def test_pending_only_and_empty_windows_have_no_invented_rate_or_duration(self):
        for records in [[], [{"type": "bundle", "name": "bundle", "outcome": "pending", "start_time": NOW}]]:
            result = health.summarize(records, self.filters, ["acm-5.0"], NOW)
            self.assertIsNone(result["summary"]["successRate"])
            self.assertIsNone(result["summary"]["medianSeconds"])

    def test_all_matching_builds_contribute_beyond_history_page_limit(self):
        records = ({"type": "image", "name": "operator", "outcome": "Success", "start_time": NOW} for _ in range(1501))
        result = health.summarize(records, self.filters, ["acm-5.0"], NOW)
        self.assertEqual(result["summary"]["total"], 1501)
        self.assertEqual(result["summary"]["successRate"], 100)

    def test_component_drill_is_exact_and_keeps_group_and_type_scope(self):
        filters = health.HealthQuery(namespace=NS, group="acm-5.0", component="operator.*", build_type="bundle")
        pipeline = health.metadata_pipeline(filters, ["acm-5.0"], NOW)
        self.assertEqual(pipeline[0]["$match"]["name"], "operator.*")
        self.assertEqual(pipeline[0]["$match"]["group"], {"$in": ["acm-5.0"]})

    def test_hourly_drill_preserves_bounds_and_detailed_failure_counts(self):
        filters = health.HealthQuery(namespace=NS, after=NOW - timedelta(hours=3), before=NOW, bucket="hour")
        rows = [
            {
                "type": "image",
                "name": "operator",
                "record_id": str(i),
                "outcome": value,
                "start_time": NOW - timedelta(hours=2, minutes=i),
            }
            for i, value in enumerate(["build_error", "post_build_error", "its_error", "pending"])
        ]
        result = health.summarize(rows, filters, ["acm-5.0"], NOW)
        self.assertEqual(result["granularity"], "hour")
        self.assertEqual(len(result["timeline"]), 3)
        self.assertEqual(sum(row["total"] for row in result["timeline"]), 4)
        self.assertEqual(result["summary"]["detailCounts"]["post_build_error"], 1)
        self.assertEqual(result["summary"]["counts"]["Failure"], 3)

    def test_pagination_preserves_totals_and_never_loses_equal_timestamp_builds(self):
        rows = [
            {"type": "image", "name": "operator", "record_id": str(i), "outcome": "Success", "start_time": NOW}
            for i in range(120)
        ]
        pages = [
            health.summarize(rows, health.HealthQuery(namespace=NS, page=page), ["acm-5.0"], NOW) for page in range(3)
        ]
        self.assertEqual([len(page["builds"]) for page in pages], [50, 50, 20])
        self.assertEqual([page["hasMore"] for page in pages], [True, True, False])
        self.assertEqual({page["summary"]["total"] for page in pages}, {120})
        self.assertEqual(len({row["record_id"] for page in pages for row in page["builds"]}), 120)

    def test_outcome_filter_retains_raw_failure_location(self):
        rows = [
            {"type": "image", "name": "operator", "outcome": value, "start_time": NOW}
            for value in ["BuildError", "PostBuildError", "success", "pending"]
        ]
        result = health.summarize(rows, health.HealthQuery(namespace=NS, outcome="post_build_error"), ["acm-5.0"], NOW)
        self.assertEqual(result["summary"]["total"], 1)
        self.assertEqual(result["builds"][0]["outcome"], "PostBuildError")
        self.assertEqual(result["summary"]["successRate"], 0)

    def test_failed_filter_combines_error_stages_and_timeout(self):
        values = [
            "BuildError",
            "post_build_error",
            "ItsError",
            "release_error",
            "timeout",
            "Success",
            "pending",
            "cancelled",
        ]
        rows = [{"type": "image", "outcome": value, "start_time": NOW} for value in values]
        result = health.summarize(rows, health.HealthQuery(outcome="failure"), ["acm-5.0"], NOW)
        self.assertEqual(result["summary"]["total"], 5)
        self.assertEqual(result["summary"]["counts"]["Failure"], 5)
        self.assertEqual(result["summary"]["detailCounts"]["timeout"], 1)

    def test_custom_window_is_bounded_and_component_pattern_is_literal(self):
        filters = health.HealthQuery(namespace=NS, name="operator.*", after=NOW - timedelta(hours=1), before=NOW)
        pipeline = health.metadata_pipeline(filters, ["acm-5.0"], NOW)
        self.assertEqual(pipeline[0]["$match"]["name"]["$regex"], r"operator\..*")
        for after, before in [(NOW, NOW), (NOW - timedelta(days=31), NOW), (NOW, NOW + timedelta(hours=1))]:
            with self.assertRaises(UpstreamError):
                health.time_window(health.HealthQuery(namespace=NS, after=after, before=before), NOW)


class RouteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api.app),
            base_url="https://ui.test",
            headers={"x-forwarded-access-token": "viewer"},
        )

    async def asyncTearDown(self):
        await self.client.aclose()

    async def test_verified_groups_are_used_and_response_is_not_cached(self):
        with (
            patch.object(api, "history_groups", new_callable=AsyncMock, return_value=["acm-5.0"]) as groups,
            patch.object(
                health, "statistics", new_callable=AsyncMock, return_value={"summary": {"total": 2}}
            ) as statistics,
        ):
            response = await self.client.get(f"/api/build-health?namespace={NS}&days=7&build_type=image")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["cache-control"], "no-store")
        groups.assert_awaited_once()
        filters, authorized = statistics.call_args.args
        self.assertEqual(filters.build_type, ["image"])
        self.assertEqual(authorized, ["acm-5.0"])

    async def test_multiple_types_and_outcome_reach_statistics_together(self):
        with (
            patch.object(api, "history_groups", new_callable=AsyncMock, return_value=["acm-5.0"]),
            patch.object(health, "statistics", new_callable=AsyncMock, return_value={}) as statistics,
        ):
            response = await self.client.get(
                f"/api/build-health?namespace={NS}&build_type=image&build_type=bundle&outcome=pending"
            )
        self.assertEqual(response.status_code, 200)
        filters, _ = statistics.call_args.args
        self.assertEqual(filters.build_type, ["image", "bundle"])
        self.assertEqual(filters.outcome, "pending")

    async def test_invalid_types_and_outcomes_are_rejected(self):
        for query in ["build_type=rpm", "outcome=invalid"]:
            self.assertEqual((await self.client.get(f"/api/build-health?namespace={NS}&{query}")).status_code, 422)

    async def test_permission_denial_prevents_database_access(self):
        with (
            patch.object(api, "history_groups", new_callable=AsyncMock, side_effect=UpstreamError(403, "Forbidden")),
            patch.object(health, "statistics", new_callable=AsyncMock) as statistics,
        ):
            response = await self.client.get(f"/api/build-health?namespace={NS}")
        self.assertEqual(response.status_code, 403)
        statistics.assert_not_called()

    async def test_invalid_periods_are_rejected(self):
        for query in [f"?namespace={NS}&days=180", f"?namespace={NS}&days=-1"]:
            self.assertEqual((await self.client.get('/api/build-health' + query)).status_code, 422)

    async def test_all_tenants_uses_only_verified_readable_groups(self):
        other, denied = "art-logging-tenant", "art-private-tenant"
        gateway = MagicMock()
        gateway.__aenter__.return_value = gateway

        async def pipelines(namespace, *_):
            if namespace == denied:
                raise UpstreamError(403, "Forbidden")
            yield {
                "metadata": {"name": "build-layered-products"},
                "spec": {"params": [{"name": "group", "default": "acm-5.0" if namespace == NS else "logging-6.8"}]},
            }

        gateway.list_kube.side_effect = pipelines
        with (
            patch.object(api, "NAMESPACES", (NS, other, denied)),
            patch.object(api, "request_gateway", return_value=gateway),
            patch.object(health, "statistics", new_callable=AsyncMock, return_value={}) as statistics,
        ):
            response = await self.client.get('/api/build-health')
            self.assertEqual(response.status_code, 200)
            filters, groups = statistics.call_args.args
            self.assertEqual(filters.namespace, "")
            self.assertEqual(set(groups), {"acm-5.0", "logging-6.8"})
            statistics.reset_mock()
            response = await self.client.get(f'/api/build-health?namespace={denied}')
            self.assertEqual(response.status_code, 403)
            statistics.assert_not_called()

    async def test_statistics_reads_only_selected_type_collections(self):
        db = MagicMock()
        db.__getitem__.return_value.aggregate.return_value.__enter__.return_value = []

        async def read(callback):
            return callback(db)

        with patch.object(health.build_history, "_read", side_effect=read):
            await health.statistics(health.HealthQuery(build_type=["bundle", "fbc"]), ["acm-5.0"])
        self.assertEqual([call.args[0] for call in db.__getitem__.call_args_list], ["bundles", "fbcs"])
