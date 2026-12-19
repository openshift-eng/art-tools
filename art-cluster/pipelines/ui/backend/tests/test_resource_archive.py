import asyncio
import json
import os
from datetime import datetime, timezone
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pipeline_ui import app
from pipeline_ui import resource_averages as averages
from pipeline_ui import resource_usage as usage

NOW = datetime(2026, 12, 16, 12, tzinfo=timezone.utc)
POD = {
    "name": "pod-a",
    "startedAt": "2026-12-09T11:00:00Z",
    "finishedAt": "2026-12-09T13:00:00Z",
    "containers": [{"name": "step-run"}],
}


def database(size):
    pool = MagicMock()
    conn = pool.acquire.return_value.__aenter__.return_value = MagicMock()
    conn.fetchval = AsyncMock(return_value=size)
    conn.execute = AsyncMock(return_value="UPDATE 1")
    conn.executemany = AsyncMock()
    pool.execute = AsyncMock()
    return pool, conn


class ArchiveTests(IsolatedAsyncioTestCase):
    async def test_each_peak_uses_its_own_pod_window_across_backfill_cutoff(self):
        queries = []

        def respond(request):
            queries.append(request.url.params)
            return httpx.Response(200, json={"status": "success", "data": {"result": []}})

        second = dict(POD, name="pod-b", startedAt="2026-12-16T10:59:00Z", finishedAt="2026-12-16T11:00:00Z")
        async with httpx.AsyncClient(base_url="https://monitoring", transport=httpx.MockTransport(respond)) as client:
            await usage.read_metrics(client, "tenant", [POD, second, {"name": "no-timing"}], NOW)
        self.assertTrue(queries)
        for params in queries:
            self.assertEqual(params["namespace"], "tenant")
            self.assertNotIn("no-timing", params["query"])
            self.assertIn(
                '[7200s] @ ' + str(int(datetime.fromisoformat(POD['finishedAt']).timestamp())), params["query"]
            )
            self.assertIn(
                '[60s] @ ' + str(int(datetime.fromisoformat(second['finishedAt']).timestamp())), params["query"]
            )
            self.assertNotIn("[7d]", params["query"])

    async def test_release_group_uses_string_parameter_only_if_unlabelled(self):
        for labels, param, expected in [
            ({}, "acm-2.15", "acm-2.15"),
            ({"art.openshift.io/group": "acm-2.16"}, "acm-2.15", "acm-2.16"),
            ({}, ["bad"], None),
        ]:
            run = {
                "metadata": {"uid": "123", "name": "example", "labels": labels},
                "spec": {"params": [{"name": "group", "value": param}]},
            }
            summary = json.loads(usage.run_row(run, "tenant", NOW, "Succeeded", [], {})[-1])
            self.assertEqual(summary["group"], expected)

    async def test_monitoring_ca_failure_retries_without_cancelling_other_caches(self):
        with (
            patch.dict(os.environ, RESOURCE_MONITORING_URL="https://monitoring"),
            patch.object(usage.ssl, "create_default_context", side_effect=OSError("bad CA")),
            patch.object(usage.asyncio, "sleep", new=AsyncMock(side_effect=asyncio.CancelledError)),
        ):
            with self.assertRaises(asyncio.CancelledError), self.assertLogs(usage.logger, level="WARNING"):
                await usage.archive(None, None, [])

    async def test_archive_and_average_writes_stop_at_the_shared_budget(self):
        pool, conn = database(384 * 2**20)
        await usage.save_batch(conn, "tenant", [("uid", "tenant", "build", NOW, "Succeeded", "normal", "{}")])
        conn.executemany.assert_not_awaited()
        pool.fetch = AsyncMock(return_value=[{"uid": "uid", "completed": NOW, "summary": json.dumps({"pods": [POD]})}])
        with patch.object(averages, "read_average", new=AsyncMock(return_value={"cpu": 0.5})):
            await averages.collect_averages(pool, None, "tenant", NOW)
        self.assertFalse(any("UPDATE" in c.args[0] for c in conn.execute.await_args_list))

    async def test_timeline_served_even_if_optional_cache_is_full_or_fails(self):
        for size in (384 * 2**20, 0):
            pool, conn = database(size)
            pool.fetchrow = AsyncMock(return_value={"namespace": "tenant", "summary": json.dumps({"pods": [POD]})})
            if not size:
                conn.fetchval.side_effect = OSError("unavailable")
            timeline = {"samples": [{"time": 0, "cpu": 1}]}
            with (
                patch.object(app, "resource_usage_pool", new=AsyncMock(return_value=pool)),
                patch.dict(
                    os.environ, RESOURCE_MONITORING_TOKEN_FILE="/dev/null", RESOURCE_MONITORING_URL="https://monitoring"
                ),
                patch.object(app.ssl, "create_default_context", return_value=False),
                patch.object(usage, "read_timeline", new=AsyncMock(return_value=timeline)),
            ):
                result = await app.pipeline_resource_timeline(None, app.Response(), "uid", "pod-a")
            self.assertEqual(result, timeline)
            pool.execute.assert_not_awaited()
            self.assertFalse(any("UPDATE" in c.args[0] for c in conn.execute.await_args_list))

    async def test_short_average_uses_a_sample_instead_of_an_empty_subquery_grid(self):
        queries = []

        def respond(request):
            queries.append(request.url.params["query"])
            return httpx.Response(200, json={"status": "success", "data": {"result": [{"value": [1, "1"]}]}})

        pod = dict(POD, startedAt="2026-12-16T05:00:01Z", finishedAt="2026-12-16T05:00:11Z")
        async with httpx.AsyncClient(base_url="https://monitoring", transport=httpx.MockTransport(respond)) as client:
            await averages.read_average(client, "tenant", pod)
        self.assertTrue(queries)
        self.assertTrue(all("[10s:30s]" not in query for query in queries))

    async def test_average_progress_survives_cancellation_and_resumes_at_next_pod(self):
        pool, conn = database(0)
        row = {"uid": "r", "completed": NOW, "summary": json.dumps({"pods": [POD, dict(POD, name="pod-b")]})}

        async def read(sql, *args):
            return 0 if "pg_database_size" in sql else row["summary"]

        async def execute(sql, *args):
            if "UPDATE pipeline_resource_runs SET summary" in sql:
                row["summary"] = args[1]
            return "UPDATE 1"

        conn.execute.side_effect = execute
        conn.fetchval.side_effect = read
        pool.fetch = AsyncMock(return_value=[row])
        with patch.object(averages, "read_average", new=AsyncMock(side_effect=[{"cpu": 1}, asyncio.CancelledError()])):
            with self.assertRaises(asyncio.CancelledError):
                await averages.collect_averages(pool, None, "tenant", NOW)
        partial = json.loads(row["summary"])
        self.assertEqual(partial["pods"][0]["pendingAverage"], {"cpu": 1})
        self.assertNotIn("averageVersion", partial)
        self.assertNotIn("average", partial["pods"][0])
        with patch.object(averages, "read_average", new=AsyncMock(return_value={"cpu": 2})) as measure:
            await averages.collect_averages(pool, None, "tenant", NOW)
            measure.assert_awaited_once()
            self.assertEqual(measure.await_args.args[2]["name"], "pod-b")
        self.assertEqual(json.loads(row["summary"])["averageVersion"], 1)

    async def test_oversized_average_is_marked_and_does_not_trigger_rollup(self):
        pool, conn = database(0)
        row = {"uid": "r", "completed": NOW, "summary": json.dumps({"pods": [POD]})}
        pool.fetch = AsyncMock(return_value=[row])
        conn.fetchval.side_effect = lambda sql, *args: 0 if "pg_database_size" in sql else row["summary"]
        conn.execute.side_effect = lambda sql, *args: "UPDATE 0" if "SET summary=" in sql else "UPDATE 1"
        with patch.object(averages, "read_average", new=AsyncMock(return_value={"cpu": 1})):
            await averages.collect_averages(pool, None, "tenant", NOW)
        statements = [c.args[0] for c in conn.execute.await_args_list]
        self.assertTrue(any("SET average_rejected" in sql for sql in statements))
        self.assertNotIn(averages.ROLLUP, statements)

    async def test_completed_batches_commit_before_a_later_metrics_timeout(self):
        runs = [
            {
                "metadata": {"uid": uid, "name": "run-" + uid},
                "spec": {"pipelineRef": {"name": "build"}},
                "status": {
                    "completionTime": "2026-12-16T11:30:00Z",
                    "conditions": [{"type": "Succeeded", "status": "True"}],
                },
            }
            for uid in ("a", "b")
        ]

        async def pipeline_runs(*args):
            for run in runs:
                yield run

        async def pods(*args):
            for run in runs:
                uid = run["metadata"]["uid"]
                for index in range(8):
                    yield {
                        "metadata": {"name": uid + str(index), "labels": {"tekton.dev/pipelineRunUID": uid}},
                        "spec": {"containers": []},
                    }

        pool, conn = database(0)
        pool.fetch = AsyncMock(return_value=[])
        gateway = MagicMock()
        gateway.list_kube = pipeline_runs
        with (
            patch.object(usage, "list_pods", pods),
            patch.object(usage, "read_metrics", new=AsyncMock(side_effect=[{}, TimeoutError()])),
        ):
            with self.assertRaises(TimeoutError):
                await usage.collect_namespace(pool, gateway, None, "tenant", NOW)
        conn.executemany.assert_awaited_once()
        self.assertEqual([row[0] for row in conn.executemany.await_args.args[1]], ["a"])

    async def test_average_collection_can_progress_when_the_peak_pass_times_out(self):
        pool, conn = database(0)
        measure = AsyncMock()
        with (
            patch.dict(os.environ, RESOURCE_MONITORING_URL="https://monitoring", HEALTH_CACHE_TOKEN_FILE="/dev/null"),
            patch.object(usage.ssl, "create_default_context", return_value=False),
            patch.object(usage, "collect_namespace", new=AsyncMock(side_effect=TimeoutError())),
            patch.object(averages, "collect_averages", measure),
            patch.object(usage.asyncio, "sleep", new=AsyncMock(side_effect=asyncio.CancelledError)),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await usage.archive(pool, MagicMock(), ["tenant"])
        measure.assert_awaited_once()
