import asyncio
import os
import unittest
from unittest.mock import AsyncMock, patch

import asyncpg
from pipeline_ui.health_shared import COLLECTOR_LOCK, SharedHealthCache, serialize
from pipeline_ui.release_cache import GITLAB_KEY, SharedReleaseCache
from pipeline_ui.run_cache import SharedRunCache


class SnapshotLimitTests(unittest.TestCase):
    def test_oversize_and_invalid_json_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "16 MiB"):
            serialize(["x" * (16 * 1024 * 1024)])
        with self.assertRaises(ValueError):
            serialize([float("nan")])


@unittest.skipUnless(os.getenv("HEALTH_TEST_DATABASE_URL"), "Requires a disposable PostgreSQL test database")
class SharedCacheTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.cache = await SharedHealthCache.connect(("tenant",), os.environ["HEALTH_TEST_DATABASE_URL"])
        await self.cache.pool.execute(
            "DROP TABLE IF EXISTS build_health_snapshots, release_health_snapshots, pipeline_run_snapshots"
        )
        await self.cache.initialize()
        self.reader = await SharedHealthCache.connect(("tenant",), os.environ["HEALTH_TEST_DATABASE_URL"])
        self.collect = AsyncMock(return_value={"tenant": {"items": [], "errors": []}})

    async def asyncTearDown(self):
        await self.reader.close()
        await self.cache.close()

    async def refresh(self):
        await self.cache.pool.execute("UPDATE build_health_snapshots SET attempted_at=NULL, requested=true")
        async with self.cache.pool.acquire() as connection:
            await self.cache.collect_once(connection, self.collect)

    async def test_independent_readers_share_snapshots_and_survive_reconnect(self):
        self.assertFalse(await self.reader.is_ready())
        await self.refresh()
        first = (await self.reader.read(("tenant",))).entries["tenant"]
        self.assertEqual(first["generation"], 1)
        await self.reader.close()
        self.reader = await SharedHealthCache.connect(("tenant",), os.environ["HEALTH_TEST_DATABASE_URL"])
        second = (await self.reader.read(("tenant",))).entries["tenant"]
        self.assertEqual(
            (second["rows"], second["updatedAt"], second["generation"]),
            (first["rows"], first["updatedAt"], first["generation"]),
        )
        self.assertTrue(await self.reader.is_ready())
        self.assertEqual((await self.reader.read(("tenant",))).metadata(("tenant",))["refreshIntervalSeconds"], 60)

    async def test_startup_refresh_queues_idle_tenants_without_discarding_snapshots(self):
        await self.refresh()
        await self.cache.pool.execute("UPDATE build_health_snapshots SET last_used=NULL")
        await self.cache.initialize(refresh_on_start=True)
        existing = (await self.reader.read(("tenant",))).entries["tenant"]
        self.assertEqual(existing["generation"], 1)
        self.assertTrue(await self.cache.pool.fetchval("SELECT requested FROM build_health_snapshots"))
        async with self.cache.pool.acquire() as connection:
            await self.cache.collect_once(connection, self.collect)
            self.assertEqual(self.collect.await_count, 1)
            await connection.execute("UPDATE build_health_snapshots SET attempted_at=now()-interval '61 seconds'")
            await self.cache.collect_once(connection, self.collect)
        updated = (await self.reader.read(("tenant",))).entries["tenant"]
        self.assertEqual(updated["generation"], 2)
        self.assertFalse(await self.cache.pool.fetchval("SELECT requested FROM build_health_snapshots"))

    async def test_repeated_refreshes_replace_rows_and_remove_unconfigured_tenants(self):
        for _ in range(40):
            await self.refresh()
        record = await self.cache.pool.fetchrow(
            "SELECT count(*) AS rows, max(generation) AS generation FROM build_health_snapshots"
        )
        self.assertEqual((record["rows"], record["generation"]), (1, 40))
        await self.cache.pool.execute("INSERT INTO build_health_snapshots(namespace) VALUES('removed-tenant')")
        await self.cache.initialize()
        self.assertEqual(await self.cache.pool.fetchval("SELECT count(*) FROM build_health_snapshots"), 1)

    async def test_failed_oversized_and_over_budget_updates_retain_previous_snapshot(self):
        await self.refresh()
        for response in (
            {"items": [], "errors": ["Results unavailable"]},
            {"items": ["x" * (16 * 1024 * 1024)], "errors": []},
        ):
            self.collect.return_value = {"tenant": response}
            with self.assertLogs("pipeline_ui.health_shared", level="ERROR"):
                await self.refresh()
            view = await self.reader.read(("tenant",))
            self.assertEqual(view.entries["tenant"]["generation"], 1)
            self.assertTrue(view.metadata(("tenant",))["stale"])
        self.collect.return_value = {"tenant": {"items": [], "errors": []}}
        with patch("pipeline_ui.health_shared.MAX_DATABASE_BYTES", 1):
            with self.assertLogs("pipeline_ui.health_shared", level="ERROR"):
                await self.refresh()
        self.assertEqual((await self.reader.read(("tenant",))).entries["tenant"]["generation"], 1)

    async def test_cross_replica_requests_coalesce_and_idle_tenants_pause(self):
        await self.refresh()
        await asyncio.gather(*(self.reader.request(("tenant",), force=True) for _ in range(20)))
        self.assertEqual(
            await self.cache.pool.fetchval("SELECT count(*) FROM build_health_snapshots WHERE requested"), 0
        )
        await self.cache.pool.execute("UPDATE build_health_snapshots SET attempted_at=now()-interval '31 seconds'")
        await self.reader.request(("tenant",), force=True)
        async with self.cache.pool.acquire() as connection:
            await self.cache.collect_once(connection, self.collect)
        self.assertFalse(await self.cache.pool.fetchval("SELECT requested FROM build_health_snapshots"))
        self.assertEqual(self.collect.await_count, 1)
        await self.cache.pool.execute("UPDATE build_health_snapshots SET attempted_at=now()-interval '61 seconds'")
        await asyncio.gather(*(self.reader.request(("tenant",), force=True) for _ in range(20)))
        self.assertEqual(
            await self.cache.pool.fetchval("SELECT count(*) FROM build_health_snapshots WHERE requested"), 1
        )
        async with self.cache.pool.acquire() as connection:
            await self.cache.collect_once(connection, self.collect)
            await self.cache.collect_once(connection, self.collect)
        self.assertEqual(self.collect.await_count, 2)
        await self.reader.request(("tenant",), force=True)
        self.assertFalse(await self.cache.pool.fetchval("SELECT requested FROM build_health_snapshots"))
        await self.cache.pool.execute(
            "UPDATE build_health_snapshots SET attempted_at=now()-interval '1 hour', last_used=now()-interval '1 hour'"
        )
        async with self.cache.pool.acquire() as connection:
            await self.cache.collect_once(connection, self.collect)
        self.assertEqual(self.collect.await_count, 2)
        await self.reader.request(("tenant",))
        async with self.cache.pool.acquire() as connection:
            await self.cache.collect_once(connection, self.collect)
        self.assertEqual(self.collect.await_count, 3)

    async def test_clicks_during_collection_do_not_schedule_another_job(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def collect(names):
            started.set()
            await release.wait()
            return {name: {"items": [], "errors": []} for name in names}

        async with self.cache.pool.acquire() as connection:
            task = asyncio.create_task(self.cache.collect_once(connection, collect))
            try:
                await asyncio.wait_for(started.wait(), timeout=10)
                await asyncio.gather(*(self.reader.request(("tenant",), force=True) for _ in range(10)))
                self.assertFalse(await self.reader.pool.fetchval("SELECT requested FROM build_health_snapshots"))
                self.assertTrue(await self.reader.pool.fetchval("SELECT refreshing FROM build_health_snapshots"))
            finally:
                release.set()
                await task
        self.assertEqual(await self.cache.pool.fetchval("SELECT generation FROM build_health_snapshots"), 1)

    async def test_failed_gitlab_refresh_preserves_release_rows_and_build_can_publish(self):
        release = await SharedReleaseCache.connect(("tenant", GITLAB_KEY), os.environ["HEALTH_TEST_DATABASE_URL"])
        self.addAsyncCleanup(release.close)
        await release.initialize()
        release_data = {"shipments": [], "truncation": {}}
        collect = AsyncMock(
            return_value={
                GITLAB_KEY: {"items": release_data, "errors": []},
                "tenant": {"items": ["prepared"], "errors": []},
            }
        )
        async with release.pool.acquire() as connection:
            await release.collect_once(connection, collect)
            await connection.execute("UPDATE release_health_snapshots SET attempted_at=NULL, requested=true")
            collect.return_value[GITLAB_KEY] = {"items": {}, "errors": ["GitLab unavailable"]}
            with self.assertLogs("pipeline_ui.health_shared", level="ERROR"):
                await asyncio.gather(release.collect_once(connection, collect), self.refresh())
        view = await release.read(("tenant", GITLAB_KEY))
        self.assertEqual(view.entries[GITLAB_KEY]["generation"], 1)
        self.assertEqual(view.entries[GITLAB_KEY]["data"], release_data)
        self.assertTrue(view.metadata(("tenant", GITLAB_KEY))["stale"])
        self.assertEqual(view.entries["tenant"]["generation"], 2)
        self.assertEqual((await self.reader.read(("tenant",))).entries["tenant"]["generation"], 1)

    async def test_database_also_enforces_payload_limit(self):
        with self.assertRaises(asyncpg.CheckViolationError):
            await self.cache.pool.execute("UPDATE build_health_snapshots SET payload=repeat('x', 16777217)::bytea")
        self.assertIsNone(await self.cache.pool.fetchval("SELECT payload FROM build_health_snapshots"))

    async def test_only_one_collector_can_hold_the_lock(self):
        async with self.cache.pool.acquire() as connection:
            self.assertTrue(await connection.fetchval("SELECT pg_try_advisory_lock($1)", COLLECTOR_LOCK))
            try:
                with self.assertRaisesRegex(RuntimeError, "Another health collector"):
                    await self.reader.run(self.collect)
                self.collect.assert_not_awaited()
            finally:
                await connection.execute("SELECT pg_advisory_unlock($1)", COLLECTOR_LOCK)

    async def test_run_snapshots_share_generations_coalesce_and_preserve_failed_history(self):
        store = SharedRunCache(("tenant",), self.cache.pool)
        reader = SharedRunCache(("tenant",), self.reader.pool)
        await store.initialize()
        summary = {"uid": "run-uid", "namespace": "tenant", "pipeline": "lp-unified-fbc"}
        collect = AsyncMock(return_value={"tenant": {"items": [summary], "errors": []}})
        async with store.pool.acquire() as connection:
            await store.collect_once(connection, collect)
            view = await reader.read(("tenant",))
            self.assertEqual(view.entries["tenant"]["items"], [summary])
            self.assertEqual(view.entries["tenant"]["generation"], 1)
            await asyncio.gather(*(reader.request(("tenant",), force=True) for _ in range(10)))
            self.assertFalse(await connection.fetchval("SELECT requested FROM pipeline_run_snapshots"))
            await connection.execute("UPDATE pipeline_run_snapshots SET attempted_at=now()-interval '61 seconds'")
            await reader.request(("tenant",), force=True)
            self.assertTrue(await connection.fetchval("SELECT requested FROM pipeline_run_snapshots"))
            collect.return_value["tenant"] = {"items": [], "errors": ["Archive unavailable"]}
            with self.assertLogs("pipeline_ui.health_shared", level="ERROR"):
                await store.collect_once(connection, collect)
            view = await reader.read(("tenant",))
            self.assertEqual(view.entries["tenant"]["items"], [summary])
            self.assertEqual(view.entries["tenant"]["generation"], 1)
            self.assertTrue(view.metadata(("tenant",))["stale"])
            await connection.execute("UPDATE pipeline_run_snapshots SET attempted_at=NULL, requested=true")
            collect.return_value["tenant"] = {"items": ["x" * (16 * 1024 * 1024)], "errors": []}
            with self.assertLogs("pipeline_ui.health_shared", level="ERROR"):
                await store.collect_once(connection, collect)
            self.assertEqual((await reader.read(("tenant",))).entries["tenant"]["generation"], 1)
        await self.refresh()
        self.assertEqual((await self.reader.read(("tenant",))).entries["tenant"]["generation"], 1)
        self.assertNotEqual(store.lock, self.cache.lock)
