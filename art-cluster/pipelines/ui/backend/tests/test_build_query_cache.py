import asyncio
import json
import os
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from unittest.mock import ANY, AsyncMock, MagicMock, patch
from uuid import uuid4

import httpx
from fastapi.encoders import jsonable_encoder
from pipeline_ui import app as api
from pipeline_ui import build_health as health
from pipeline_ui import build_query_cache as outcomes
from pipeline_ui import konflux_activity as activity
from pipeline_ui.cluster import UpstreamError
from pipeline_ui.health_shared import SharedHealthCache
from pipeline_ui.release_cache import SharedReleaseCache
from pipeline_ui.run_cache import SharedRunCache

GROUPS = ["acm-5.0", "mce-5.0"]


class QueryKeyTests(unittest.TestCase):
    def test_query_maintenance_lock_is_separate_from_collector_locks(self):
        for collector in (SharedHealthCache, SharedReleaseCache, SharedRunCache):
            with self.subTest(collector=collector.__name__):
                self.assertNotEqual(outcomes.MAINTENANCE_LOCK, collector.lock)

    def test_equivalent_group_and_type_orders_share_a_key(self):
        filters = health.HealthQuery()
        key = outcomes.query_key(filters, GROUPS)
        self.assertEqual(key, outcomes.query_key(filters, list(reversed(GROUPS))))
        self.assertEqual(key, outcomes.query_key(health.HealthQuery(build_type=["fbc", "bundle", "image"]), GROUPS))

    def test_every_filter_and_authorized_group_set_separates_results(self):
        now = datetime.now(timezone.utc)
        filters = health.HealthQuery()
        key = outcomes.query_key(filters, GROUPS)
        for field, value in {
            "namespace": "art-acm-tenant",
            "group": GROUPS[0],
            "days": 7,
            "assembly": "stream",
            "build_type": ["bundle"],
            "name": "operator*",
            "component": "operator",
            "after": now - timedelta(hours=2),
            "before": now,
            "bucket": "hour",
            "outcome": "pending",
            "page": 1,
        }.items():
            with self.subTest(field=field):
                self.assertNotEqual(key, outcomes.query_key(filters.model_copy(update={field: value}), GROUPS))
        self.assertNotEqual(key, outcomes.query_key(filters, GROUPS[:1]))


class RouteTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_cleanup_terminates_instead_of_waiting_for_rollback(self):
        started = asyncio.Event()

        async def execute(sql, *_args):
            if sql.startswith("DELETE"):
                started.set()
                await asyncio.Event().wait()

        transaction = MagicMock(start=AsyncMock(), commit=AsyncMock(), rollback=AsyncMock())
        connection = MagicMock(execute=AsyncMock(side_effect=execute))
        connection.transaction.return_value = transaction
        pool = MagicMock(acquire=AsyncMock(return_value=connection), release=AsyncMock())
        cache = outcomes.BuildQueryCache(pool)

        async def cleanup():
            async with asyncio.timeout(0.02):
                await cache._release("key", uuid4())

        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(cleanup(), timeout=1)
        self.assertTrue(started.is_set())
        connection.terminate.assert_called_once()
        transaction.rollback.assert_not_awaited()
        transaction.commit.assert_not_awaited()
        pool.release.assert_awaited_once_with(connection, timeout=outcomes.CLEANUP_TIMEOUT)
        async with asyncio.timeout(0.1):
            await cache.writes.acquire()
            await cache.writes.acquire()
        cache.writes.release()
        cache.writes.release()

    async def test_cache_lookup_deadline_is_a_retryable_cache_error(self):
        async def stalled(*_):
            await asyncio.Event().wait()

        cache = outcomes.BuildQueryCache(MagicMock(fetchval=AsyncMock(side_effect=stalled)))
        load = AsyncMock()
        with patch.object(outcomes, "LOAD_TIMEOUT", 0.01):
            with self.assertLogs(outcomes.logger, level="ERROR"), self.assertRaises(UpstreamError) as raised:
                await cache.get("konflux", {}, load)
        self.assertEqual(raised.exception.status, 503)
        load.assert_not_awaited()

    async def test_capacity_cache_errors_preserve_available_pipeline_counts(self):
        async def get(source, _parameters, _load):
            if source == "konflux-capacity":
                raise UpstreamError(503, "Capacity cache unavailable")
            if source == "konflux-workers":
                return {"available": True, "byPlatform": []}
            return {
                "counts": {"Running": 2, "Pending": 0, "Cancelling": 0},
                "active": 2,
                "oldestPendingSeconds": None,
                "builds": [],
            }

        result = await activity.shared_load(
            MagicMock(kube_json=AsyncMock(return_value={"items": []})),
            "art-acm-tenant",
            ["art-acm-tenant"],
            cache=MagicMock(get=AsyncMock(side_effect=get)),
        )
        self.assertEqual(result["summary"]["active"], 2)
        self.assertTrue(result["coverage"]["complete"])
        self.assertFalse(result["capacity"]["available"])

    async def test_both_konflux_routes_use_the_shared_query_cache(self):
        cache = object()
        gateway = MagicMock()

        @asynccontextmanager
        async def connection(_request):
            yield gateway

        with (
            patch.object(api.app.state, "build_query_cache", cache, create=True),
            patch.object(api, "NAMESPACES", ("art-acm-tenant",)),
            patch.object(api, "request_gateway", connection),
            patch.object(activity, "snapshot", new_callable=AsyncMock, return_value={}) as detailed,
            patch.object(activity, "shared_load", new_callable=AsyncMock, return_value={}) as shared,
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=api.app), base_url="https://ui.test"
            ) as client:
                self.assertEqual((await client.get('/api/konflux-activity?namespace=art-acm-tenant')).status_code, 200)
                self.assertEqual(
                    (await client.get('/api/konflux-load?access_namespace=art-acm-tenant')).status_code, 200
                )
            detailed.assert_awaited_once_with(gateway, ("art-acm-tenant",), deadline=ANY, cache=cache)
            shared.assert_awaited_once_with(gateway, "art-acm-tenant", ("art-acm-tenant",), deadline=ANY, cache=cache)

    async def test_cache_hits_still_verify_access_and_revocation_prevents_reads(self):
        cache = AsyncMock()
        cache.statistics.return_value = {"summary": {"total": 2}}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api.app),
            base_url="https://ui.test",
            headers={"x-forwarded-access-token": "viewer"},
        ) as client:
            with (
                patch.object(api.app.state, "build_query_cache", cache, create=True),
                patch.object(api, "history_groups", new_callable=AsyncMock) as groups,
                patch.object(health, "statistics", new_callable=AsyncMock) as direct,
            ):
                groups.side_effect = [GROUPS, GROUPS[:1], UpstreamError(403, "Forbidden")]
                for expected in [GROUPS, GROUPS[:1]]:
                    response = await client.get('/api/build-health')
                    self.assertEqual(response.status_code, 200)
                    self.assertEqual(response.headers["cache-control"], "no-store")
                    self.assertEqual(cache.statistics.call_args.args[1], expected)
                    self.assertEqual(cache.statistics.call_args.args[0].days, 1)
                self.assertEqual((await client.get('/api/build-health')).status_code, 403)
                self.assertEqual(groups.await_count, 3)
                self.assertEqual(cache.statistics.await_count, 2)
                direct.assert_not_awaited()

    async def test_lifespan_reuses_the_existing_pool_and_closes_it_once(self):
        store = AsyncMock()
        cache = AsyncMock()
        with (
            patch.dict(os.environ, {"HEALTH_CACHE_DATABASE_URL": "test", "RELEASE_HEALTH_CACHE_ENABLED": "false"}),
            patch.object(api.SharedHealthCache, "connect", new_callable=AsyncMock, return_value=store),
            patch.object(api, "BuildQueryCache", return_value=cache) as factory,
        ):
            async with api.lifespan(api.app):
                factory.assert_called_once_with(store.pool)
                cache.initialize.assert_awaited_once()
                self.assertIs(api.app.state.build_query_cache, cache)
            store.close.assert_awaited_once()
            self.assertIsNone(api.app.state.build_query_cache)

    async def test_cache_failure_does_not_fan_out_direct_firestore_reads(self):
        cache = outcomes.BuildQueryCache(AsyncMock())
        cache.pool.fetchval.side_effect = OSError("Database unavailable")
        with patch.object(health, "statistics", new_callable=AsyncMock) as load:
            with self.assertLogs(outcomes.logger, level="ERROR"), self.assertRaises(UpstreamError) as raised:
                await cache.statistics(health.HealthQuery(), GROUPS)
            self.assertEqual(raised.exception.status, 503)
            load.assert_not_awaited()


@unittest.skipUnless(os.getenv("HEALTH_TEST_DATABASE_URL"), "Requires a disposable PostgreSQL test database")
class SharedQueryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = await SharedHealthCache.connect((), os.environ["HEALTH_TEST_DATABASE_URL"])
        self.reader = await SharedHealthCache.connect((), os.environ["HEALTH_TEST_DATABASE_URL"])
        self.cache = outcomes.BuildQueryCache(self.store.pool)
        self.other = outcomes.BuildQueryCache(self.reader.pool)
        await self.store.pool.execute("DROP TABLE IF EXISTS build_health_queries, build_health_query_leases")
        await self.cache.initialize()
        self.filters = health.HealthQuery()
        now = datetime.now(timezone.utc)
        self.data = {"observedAt": now.isoformat(), "builds": [{"start_time": now}], "summary": {"total": 1}}
        self.load = self.enterContext(
            patch.object(health, "statistics", new_callable=AsyncMock, return_value=self.data)
        )

    async def asyncTearDown(self):
        await self.reader.close()
        await self.store.close()

    async def expire(self):
        await self.store.pool.execute(
            "UPDATE build_health_queries SET expires_at=clock_timestamp()-interval '1 second'"
        )

    async def test_initialization_and_refresh_work_while_collectors_hold_their_locks(self):
        locks = [collector.lock for collector in (SharedHealthCache, SharedReleaseCache, SharedRunCache)]
        async with self.reader.pool.acquire() as connection:
            try:
                for lock in locks:
                    self.assertTrue(await connection.fetchval("SELECT pg_try_advisory_lock($1)", lock))
                async with asyncio.timeout(3):
                    await self.cache.initialize()
                    first = await self.cache.statistics(self.filters, GROUPS)
                    self.assertEqual(first, jsonable_encoder(self.data))
                    await self.expire()
                    self.load.return_value = {"summary": {"total": 2}}
                    self.assertEqual(await self.other.statistics(self.filters, GROUPS), self.load.return_value)
                    self.assertEqual(self.load.await_count, 2)
                    self.assertEqual(
                        await self.store.pool.fetchval("SELECT count(*) FROM build_health_query_leases"), 0
                    )
            finally:
                for lock in locks:
                    await connection.execute("SELECT pg_advisory_unlock($1)", lock)

    async def test_replicas_reuse_serialized_results_until_expiry_then_refresh_on_demand(self):
        await asyncio.gather(self.cache.initialize(), self.other.initialize())
        first = await self.cache.statistics(self.filters, GROUPS)
        self.assertEqual(first, jsonable_encoder(self.data))
        await self.other.initialize()
        self.assertEqual(await self.other.statistics(self.filters, GROUPS), first)
        self.assertEqual(self.load.await_count, 1)
        lifetime = await self.store.pool.fetchval(
            "SELECT extract(epoch FROM expires_at-observed_at) FROM build_health_queries"
        )
        self.assertAlmostEqual(float(lifetime), 60, places=2)
        await self.expire()
        # Expiry itself performs no collection. Only the next request refreshes.
        self.assertEqual(self.load.await_count, 1)
        self.load.return_value = {"summary": {"total": 2}}
        self.assertEqual(await self.other.statistics(self.filters, GROUPS), self.load.return_value)
        self.assertEqual(self.load.await_count, 2)

    async def test_concurrent_misses_and_expired_reads_coalesce_across_pools(self):
        async def slow_load(*_):
            await asyncio.sleep(0.05)
            return self.data

        self.load.side_effect = slow_load
        for _ in range(2):
            results = await asyncio.gather(
                *(cache.statistics(self.filters, GROUPS) for cache in [self.cache, self.other] * 5)
            )
            self.assertTrue(all(result == results[0] for result in results))
            await self.expire()
        self.assertEqual(self.load.await_count, 2)

    async def test_slow_misses_leave_capacity_for_hits_and_shared_health_readiness(self):
        await self.store.initialize()
        cached = await self.cache.statistics(self.filters, GROUPS)
        started = asyncio.Event()
        release = asyncio.Event()
        count = 0

        async def load(*_):
            nonlocal count
            count += 1
            if count == 6:
                started.set()
            await release.wait()
            return self.data

        self.load.side_effect = load
        tasks = [
            asyncio.create_task(self.cache.statistics(health.HealthQuery(name=f"operator-{index}"), GROUPS))
            for index in range(6)
        ]
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
            self.assertEqual(count, 6)
            self.assertEqual(await asyncio.wait_for(self.cache.statistics(self.filters, GROUPS), timeout=1), cached)
            self.assertTrue(await asyncio.wait_for(self.store.is_ready(), timeout=1))
        finally:
            release.set()
            await asyncio.gather(*tasks)

    async def test_scope_filters_and_pagination_do_not_reuse_another_result(self):
        for filters, groups in [
            (self.filters, GROUPS),
            (self.filters, GROUPS[:1]),
            (health.HealthQuery(page=1), GROUPS),
            (health.HealthQuery(outcome="pending"), GROUPS),
            (health.HealthQuery(build_type=["fbc"]), GROUPS),
        ]:
            await self.cache.statistics(filters, groups)
        self.assertEqual(self.load.await_count, 5)

    async def test_invalid_scope_or_time_bounds_never_read_the_cache(self):
        with patch.object(self.cache, "pool", AsyncMock()) as pool:
            for filters, groups in [
                (health.HealthQuery(group="foreign"), GROUPS),
                (health.HealthQuery(), []),
                (health.HealthQuery(before=datetime.now(timezone.utc) + timedelta(hours=1)), GROUPS),
            ]:
                with self.assertRaises(UpstreamError):
                    await self.cache.statistics(filters, groups)
            pool.fetchval.assert_not_awaited()
            self.load.assert_not_awaited()

    async def test_failed_loads_are_not_cached_and_can_be_retried(self):
        await self.cache.statistics(self.filters, GROUPS)
        await self.expire()
        self.load.side_effect = UpstreamError(503, "Firestore unavailable")
        with self.assertRaises(UpstreamError):
            await self.other.statistics(self.filters, GROUPS)
        self.assertIsNone(
            await self.store.pool.fetchval(outcomes.FRESH_QUERY, outcomes.query_key(self.filters, GROUPS))
        )
        self.load.side_effect = None
        await self.other.statistics(self.filters, GROUPS)
        self.assertEqual(self.load.await_count, 3)

    async def test_cancellation_releases_the_cross_replica_lock(self):
        started = asyncio.Event()

        async def load(*_):
            started.set()
            await asyncio.Event().wait()

        self.load.side_effect = load
        task = asyncio.create_task(self.cache.statistics(self.filters, GROUPS))
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.load.side_effect = None
        self.assertEqual(
            await asyncio.wait_for(self.other.statistics(self.filters, GROUPS), timeout=5), jsonable_encoder(self.data)
        )

    async def test_entry_and_byte_limits_evict_old_results_and_expired_entries_are_removed(self):
        with patch.object(outcomes, "MAX_ENTRIES", 2):
            for page in range(3):
                await self.cache.statistics(health.HealthQuery(page=page), GROUPS)
            self.assertEqual(await self.store.pool.fetchval("SELECT count(*) FROM build_health_queries"), 2)
        one_payload = len(outcomes.serialize(jsonable_encoder(self.data)))
        with patch.object(outcomes, "MAX_CACHE_BYTES", one_payload):
            await self.cache.statistics(health.HealthQuery(page=3), GROUPS)
            self.assertEqual(await self.store.pool.fetchval("SELECT count(*) FROM build_health_queries"), 1)
        await self.expire()
        await self.cache.statistics(health.HealthQuery(page=4), GROUPS)
        self.assertEqual(await self.store.pool.fetchval("SELECT count(*) FROM build_health_queries"), 1)

    async def test_database_write_budget_rejects_publication(self):
        with patch.object(outcomes, "MAX_DATABASE_BYTES", 1):
            with self.assertLogs(outcomes.logger, level="ERROR"), self.assertRaises(UpstreamError):
                await self.cache.statistics(self.filters, GROUPS)
        self.assertEqual(await self.store.pool.fetchval("SELECT count(*) FROM build_health_queries"), 0)
        self.load.assert_not_awaited()

    async def test_database_growth_during_source_load_prevents_publication(self):
        async def load(*_):
            # Capacity was available at preflight but not when publishing.
            outcomes.MAX_DATABASE_BYTES = 1
            return self.data

        self.load.side_effect = load
        with patch.object(outcomes, "MAX_DATABASE_BYTES", outcomes.MAX_DATABASE_BYTES):
            with self.assertLogs(outcomes.logger, level="ERROR"), self.assertRaises(UpstreamError):
                await self.cache.statistics(self.filters, GROUPS)
        self.load.assert_awaited_once()
        self.assertEqual(await self.store.pool.fetchval("SELECT count(*) FROM build_health_queries"), 0)

    async def test_database_write_budget_does_not_block_existing_cached_results(self):
        first = await self.cache.statistics(self.filters, GROUPS)
        with patch.object(outcomes, "MAX_DATABASE_BYTES", 1):
            self.assertEqual(await self.other.statistics(self.filters, GROUPS), first)
        self.load.assert_awaited_once()

    async def test_contended_slow_keys_leave_miss_slots_available_for_other_keys(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def slow():
            started.set()
            await release.wait()
            return {"value": 1}

        source = AsyncMock(side_effect=slow)
        first = asyncio.create_task(self.cache.get("konflux", {"namespace": "one"}, source))
        waiting = []
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
            waiting = [asyncio.create_task(self.other.get("konflux", {"namespace": "one"}, source)) for _ in range(2)]
            await asyncio.sleep(0.1)
            result = await asyncio.wait_for(
                self.other.get("konflux", {"namespace": "two"}, AsyncMock(return_value={"value": 2})), timeout=1
            )
            self.assertEqual(result, {"value": 2})
            source.assert_awaited_once()
        finally:
            release.set()
            await asyncio.gather(first, *waiting)
        source.assert_awaited_once()

    async def test_unavailable_source_results_are_not_cached(self):
        load = AsyncMock(return_value={"available": False, "error": "Unavailable"})
        await self.cache.get("konflux-workers", {"namespace": "tenant"}, load)
        load.return_value = {"available": True, "assigned": 2}
        self.assertEqual(await self.other.get("konflux-workers", {"namespace": "tenant"}, load), load.return_value)
        self.assertEqual(load.await_count, 2)

    async def test_konflux_views_share_sources_and_recheck_access_without_leaking_details(self):
        now = datetime.now(timezone.utc)
        created = (now - timedelta(minutes=5)).isoformat()
        builds = {
            "counts": {"Running": 0, "Pending": 1, "Cancelling": 0},
            "active": 1,
            "oldestPendingSeconds": 300,
            "oldestPendingCreated": created,
            "builds": [
                {
                    "uid": "private-uid",
                    "name": "private-build",
                    "component": "private-component",
                    "status": "Pending",
                    "created": created,
                    "started": None,
                    "ageSeconds": 300,
                }
            ],
            "detailsTruncated": False,
        }
        gateway = MagicMock(kube_json=AsyncMock(return_value={"items": []}))

        @asynccontextmanager
        async def connection(_namespace):
            yield MagicMock()

        with (
            patch.object(activity, "konflux_client", connection),
            patch.object(activity, "read_tenant", new_callable=AsyncMock, return_value=builds) as read,
            patch.object(
                activity.konflux_workers,
                "read_tenant",
                new_callable=AsyncMock,
                return_value={"available": True, "byPlatform": []},
            ) as workers,
            patch.object(
                activity.konflux_capacity,
                "read_capacity",
                new_callable=AsyncMock,
                return_value={"available": True, "minimum": 104, "byArchitecture": []},
            ) as capacity,
        ):
            names = ["art-acm-tenant", "art-openshift-tenant"]
            first = await activity.snapshot(gateway, ["art-acm-tenant"], cache=self.cache)
            shared = await activity.shared_load(gateway, "art-acm-tenant", names, cache=self.other)
            repeated = await activity.shared_load(gateway, "art-acm-tenant", names, cache=self.cache)
            self.assertEqual(read.await_count, 2)
            self.assertEqual(workers.await_count, 2)
            capacity.assert_awaited_once()
            self.assertEqual(gateway.kube_json.await_count, 3)
            self.assertEqual(first["fetchedAt"], shared["fetchedAt"])
            self.assertEqual(shared["summary"]["active"], 2)
            self.assertEqual(repeated["summary"]["counts"], shared["summary"]["counts"])
            for private in ("private-uid", "private-build", "private-component", *names, "ocp-art-tenant"):
                self.assertNotIn(private, json.dumps(shared))

            class Later(datetime):
                @classmethod
                def now(cls, tz=None):
                    return datetime.now(tz) + timedelta(seconds=6)

            with patch.object(activity, "datetime", Later):
                aged = await activity.snapshot(gateway, ["art-acm-tenant"], cache=self.other)
            self.assertEqual(aged["fetchedAt"], first["fetchedAt"])
            self.assertGreaterEqual(
                aged["tenants"][0]["builds"][0]["ageSeconds"], first["tenants"][0]["builds"][0]["ageSeconds"] + 5
            )
            self.assertEqual(read.await_count, 2)

            async def access(_method, path, **_kwargs):
                if "art-openshift-tenant" in path:
                    raise UpstreamError(403, "Denied")
                return {"items": []}

            gateway.kube_json.side_effect = access
            detailed = await activity.snapshot(gateway, names, cache=self.other)
            denied = next(row for row in detailed["tenants"] if row["artNamespace"] == "art-openshift-tenant")
            self.assertFalse(denied["available"])
            self.assertNotIn("builds", denied)
            with self.assertRaises(UpstreamError):
                await activity.shared_load(gateway, "art-openshift-tenant", names, cache=self.other)
            self.assertEqual(read.await_count, 2)
            await self.expire()
            await activity.shared_load(gateway, "art-acm-tenant", names, cache=self.other)
            self.assertEqual(read.await_count, 4)
            self.assertEqual(workers.await_count, 4)
            self.assertEqual(capacity.await_count, 2)

    async def test_konflux_failed_reads_are_not_published_as_empty_success(self):
        gateway = MagicMock(kube_json=AsyncMock(return_value={"items": []}))
        with patch.object(activity, "read_tenant", new_callable=AsyncMock) as read:
            read.side_effect = UpstreamError(503, "Konflux unavailable")
            failed = await activity.snapshot(gateway, ["art-acm-tenant"], cache=self.cache)
            self.assertFalse(failed["coverage"]["complete"])
            self.assertIsNone(failed["summary"]["active"])
            read.side_effect = None
            read.return_value = {
                "counts": {"Running": 0, "Pending": 0, "Cancelling": 0},
                "active": 0,
                "oldestPendingSeconds": None,
                "builds": [],
            }
            result = await activity.snapshot(gateway, ["art-acm-tenant"], cache=self.other)
            self.assertTrue(result["coverage"]["complete"])
            self.assertEqual(result["summary"]["active"], 0)
            self.assertEqual(read.await_count, 2)

    async def test_cold_konflux_snapshot_can_start_all_eight_source_reads(self):
        await self.store.initialize()
        started, release = asyncio.Event(), asyncio.Event()
        count = 0

        async def track():
            nonlocal count
            count += 1
            if count == 8:
                started.set()
            await release.wait()

        async def builds(*_):
            await track()
            return {
                "counts": {"Running": 1, "Pending": 0, "Cancelling": 0},
                "active": 1,
                "oldestPendingSeconds": None,
                "builds": [],
            }

        async def workers(*_):
            await track()
            return {"available": True, "byPlatform": []}

        @asynccontextmanager
        async def connection(_namespace):
            yield MagicMock()

        with (
            patch.object(activity, "konflux_client", connection),
            patch.object(activity, "read_tenant", side_effect=builds),
            patch.object(activity.konflux_workers, "read_tenant", side_effect=workers),
            patch.object(
                activity.konflux_capacity,
                "read_capacity",
                new_callable=AsyncMock,
                return_value={"available": True, "byArchitecture": []},
            ),
        ):
            task = asyncio.create_task(
                activity.snapshot(
                    MagicMock(kube_json=AsyncMock(return_value={"items": []})),
                    ["art-acm-tenant", "art-openshift-tenant", "art-coo-tenant", "art-kueue-tenant"],
                    include_worker_usage=True,
                    cache=self.cache,
                )
            )
            try:
                await asyncio.wait_for(started.wait(), timeout=5)
                self.assertEqual(count, 8)
                self.assertTrue(await asyncio.wait_for(self.store.is_ready(), timeout=1))
            finally:
                release.set()
                result = await asyncio.wait_for(task, timeout=5)
        self.assertTrue(result["coverage"]["complete"])
        self.assertTrue(result["workerUsage"]["coverage"]["complete"])
        self.assertEqual(result["summary"]["active"], 4)

    async def test_abandoned_leases_expire_and_stale_owners_cannot_publish(self):
        parameters = {"namespace": "tenant"}
        key = outcomes.source_key("konflux", parameters)
        abandoned = uuid4()
        await self.store.pool.execute(
            """INSERT INTO build_health_query_leases(key, owner, expires_at)
               VALUES($1, $2, clock_timestamp()-interval '1 second')""",
            key,
            abandoned,
        )
        load = AsyncMock(return_value={"current": True})
        self.assertEqual(await self.other.get("konflux", parameters, load), {"current": True})
        with self.assertRaisesRegex(ValueError, "lease expired"):
            await self.cache._publish(key, abandoned, outcomes.serialize({"stale": True}))
        self.assertEqual(await self.cache.get("konflux", parameters, load), {"current": True})
        load.assert_awaited_once()
        self.assertEqual(await self.store.pool.fetchval("SELECT count(*) FROM build_health_query_leases"), 0)

    async def test_in_flight_lease_limit_blocks_new_source_loads(self):
        owner = uuid4()
        load = AsyncMock(return_value={"current": True})
        with patch.object(outcomes, "MAX_ENTRIES", 1):
            self.assertTrue(await self.cache._claim("busy", owner))
            with self.assertLogs(outcomes.logger, level="ERROR"), self.assertRaises(UpstreamError):
                await self.other.get("konflux", {"namespace": "another"}, load)
            load.assert_not_awaited()
            await self.cache._release("busy", owner)
            self.assertEqual(await self.other.get("konflux", {"namespace": "another"}, load), {"current": True})

    async def test_source_errors_propagate_unchanged_and_release_the_lease(self):
        for error in (ValueError("Invalid PipelineRun page"), TimeoutError("Worker source timed out")):
            with self.subTest(error=type(error).__name__):
                load = AsyncMock(side_effect=error)
                with self.assertNoLogs(outcomes.logger, level="ERROR"):
                    with self.assertRaises(type(error)) as raised:
                        await self.cache.get("konflux", {"namespace": "tenant"}, load)
                self.assertIs(raised.exception, error)
                self.assertEqual(await self.store.pool.fetchval("SELECT count(*) FROM build_health_query_leases"), 0)

    async def test_waiters_poll_active_leases_without_claiming_a_write_slot(self):
        parameters = {"namespace": "tenant"}
        key = outcomes.source_key("konflux", parameters)
        owner = uuid4()
        self.assertTrue(await self.cache._claim(key, owner))
        polled = asyncio.Event()

        async def fetchval(query, *args):
            result = await self.reader.pool.fetchval(query, *args)
            if query == outcomes.LEASED_QUERY and result:
                polled.set()
            return result

        pool = MagicMock(wraps=self.reader.pool)
        pool.fetchval = AsyncMock(side_effect=fetchval)
        reader = outcomes.BuildQueryCache(pool)
        load = AsyncMock(return_value={"current": True})
        with patch.object(reader, "_claim", wraps=reader._claim) as claim:
            task = asyncio.create_task(reader.get("konflux", parameters, load))
            try:
                await asyncio.wait_for(polled.wait(), timeout=5)
                claim.assert_not_called()
                load.assert_not_awaited()
            finally:
                await self.cache._release(key, owner)
                result = await asyncio.wait_for(task, timeout=5)
            self.assertEqual(result, {"current": True})
            claim.assert_awaited_once()
            load.assert_awaited_once()

    async def test_lookup_cancellation_does_not_wait_indefinitely_for_cleanup(self):
        started = asyncio.Event()

        async def load():
            await self.cache.writes.acquire()
            await self.cache.writes.acquire()
            started.set()
            await asyncio.Event().wait()

        with patch.object(outcomes, "LOAD_TIMEOUT", 0.1), patch.object(outcomes, "CLEANUP_TIMEOUT", 0.02):
            try:
                with self.assertLogs(outcomes.logger, level="ERROR"), self.assertRaises(UpstreamError) as raised:
                    await asyncio.wait_for(self.cache.get("konflux", {}, load), timeout=1)
                self.assertEqual(raised.exception.status, 503)
                self.assertTrue(started.is_set())
            finally:
                self.cache.writes.release()
                self.cache.writes.release()
        # Cleanup could not acquire a write slot; the expired lease is reclaimed.
        self.assertEqual(
            await self.other.get("konflux", {}, AsyncMock(return_value={"current": True})), {"current": True}
        )

    async def test_failed_write_is_aborted_and_the_pool_remains_usable(self):
        owner = uuid4()
        with self.assertRaisesRegex(RuntimeError, "Abort this write"):
            async with self.cache._write() as connection:
                await connection.execute(
                    """INSERT INTO build_health_query_leases(key, owner, expires_at)
                       VALUES('aborted', $1, clock_timestamp()+interval '100 seconds')""",
                    owner,
                )
                raise RuntimeError("Abort this write")
        self.assertFalse(
            await self.reader.pool.fetchval(
                "SELECT EXISTS(SELECT 1 FROM build_health_query_leases WHERE key='aborted')"
            )
        )
        self.assertTrue(await self.cache._claim("aborted", owner))
        await self.cache._release("aborted", owner)
