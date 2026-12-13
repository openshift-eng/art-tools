"""Bounded, demand-driven Firestore and Konflux reads shared by UI replicas."""

import asyncio
import hashlib
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from functools import partial
from uuid import uuid4

import asyncpg
from fastapi.encoders import jsonable_encoder

from . import build_health
from .cluster import UpstreamError
from .health_shared import MAX_DATABASE_BYTES, serialize

logger = logging.getLogger(__name__)
TTL_SECONDS = 60
LOAD_TIMEOUT = 100
CLEANUP_TIMEOUT = 1
MAX_ENTRIES = 128
MAX_CACHE_BYTES = 64 * 1024 * 1024
# Collector session locks occupy 4182076301 through 4182076303.
MAINTENANCE_LOCK = 4182076304
SCHEMA = """
CREATE TABLE IF NOT EXISTS build_health_queries (
    key text PRIMARY KEY,
    payload bytea NOT NULL CHECK (octet_length(payload) <= 16777216),
    observed_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL
) WITH (autovacuum_vacuum_threshold=1, autovacuum_vacuum_scale_factor=0.01,
        toast.autovacuum_vacuum_threshold=1, toast.autovacuum_vacuum_scale_factor=0.01);
CREATE TABLE IF NOT EXISTS build_health_query_leases (
    key text PRIMARY KEY,
    owner uuid NOT NULL,
    expires_at timestamptz NOT NULL
);
"""
FRESH_QUERY = "SELECT payload FROM build_health_queries WHERE key=$1 AND expires_at > clock_timestamp()"
LEASED_QUERY = "SELECT EXISTS(SELECT 1 FROM build_health_query_leases WHERE key=$1 AND expires_at > clock_timestamp())"


def source_key(source, parameters):
    scope = {"version": 1, "source": source, "parameters": parameters}
    return hashlib.sha256(json.dumps(scope, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def query_key(filters, groups):
    values = filters.model_dump(mode="json")
    values["build_type"] = sorted(filters.build_type or build_health.build_history.COLLECTIONS)
    return source_key("firestore", {"groups": sorted(set(groups)), "filters": values})


class BuildQueryCache:
    def __init__(self, pool):
        self.pool = pool
        # The shared pool has three connections. Reserve one for hits/readiness.
        self.writes = asyncio.Semaphore(2)

    @asynccontextmanager
    async def _write(self):
        async with self.writes:
            connection = await self.pool.acquire()
            try:
                transaction = connection.transaction()
                await transaction.start()
                await connection.execute("SELECT pg_advisory_xact_lock($1)", MAINTENANCE_LOCK)
                yield connection
                await transaction.commit()
            except BaseException:
                # Closing the connection aborts the transaction without waiting
                # for ROLLBACK behind an unacknowledged statement cancellation.
                connection.terminate()
                raise
            finally:
                await self.pool.release(connection, timeout=CLEANUP_TIMEOUT)

    async def initialize(self):
        async with self._write() as connection:
            await connection.execute(SCHEMA)

    async def statistics(self, filters, groups):
        # The caller verifies current viewer permissions before every lookup.
        build_health.metadata_pipeline(filters, groups, datetime.now(timezone.utc))
        return await self._get(query_key(filters, groups), partial(build_health.statistics, filters, groups))

    async def get(self, source, parameters, load):
        return await self._get(source_key(source, parameters), load)

    @asynccontextmanager
    async def _cache_io(self):
        try:
            yield
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError, ValueError):
            logger.exception("Shared Build Health query cache is unavailable")
            # Do not fan out uncached source reads when PostgreSQL is down.
            raise UpstreamError(503, "Build Health cache is temporarily unavailable. Please retry.") from None

    async def _get(self, key, load):
        deadline = asyncio.timeout(LOAD_TIMEOUT)
        try:
            async with deadline:
                return await self._lookup(key, load)
        except TimeoutError:
            if not deadline.expired():
                raise
            logger.error("Shared Build Health query lookup timed out")
            raise UpstreamError(503, "Build Health cache is temporarily unavailable. Please retry.") from None

    async def _lookup(self, key, load):
        while True:
            async with self._cache_io():
                payload = await self.pool.fetchval(FRESH_QUERY, key)
                if payload is not None:
                    return json.loads(payload)
                # Waiters stay on the read path instead of queueing behind the
                # owner at the global write lock. _claim rechecks atomically.
                leased = await self.pool.fetchval(LEASED_QUERY, key)
                owner = uuid4()
                acquired = not leased and await self._claim(key, owner)
            if not acquired:
                await asyncio.sleep(0.25)
                continue
            try:
                # Source exceptions keep their original classification. Only
                # cache I/O and encoding failures are translated as cache errors.
                result = await load()
                async with self._cache_io():
                    data = jsonable_encoder(result)
                    if isinstance(data, dict) and data.get("available") is False:
                        return data
                    await self._publish(key, owner, serialize(data))
                return data
            finally:
                try:
                    async with asyncio.timeout(CLEANUP_TIMEOUT):
                        await self._release(key, owner)
                except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError):
                    logger.exception("Query lease cleanup failed; the lease will expire")

    async def _claim(self, key, owner):
        async with self._write() as connection:
            if await connection.fetchval(FRESH_QUERY, key) is not None:
                return False
            await connection.execute("DELETE FROM build_health_query_leases WHERE expires_at <= clock_timestamp()")
            if await connection.fetchval("SELECT EXISTS(SELECT 1 FROM build_health_query_leases WHERE key=$1)", key):
                return False
            if await connection.fetchval("SELECT count(*) FROM build_health_query_leases") >= MAX_ENTRIES:
                raise ValueError("Shared query cache reached its in-flight limit")
            if await connection.fetchval("SELECT pg_database_size(current_database())") >= MAX_DATABASE_BYTES:
                raise ValueError("Shared cache database reached its write budget")
            await connection.execute(
                """INSERT INTO build_health_query_leases(key, owner, expires_at)
                   VALUES($1, $2, clock_timestamp()+make_interval(secs => $3))""",
                key,
                owner,
                LOAD_TIMEOUT,
            )
            return True

    async def _release(self, key, owner):
        async with self._write() as connection:
            await connection.execute("DELETE FROM build_health_query_leases WHERE key=$1 AND owner=$2", key, owner)

    async def _publish(self, key, owner, payload):
        async with self._write() as connection:
            if not await connection.fetchval(
                """SELECT EXISTS(SELECT 1 FROM build_health_query_leases
                   WHERE key=$1 AND owner=$2 AND expires_at > clock_timestamp())""",
                key,
                owner,
            ):
                raise ValueError("Query lease expired before publication")
            await connection.execute("DELETE FROM build_health_queries WHERE expires_at <= clock_timestamp()")
            if await connection.fetchval("SELECT pg_database_size(current_database())") >= MAX_DATABASE_BYTES:
                raise ValueError("Shared cache database reached its write budget")
            await connection.execute(
                """INSERT INTO build_health_queries(key, payload, observed_at, expires_at)
                   VALUES($1, $2, clock_timestamp(), clock_timestamp()+make_interval(secs => $3))
                   ON CONFLICT (key) DO UPDATE SET payload=EXCLUDED.payload,
                       observed_at=EXCLUDED.observed_at, expires_at=EXCLUDED.expires_at""",
                key,
                payload,
                TTL_SECONDS,
            )
            await connection.execute(
                """DELETE FROM build_health_queries WHERE key IN (
                       SELECT key FROM (
                           SELECT key, row_number() OVER recent AS position,
                               sum(octet_length(payload)) OVER recent AS bytes
                           FROM build_health_queries
                           WINDOW recent AS (ORDER BY observed_at DESC, key)
                       ) ranked WHERE position > $1 OR bytes > $2
                   )""",
                MAX_ENTRIES,
                MAX_CACHE_BYTES,
            )
