"""Bounded, demand-driven Firestore and Konflux reads shared by UI replicas."""

import asyncio
import hashlib
import json
import logging
from datetime import datetime, timezone
from functools import partial

import asyncpg
from fastapi.encoders import jsonable_encoder

from . import build_health
from .cluster import UpstreamError
from .health_shared import MAX_DATABASE_BYTES, serialize

logger = logging.getLogger(__name__)
TTL_SECONDS = 60
MAX_ENTRIES = 128
MAX_CACHE_BYTES = 64 * 1024 * 1024
MAINTENANCE_LOCK = 4182076303
SCHEMA = """
CREATE TABLE IF NOT EXISTS build_health_queries (
    key text PRIMARY KEY,
    payload bytea NOT NULL CHECK (octet_length(payload) <= 16777216),
    observed_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL
) WITH (autovacuum_vacuum_threshold=1, autovacuum_vacuum_scale_factor=0.01,
        toast.autovacuum_vacuum_threshold=1, toast.autovacuum_vacuum_scale_factor=0.01);
"""
FRESH_QUERY = "SELECT payload FROM build_health_queries WHERE key=$1 AND expires_at > clock_timestamp()"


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
        self.misses = asyncio.Semaphore(2)

    async def initialize(self):
        async with self.pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute("SELECT pg_advisory_xact_lock($1)", MAINTENANCE_LOCK)
                await connection.execute(SCHEMA)

    async def statistics(self, filters, groups):
        # The caller verifies current viewer permissions before every lookup.
        build_health.metadata_pipeline(filters, groups, datetime.now(timezone.utc))
        return await self._get(query_key(filters, groups), partial(build_health.statistics, filters, groups))

    async def get(self, source, parameters, load):
        return await self._get(source_key(source, parameters), load)

    async def _get(self, key, load):
        try:
            async with asyncio.timeout(100):
                while True:
                    payload = await self.pool.fetchval(FRESH_QUERY, key)
                    if payload is not None:
                        return json.loads(payload)
                    async with self.misses, self.pool.acquire() as connection:
                        async with connection.transaction():
                            # Slow Konflux loads can exceed the pool's ten-second
                            # statement timeout. Wait outside the pool when another
                            # replica owns this key, leaving connections available.
                            acquired = await connection.fetchval(
                                "SELECT pg_try_advisory_xact_lock($1)", int(key[:16], 16) - 2**63
                            )
                            if acquired:
                                return await self._fill(connection, key, load)
                    await asyncio.sleep(0.25)
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError, ValueError):
            logger.exception("Shared Build Health query cache is unavailable")
            # Do not fan out uncached source reads when PostgreSQL is down.
            raise UpstreamError(503, "Build Health cache is temporarily unavailable. Please retry.") from None

    async def _fill(self, connection, key, load):
        payload = await connection.fetchval(FRESH_QUERY, key)
        if payload is not None:
            return json.loads(payload)
        if await connection.fetchval("SELECT pg_database_size(current_database())") >= MAX_DATABASE_BYTES:
            raise ValueError("Shared cache database reached its write budget")
        data = jsonable_encoder(await load())
        if isinstance(data, dict) and data.get("available") is False:
            return data
        payload = serialize(data)
        # Keep maintenance short; unrelated queries load concurrently.
        await connection.execute("SELECT pg_advisory_xact_lock($1)", MAINTENANCE_LOCK)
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
        return data
