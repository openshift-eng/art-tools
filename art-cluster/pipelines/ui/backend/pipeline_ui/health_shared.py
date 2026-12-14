"""Bounded PostgreSQL health snapshots shared by all UI replicas."""

import asyncio
import json
import logging
from datetime import datetime, timezone
from time import monotonic

import asyncpg

from .health_cache import REFRESH_SECONDS, HealthCache, encode_rows

logger = logging.getLogger(__name__)
MAX_SNAPSHOT_BYTES = 16 * 1024 * 1024
MAX_DATABASE_BYTES = 512 * 1024 * 1024
COLLECTOR_LOCK = 4182076301

SCHEMA = """
CREATE TABLE IF NOT EXISTS {table} (
    namespace text PRIMARY KEY,
    payload bytea CONSTRAINT {table}_payload_check CHECK (octet_length(payload) <= 16777216),
    observed_at timestamptz,
    generation bigint NOT NULL DEFAULT 0,
    last_used timestamptz,
    requested boolean NOT NULL DEFAULT false,
    attempted_at timestamptz,
    refreshing boolean NOT NULL DEFAULT false,
    failed boolean NOT NULL DEFAULT false
) WITH (autovacuum_vacuum_threshold=1, autovacuum_vacuum_scale_factor=0.01,
        toast.autovacuum_vacuum_threshold=1, toast.autovacuum_vacuum_scale_factor=0.01);
"""


def serialize(items):
    payload = json.dumps(items, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    if len(payload) > MAX_SNAPSHOT_BYTES:
        raise ValueError("Health snapshot exceeds the 16 MiB tenant limit")
    return payload


class SharedHealthCache:
    table = "build_health_snapshots"
    lock = COLLECTOR_LOCK
    decode = staticmethod(lambda payload: {"rows": encode_rows(payload)})
    collection_timeout = 180

    def __init__(self, namespaces, pool):
        self.namespaces = tuple(namespaces)
        self.pool = pool

    @classmethod
    async def connect(cls, namespaces, dsn):
        pool = await asyncpg.create_pool(
            dsn,
            min_size=1,
            max_size=3,
            command_timeout=10,
            server_settings={"application_name": "pipeline-health", "statement_timeout": "10000"},
        )
        return cls(namespaces, pool)

    async def close(self):
        await self.pool.close()

    async def initialize(self, *, refresh_on_start=False):
        async with self.pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute(SCHEMA.format(table=self.table))
                # Retention is exactly one row per configured namespace. Refresh
                # requests live in that row, so no queue or history can accumulate.
                await connection.execute(
                    f"DELETE FROM {self.table} WHERE NOT (namespace = ANY($1::text[]))", list(self.namespaces)
                )
                await connection.executemany(
                    f"INSERT INTO {self.table}(namespace) VALUES($1) ON CONFLICT DO NOTHING",
                    [(name,) for name in self.namespaces],
                )
                await connection.execute(
                    f"UPDATE {self.table} SET refreshing=false, requested=requested OR $1", refresh_on_start
                )

    async def is_ready(self):
        try:
            count = await self.pool.fetchval(
                f"SELECT count(*) FROM {self.table} WHERE namespace=ANY($1::text[]) AND payload IS NOT NULL",
                list(self.namespaces),
            )
            return count == len(self.namespaces)
        except (asyncpg.PostgresError, OSError, TimeoutError):
            return False

    async def read(self, namespaces):
        records = await self.pool.fetch(f"SELECT * FROM {self.table} WHERE namespace=ANY($1::text[])", list(namespaces))
        view = HealthCache(namespaces, None)
        view.pending.clear()
        wall_now = datetime.now(timezone.utc)
        for record in records:
            name = record["namespace"]
            if record["payload"] is not None:
                view.entries[name] = {
                    **self.decode(json.loads(record["payload"])),
                    "observed": monotonic() - (wall_now - record["observed_at"]).total_seconds(),
                    "updatedAt": record["observed_at"].isoformat(),
                    "generation": record["generation"],
                }
            if record["attempted_at"] is not None:
                view.attempted[name] = monotonic() - (wall_now - record["attempted_at"]).total_seconds()
            if record["failed"]:
                view.failures.add(name)
            if record["refreshing"]:
                view.refreshing.add(name)
            if record["requested"]:
                view.pending.add(name)
        return view

    async def request(self, namespaces, *, force=False):
        # Throttle activity writes during polling. A boolean request coalesces
        # refreshes across replicas, including requests during an active job.
        return await self.pool.fetch(
            f"""UPDATE {self.table} SET last_used=clock_timestamp(),
               requested=requested OR (NOT refreshing AND (attempted_at IS NULL
                   OR attempted_at <= clock_timestamp()-make_interval(secs => $3)))
               WHERE namespace=ANY($1::text[])
                 AND ($2 OR last_used IS NULL OR last_used < clock_timestamp()-interval '5 seconds')
               RETURNING namespace, requested, refreshing""",
            list(namespaces),
            force,
            REFRESH_SECONDS,
        )

    async def track_demand(self, view, keys, *, force=False):
        if not keys:
            return
        for state in await self.request(keys, force=force):
            key = state["namespace"]
            (view.pending.add if state["requested"] else view.pending.discard)(key)
            (view.refreshing.add if state["refreshing"] else view.refreshing.discard)(key)

    async def collect_once(self, connection, collect):
        records = await connection.fetch(
            f"""UPDATE {self.table} SET refreshing=true, requested=false, attempted_at=clock_timestamp()
               WHERE (attempted_at IS NULL OR attempted_at <= clock_timestamp()-make_interval(secs => $1))
                 AND (requested OR payload IS NULL OR last_used > clock_timestamp()-interval '300 seconds')
               RETURNING namespace""",
            REFRESH_SECONDS,
        )
        names = [record["namespace"] for record in records]
        if not names:
            return
        observed = datetime.now(timezone.utc)
        try:
            async with asyncio.timeout(self.collection_timeout):
                collected = await collect(tuple(names))
            for name in names:
                try:
                    data = collected[name]
                    if data["errors"]:
                        raise ValueError("Incomplete health collection")
                    payload = serialize(data["items"])
                    size = await connection.fetchval("SELECT pg_database_size(current_database())")
                    if size >= MAX_DATABASE_BYTES:
                        raise ValueError("Health database reached its 512 MiB write budget")
                    await connection.execute(
                        f"""UPDATE {self.table} SET payload=$2, observed_at=$3,
                           generation=generation+1, failed=false WHERE namespace=$1""",
                        name,
                        payload,
                        observed,
                    )
                except Exception:
                    logger.exception("Retaining previous %s snapshot for %s", self.table, name)
                    await connection.execute(f"UPDATE {self.table} SET failed=true WHERE namespace=$1", name)
        except Exception:
            logger.exception("Collection failed for %s", self.table)
            await connection.execute(f"UPDATE {self.table} SET failed=true WHERE namespace=ANY($1::text[])", names)
        finally:
            await connection.execute(f"UPDATE {self.table} SET refreshing=false WHERE namespace=ANY($1::text[])", names)

    async def run(self, collect, *, refresh_on_start=False):
        # Hold the session lock through collection and publication. Rollouts can
        # briefly overlap collectors, but only one may read Results or publish.
        async with self.pool.acquire() as connection:
            if not await connection.fetchval("SELECT pg_try_advisory_lock($1)", self.lock):
                raise RuntimeError(f"Another health collector holds the database lock for {self.table}")
            try:
                await self.initialize(refresh_on_start=refresh_on_start)
                while True:
                    await self.collect_once(connection, collect)
                    await asyncio.sleep(1)
            finally:
                await connection.execute("SELECT pg_advisory_unlock($1)", self.lock)
