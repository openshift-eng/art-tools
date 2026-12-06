"""Per-process health snapshots refreshed by one background collector."""

import asyncio
import json
import logging
from datetime import datetime, timezone
from time import monotonic

from .health import health_order

logger = logging.getLogger(__name__)
REFRESH_SECONDS = 60


def encode_rows(items):
    return [
        (health_order(item), json.dumps(item, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode())
        for item in items
    ]


class HealthCache:
    def __init__(self, namespaces, collect, *, refresh_seconds=REFRESH_SECONDS, idle_seconds=300):
        self.namespaces = tuple(namespaces)
        self.collect = collect
        self.refresh_seconds = refresh_seconds
        self.idle_seconds = idle_seconds
        self.entries = {}
        self.failures = set()
        self.attempted = {}
        self.last_used = {}
        self.pending = set(namespaces)
        self.refreshing = set()
        self.wake = asyncio.Event()
        self.task = None

    @property
    def ready(self):
        return all(namespace in self.entries for namespace in self.namespaces)

    def start(self):
        self.task = asyncio.create_task(self.run())

    async def close(self):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)

    def request(self, namespaces, *, force=False):
        now = monotonic()
        for namespace in namespaces:
            self.last_used[namespace] = now
            if namespace not in self.refreshing and (
                force
                or namespace not in self.entries
                or now - self.attempted.get(namespace, float("-inf")) >= self.refresh_seconds
            ):
                self.pending.add(namespace)
        self.wake.set()

    async def refresh(self, namespaces):
        started = monotonic()
        observed_at = datetime.now(timezone.utc).isoformat()
        self.pending.difference_update(namespaces)
        self.refreshing.update(namespaces)
        self.attempted.update(dict.fromkeys(namespaces, started))
        try:
            collected = await self.collect(tuple(namespaces))
            for namespace in namespaces:
                data = collected[namespace]
                if data["errors"]:
                    self.failures.add(namespace)
                    logger.warning("Health cache refresh incomplete for %s", namespace)
                    continue
                rows = encode_rows(data["items"])
                # Publish complete snapshots atomically. A failed collection or
                # serialization keeps the previous successful namespace snapshot.
                self.entries[namespace] = {"rows": rows, "observed": started, "updatedAt": observed_at}
                self.failures.discard(namespace)
        except Exception:
            self.failures.update(namespaces)
            logger.exception("Health cache refresh failed")
        finally:
            self.refreshing.difference_update(namespaces)

    async def run(self):
        while True:
            now = monotonic()
            for namespace in self.namespaces:
                active = now - self.last_used.get(namespace, float("-inf")) < self.idle_seconds
                if (active or namespace not in self.entries) and (
                    now - self.attempted.get(namespace, float("-inf")) >= self.refresh_seconds
                ):
                    self.pending.add(namespace)
            work = {
                namespace
                for namespace in self.pending
                if now - self.attempted.get(namespace, float("-inf")) >= min(5, self.refresh_seconds)
            }
            if work:
                self.pending.difference_update(work)
                await self.refresh(work)
                continue
            self.wake.clear()
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=min(1, self.refresh_seconds))
            except TimeoutError:
                pass

    def metadata(self, namespaces, *, snapshots=None):
        now = monotonic()
        snapshots = self.entries if snapshots is None else snapshots
        entries = [snapshots[namespace] for namespace in namespaces if namespace in snapshots]
        return {
            "updatedAt": min((entry["updatedAt"] for entry in entries), default=None),
            "refreshing": any(namespace in self.refreshing or namespace in self.pending for namespace in namespaces),
            "warming": any(namespace not in snapshots for namespace in namespaces),
            "stale": any(now - entry["observed"] >= 2 * self.refresh_seconds for entry in entries)
            or any(namespace in self.failures for namespace in namespaces),
            "refreshIntervalSeconds": self.refresh_seconds,
        }
