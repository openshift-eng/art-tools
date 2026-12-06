import asyncio
import base64
import json
import os
import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pipeline_ui import app as api
from pipeline_ui.cluster import UpstreamError
from pipeline_ui.health import build_health
from pipeline_ui.health_cache import HealthCache
from pipeline_ui.health_shared import SharedHealthCache
from tests.test_health import complete_chain, items


def health_item(namespace):
    runs = complete_chain(namespace + "-")
    for run in runs:
        run["namespace"] = namespace
    return build_health(runs, history_limit=2)[0]


class CacheTests(unittest.IsolatedAsyncioTestCase):
    async def test_collector_reloads_rotated_tokens_and_lifespan_cleans_up(self):
        with TemporaryDirectory() as directory:
            token_file = Path(directory) / "token"
            token_file.write_text("first-service-token")
            gateway = MagicMock()
            gateway.__aenter__.return_value = gateway
            with (
                patch.dict(os.environ, {"HEALTH_CACHE_TOKEN_FILE": str(token_file)}),
                patch.object(api, "NAMESPACES", ("tenant",)),
                patch.object(api, "Gateway", return_value=gateway) as factory,
                patch.object(api, "load_namespace_health", new=AsyncMock(return_value=[])),
            ):
                async with api.lifespan(api.app):
                    cache = api.app.state.health_cache
                    await cache.close()
                    await cache.refresh(("tenant",))
                    token_file.write_text("rotated-service-token")
                    await cache.refresh(("tenant",))
                    self.assertEqual(
                        [call.args[0] for call in factory.call_args_list],
                        ["first-service-token", "rotated-service-token"],
                    )
                self.assertIsNone(api.app.state.health_cache)

    async def test_failed_or_partial_refresh_keeps_the_previous_complete_snapshot(self):
        collect = AsyncMock(return_value={"tenant": {"items": [health_item("tenant")], "errors": []}})
        cache = HealthCache(("tenant",), collect)
        await cache.refresh(("tenant",))
        old = deepcopy(cache.entries)
        collect.return_value = {"tenant": {"items": [], "errors": [{"status": 503}]}}
        with self.assertLogs("pipeline_ui.health_cache", level="WARNING"):
            await cache.refresh(("tenant",))
        self.assertEqual(cache.entries, old)
        self.assertTrue(cache.metadata(("tenant",))["stale"])
        self.assertTrue(cache.ready)
        collect.side_effect = RuntimeError("Results is unavailable")
        with self.assertLogs("pipeline_ui.health_cache", level="ERROR"):
            await cache.refresh(("tenant",))
        self.assertEqual(cache.entries, old)
        collect.side_effect = None
        collect.return_value = {"tenant": {"items": [], "errors": []}}
        await cache.refresh(("tenant",))
        self.assertFalse(cache.metadata(("tenant",))["stale"])
        self.assertEqual(cache.entries["tenant"]["rows"], [])

    async def test_idle_snapshot_is_explicitly_stale_and_queued_for_refresh(self):
        now = [0]
        with patch("pipeline_ui.health_cache.monotonic", side_effect=lambda: now[0]):
            collect = AsyncMock(return_value={"tenant": {"items": [], "errors": []}})
            cache = HealthCache(("tenant",), collect)
            await cache.refresh(("tenant",))
            self.assertFalse(cache.metadata(("tenant",))["stale"])
            now[0] = 600
            cache.request(("tenant",))
            metadata = cache.metadata(("tenant",))
            self.assertTrue(metadata["stale"])
            self.assertTrue(metadata["refreshing"])
            self.assertIsNotNone(metadata["updatedAt"])
            self.assertEqual(collect.await_count, 1)

    async def test_worker_coalesces_refreshes_pauses_when_idle_and_stops_cleanly(self):
        now = [0]
        started = asyncio.Queue()
        release = asyncio.Event()

        async def collect(namespaces):
            await started.put(namespaces)
            await release.wait()
            return {namespace: {"items": [], "errors": []} for namespace in namespaces}

        with patch("pipeline_ui.health_cache.monotonic", side_effect=lambda: now[0]):
            cache = HealthCache(("tenant",), collect, idle_seconds=5)
            cache.start()
            try:
                await asyncio.wait_for(started.get(), timeout=1)
                for _ in range(20):
                    cache.request(("tenant",), force=True)
                self.assertEqual(cache.pending, set())
                release.set()
                await asyncio.sleep(0)
                self.assertTrue(cache.ready)
                now[0] = 40
                cache.wake.set()
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                self.assertTrue(started.empty())
                cache.request(("tenant",))
                await asyncio.wait_for(started.get(), timeout=1)
                self.assertTrue(cache.ready)
            finally:
                await cache.close()
            self.assertTrue(cache.task.done())


class CacheApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.names = ("tenant-a", "tenant-b")
        self.collect = AsyncMock(
            return_value={name: {"items": [health_item(name)], "errors": []} for name in self.names}
        )
        self.cache = HealthCache(self.names, self.collect)
        await self.cache.refresh(self.names)
        self.permissions = dict.fromkeys(self.names, True)
        self.gateway = MagicMock()
        self.gateway.__aenter__.return_value = self.gateway

        async def review(_method, _path, **kwargs):
            namespace = kwargs["json"]["spec"]["resourceAttributes"]["namespace"]
            return {"status": {"allowed": self.permissions[namespace]}}

        def records(namespace, **_kwargs):
            return items(error=UpstreamError(403, "Forbidden"))

        self.gateway.kube_json = AsyncMock(side_effect=review)
        self.gateway.list_records.side_effect = records
        self.gateway.list_kube.side_effect = lambda *_args, **_kwargs: items(error=UpstreamError(403, "Forbidden"))
        self.gateway_factory = self.enterContext(patch.object(api, "Gateway", return_value=self.gateway))
        self.enterContext(patch.object(api, "NAMESPACES", self.names))
        self.enterContext(patch.object(api.app.state, "health_cache", self.cache, create=True))
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api.app),
            base_url="https://ui.example",
            headers={"x-forwarded-access-token": "viewer-token"},
        )

    async def asyncTearDown(self):
        await self.client.aclose()

    async def test_cache_hits_authorize_every_request_without_reading_run_history(self):
        first = await self.client.get("/api/pipeline-health")
        second = await self.client.get("/api/pipeline-health", headers={"x-forwarded-access-token": "another-viewer"})
        self.assertEqual(first.status_code, 200)
        self.assertEqual(len(first.json()["items"]), 2)
        self.assertEqual(first.json()["items"], second.json()["items"])
        self.assertEqual(first.headers["cache-control"], "no-store")
        self.assertFalse(first.json()["cache"]["stale"])
        self.assertEqual(self.collect.await_count, 1)
        self.assertEqual(self.gateway.kube_json.await_count, 20)
        self.assertEqual(
            [call.args[0] for call in self.gateway_factory.call_args_list], ["viewer-token", "another-viewer"]
        )
        self.gateway.list_records.assert_not_called()
        self.gateway.list_kube.assert_not_called()

    async def test_shared_refresh_inside_window_returns_fresh_snapshot_without_queuing(self):
        for entry in self.cache.entries.values():
            entry["generation"] = 1
        store = SharedHealthCache(self.names, MagicMock())
        store.read = AsyncMock(return_value=self.cache)
        store.request = AsyncMock(
            return_value=[{"namespace": name, "requested": False, "refreshing": False} for name in self.names]
        )
        with patch.object(api.app.state, "health_cache", store):
            response = await self.client.get("/api/pipeline-health?refresh=true")
        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.json()["cache"]["refreshing"])
        self.assertEqual(response.json()["cache"]["generations"], dict.fromkeys(self.names, 1))
        self.gateway.list_records.assert_not_called()
        self.gateway.list_kube.assert_not_called()

    async def test_shared_database_outage_does_not_trigger_per_replica_collection(self):
        store = SharedHealthCache(self.names, MagicMock())
        store.read = AsyncMock(side_effect=OSError("Database unavailable"))
        with patch.object(api.app.state, "health_cache", store):
            with self.assertLogs("pipeline_ui.app", level="ERROR"):
                response = await self.client.get("/api/pipeline-health")
        self.assertEqual(response.status_code, 503)
        self.gateway.list_records.assert_not_called()
        self.gateway.list_kube.assert_not_called()

    async def test_denied_and_revoked_tenants_never_receive_shared_cached_data(self):
        self.permissions["tenant-b"] = False
        first = (await self.client.get("/api/pipeline-health")).json()
        self.assertEqual([item["namespace"] for item in first["items"]], ["tenant-a"])
        self.assertEqual(first["errors"], [])
        self.permissions["tenant-a"] = False
        second = (await self.client.get("/api/pipeline-health")).json()
        self.assertEqual(second["items"], [])
        self.assertEqual(len(self.cache.entries), 2)

    async def test_response_timestamp_matches_its_rows_when_a_refresh_publishes_mid_request(self):
        self.cache.entries["tenant-a"]["updatedAt"] = "2000-01-01T00:00:00+00:00"
        replacement = {**self.cache.entries["tenant-a"], "updatedAt": "2030-01-01T00:00:00+00:00"}

        class PublishingEntries(dict):
            def get(entries, namespace, default=None):
                snapshot = super().get(namespace, default)
                if namespace == "tenant-a":
                    entries[namespace] = replacement
                return snapshot

        self.cache.entries = PublishingEntries(self.cache.entries)
        response = await self.client.get("/api/pipeline-health")
        self.assertEqual(response.json()["cache"]["updatedAt"], "2000-01-01T00:00:00+00:00")
        self.assertEqual(self.cache.entries["tenant-a"]["updatedAt"], "2030-01-01T00:00:00+00:00")

    async def test_expired_token_and_authorization_errors_cannot_read_cached_health(self):
        self.gateway.kube_json.side_effect = UpstreamError(401, "Unauthorized")
        response = await self.client.get("/api/pipeline-health")
        self.assertEqual(response.status_code, 401)
        self.assertNotIn("items", response.json())
        self.gateway.kube_json.side_effect = None
        self.gateway.kube_json.return_value = {"status": {"allowed": True, "evaluationError": "RBAC unavailable"}}
        response = await self.client.get("/api/pipeline-health")
        self.assertEqual(response.status_code, 503)
        self.assertNotIn("items", response.json())

    async def test_partial_source_access_falls_back_to_viewer_data(self):
        self.gateway.kube_json.side_effect = UpstreamError(403, "Reviews are forbidden")
        raw = {
            "metadata": {"namespace": "tenant-a", "name": "live-only-scan", "uid": "live-uid"},
            "spec": {
                "pipelineRef": {"name": "layered-products-scan"},
                "params": [{"name": "group", "value": "acm-2.15"}],
            },
            "status": {"conditions": [{"type": "Succeeded", "status": "True"}]},
        }
        self.gateway.list_kube.side_effect = lambda *_args, **_kwargs: items((raw,))
        response = await self.client.get("/api/pipeline-health?namespace=tenant-a")
        data = response.json()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(data["items"][0]["latestScan"]["uid"], "live-uid")
        self.assertEqual(data["items"][0]["health"], "Unknown")
        self.assertEqual(data["items"][0]["history"], [])
        self.assertTrue(data["items"][0]["incompleteHistory"])
        self.assertNotIn("cache", data)

    async def test_missing_login_still_fails_with_a_warm_cache(self):
        del self.client.headers["x-forwarded-access-token"]
        self.assertEqual((await self.client.get("/api/pipeline-health")).status_code, 401)

    async def test_refresh_returns_the_snapshot_and_queues_background_work(self):
        response = await self.client.get("/api/pipeline-health?refresh=true&namespace=tenant-a")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(response.json()["items"]), 1)
        self.assertTrue(response.json()["cache"]["refreshing"])
        self.assertEqual(self.cache.pending, {"tenant-a"})
        self.assertEqual(self.collect.await_count, 1)

    async def test_readiness_waits_for_warmup_while_liveness_remains_healthy(self):
        self.cache.entries.clear()
        self.assertEqual((await self.client.get("/api/ready")).status_code, 503)
        self.assertEqual((await self.client.get("/api/health")).status_code, 200)
        response = await self.client.get("/api/pipeline-health")
        self.assertEqual(response.status_code, 202)
        self.assertTrue(response.json()["cache"]["warming"])
        self.assertEqual(response.json()["items"], [])
        await self.cache.refresh(self.names)
        self.assertEqual((await self.client.get("/api/ready")).status_code, 200)

    async def test_show_more_uses_viewer_authorization_and_the_original_history_loader(self):
        cursor = base64.urlsafe_b64encode(json.dumps(["2026-10-08T10:00:00Z", "uid"]).encode()).decode()
        response = await self.client.get(
            "/api/pipeline-health",
            params={
                "namespace": "tenant-a",
                "group": "acm-2.15",
                "before": cursor,
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertNotIn("cache", response.json())
        self.gateway.kube_json.assert_not_called()
        self.gateway.list_records.assert_called()

    async def test_background_failure_serves_an_explicitly_stale_snapshot(self):
        self.cache.failures.add("tenant-a")
        response = await self.client.get("/api/pipeline-health?namespace=tenant-a")
        data = response.json()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(data["items"]), 1)
        self.assertTrue(data["cache"]["stale"])
        self.assertEqual(data["errors"][0]["source"], "cache")
