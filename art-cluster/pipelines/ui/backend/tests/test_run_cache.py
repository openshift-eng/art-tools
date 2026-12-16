import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pipeline_ui import app as api
from pipeline_ui.cluster import UpstreamError
from pipeline_ui.health_cache import HealthCache
from pipeline_ui.run_cache import RUN_FIELDS, SharedRunCache


async def items(values=(), error=None):
    if error:
        raise error
    for value in values:
        yield value


def raw_run(name, uid, pipeline="lp-unified-fbc", namespace="tenant-a", status="Succeeded", day=1):
    return {
        "metadata": {
            "name": name,
            "uid": uid,
            "namespace": namespace,
            "creationTimestamp": f"2026-12-{day:02}T12:00:00Z",
        },
        "spec": {"pipelineRef": {"name": pipeline}},
        "status": {"conditions": [{"type": "Succeeded", "status": "True", "reason": status}]},
    }


class CollectorTests(unittest.IsolatedAsyncioTestCase):
    async def test_collection_includes_all_pipelines_prefers_live_uid_and_reloads_token(self):
        archived = raw_run("fbc", "uid-1", status="Running")
        live = raw_run("fbc", "uid-1")
        reused_name = raw_run("fbc", "uid-2", day=2)
        other = raw_run("other", "uid-3", pipeline="okd")
        gateway = MagicMock()
        gateway.__aenter__.return_value = gateway
        gateway.list_records.side_effect = lambda *_args, **_kwargs: items(
            ((None, archived), (None, reused_name), (None, other))
        )
        gateway.list_kube.side_effect = lambda *_args, **_kwargs: items((live,))
        with TemporaryDirectory() as directory:
            token = Path(directory) / "token"
            token.write_text("first")
            with (
                patch.dict(os.environ, {"HEALTH_CACHE_TOKEN_FILE": str(token)}),
                patch.object(api, "Gateway", return_value=gateway) as factory,
            ):
                result = await api.collect_runs(("tenant-a",))
                token.write_text("rotated")
                await api.collect_runs(("tenant-a",))
        self.assertEqual([call.args[0] for call in factory.call_args_list], ["first", "rotated"])
        self.assertEqual(result["tenant-a"]["errors"], [])
        runs = {run["uid"]: run for run in result["tenant-a"]["items"]}
        self.assertEqual(len(runs), 3)
        self.assertEqual((runs["uid-1"]["status"], runs["uid-1"]["source"]), ("Succeeded", "live"))
        self.assertEqual(runs["uid-3"]["pipeline"], "okd")
        self.assertEqual(gateway.list_records.call_args.kwargs["fields"], RUN_FIELDS)

    async def test_one_tenant_network_failure_does_not_discard_other_tenants(self):
        gateway = MagicMock()
        gateway.__aenter__.return_value = gateway
        gateway.list_records.side_effect = lambda namespace, **_kwargs: (
            items(error=httpx.ConnectError("Offline")) if namespace == "tenant-b" else items()
        )
        gateway.list_kube.side_effect = lambda *_args, **_kwargs: items()
        with (
            patch.dict(os.environ, {"HEALTH_CACHE_TOKEN_FILE": "/token"}),
            patch.object(api.Path, "read_text", return_value="service-token"),
            patch.object(api, "Gateway", return_value=gateway),
        ):
            result = await api.collect_runs(("tenant-a", "tenant-b"))
        self.assertEqual(result["tenant-a"], {"items": [], "errors": []})
        self.assertTrue(result["tenant-b"]["errors"])


class RunCacheApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.names = ("tenant-a", "tenant-b")
        self.view = HealthCache(self.names, None)
        self.view.pending.clear()
        self.view.entries = {
            name: {
                "items": [api.run_summary(raw_run("fbc", name, namespace=name), "archive")],
                "observed": monotonic(),
                "updatedAt": "2026-12-12T12:00:00Z",
                "generation": 3,
            }
            for name in self.names
        }
        self.store = SharedRunCache(self.names, MagicMock())
        self.store.read = AsyncMock(side_effect=lambda names: self.selected_view(names))
        self.store.track_demand = AsyncMock()
        self.gateway = MagicMock()
        self.gateway.__aenter__.return_value = self.gateway
        self.permissions = dict.fromkeys(self.names, True)

        async def review(_method, _path, **kwargs):
            namespace = kwargs["json"]["spec"]["resourceAttributes"]["namespace"]
            return {"status": {"allowed": self.permissions[namespace]}}

        self.gateway.kube_json = AsyncMock(side_effect=review)
        self.gateway.list_records.side_effect = lambda *_args, **_kwargs: items(error=UpstreamError(403, "Forbidden"))
        self.gateway.list_kube.side_effect = lambda *_args, **_kwargs: items(error=UpstreamError(403, "Forbidden"))
        self.factory = self.enterContext(patch.object(api, "Gateway", return_value=self.gateway))
        self.enterContext(patch.object(api, "NAMESPACES", self.names))
        self.enterContext(patch.object(api.app.state, "run_cache", self.store, create=True))
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api.app),
            base_url="https://ui.example",
            headers={"x-forwarded-access-token": "viewer"},
        )
        self.addAsyncCleanup(self.client.aclose)

    def selected_view(self, names):
        result = HealthCache(names, None)
        result.pending.clear()
        for attr in ("entries", "failures", "pending", "refreshing"):
            value = getattr(self.view, attr)
            setattr(
                result,
                attr,
                {key: value[key] for key in names if key in value}
                if isinstance(value, dict)
                else value.intersection(names),
            )
        return result

    async def test_both_list_endpoints_authorize_each_hit_without_scanning_history(self):
        for endpoint in ("/api/runs", "/api/pipelines/latest-runs"):
            for viewer in ("alice", "bob"):
                response = await self.client.get(endpoint, headers={"x-forwarded-access-token": viewer})
                self.assertEqual(response.status_code, 200)
                self.assertEqual(len(response.json()["items"]), 2)
                self.assertEqual(response.json()["cache"]["generations"], dict.fromkeys(self.names, 3))
                self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertEqual(self.gateway.kube_json.await_count, 40)
        self.gateway.list_records.assert_not_called()
        self.gateway.list_kube.assert_not_called()

    async def test_pipeline_search_status_dates_totals_and_pages_use_cached_summaries(self):
        runs = [
            raw_run("older", "old"),
            raw_run("fbc-1", "one", day=2),
            raw_run("fbc-2", "two", day=3),
            raw_run("other", "other", pipeline="other", day=3),
            raw_run("failed", "failed", status="Failed", day=3),
        ]
        self.view.entries["tenant-a"]["items"] = [api.run_summary(run, "archive") for run in runs]
        response = await self.client.get(
            "/api/runs",
            params={
                "namespace": "tenant-a",
                "pipeline": "lp-unified-fbc",
                "q": "FBC",
                "status": "succeeded",
                "since": "2026-12-02",
                "until": "2026-12-04",
                "page_size": 1,
                "page": 2,
            },
        )
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual((data["total"], data["page"], data["items"][0]["uid"]), (2, 2, "one"))
        self.store.read.assert_awaited_once_with(("tenant-a",))
        self.gateway.list_records.assert_not_called()

    async def test_latest_run_is_selected_per_pipeline_and_namespace(self):
        self.view.entries["tenant-a"]["items"].extend(
            [
                api.run_summary(raw_run("newest", "new", day=3), "live"),
                api.run_summary(raw_run("other", "other", pipeline="okd"), "archive"),
            ]
        )
        response = await self.client.get("/api/pipelines/latest-runs")
        self.assertEqual({run["uid"] for run in response.json()["items"]}, {"new", "other", "tenant-b"})

    async def test_revoked_namespace_does_not_leak_rows_generations_or_request_refresh(self):
        self.permissions["tenant-b"] = False
        response = await self.client.get("/api/runs?refresh=true")
        self.assertEqual([run["namespace"] for run in response.json()["items"]], ["tenant-a"])
        self.assertEqual(response.json()["cache"]["generations"], {"tenant-a": 3})
        self.store.read.assert_awaited_once_with(("tenant-a",))
        self.assertEqual(self.store.track_demand.await_args.args[1], ("tenant-a",))
        self.assertTrue(self.store.track_demand.await_args.kwargs["force"])

    async def test_partial_source_access_uses_viewer_loader_instead_of_shared_rows(self):
        self.permissions["tenant-b"] = False
        run = raw_run("live-only", "allowed", namespace="tenant-b")
        self.gateway.list_kube.side_effect = lambda *_args, **_kwargs: items((run,))
        response = await self.client.get("/api/runs?namespace=tenant-b")
        self.assertEqual([run["uid"] for run in response.json()["items"]], ["allowed"])
        self.assertNotIn("cache", response.json())
        self.store.read.assert_not_awaited()

    async def test_expired_token_or_uncertain_authorization_never_serves_cached_data(self):
        for status in (401, 503):
            self.gateway.kube_json.side_effect = UpstreamError(status, "Unavailable")
            response = await self.client.get("/api/runs")
            self.assertEqual(response.status_code, status)
        self.store.read.assert_not_awaited()

    async def test_impersonated_access_is_checked_with_request_gateway(self):
        self.client.cookies.set(api.IMPERSONATION_COOKIE, "art-acm-team-members")
        self.enterContext(
            patch.dict(
                os.environ,
                {"IMPERSONATION_GROUPS": "art-acm-team-members", "IMPERSONATION_TOKEN_FILE": "/projected/token"},
            )
        )
        self.enterContext(patch.object(api.Path, "read_text", return_value="delegate-token"))
        self.gateway.kube_json.side_effect = None
        self.gateway.kube_json.return_value = {
            "metadata": {"name": "alice"},
            "groups": ["art-members"],
            "status": {"allowed": True},
        }
        self.gateway.validate_viewer = AsyncMock(
            return_value={"metadata": {"name": "alice"}, "groups": ["art-members"]}
        )
        response = await self.client.get("/api/runs?namespace=tenant-a")
        self.assertEqual(response.status_code, 200)
        self.assertTrue(
            any(call.kwargs.get("impersonate_group") == "art-acm-team-members" for call in self.factory.call_args_list)
        )

    async def test_cold_cache_reports_warming_instead_of_scanning_history(self):
        self.view.entries.clear()
        response = await self.client.get("/api/runs?namespace=tenant-a")
        self.assertEqual(response.status_code, 202)
        self.assertTrue(response.json()["cache"]["warming"])
        self.assertEqual(response.json()["total"], 0)
        self.gateway.list_records.assert_not_called()

    async def test_failed_refresh_keeps_stale_rows_and_refresh_requests_coalesce_in_store(self):
        self.view.failures.add("tenant-a")
        response = await self.client.get("/api/runs?namespace=tenant-a&refresh=true")
        self.assertEqual(response.json()["items"][0]["uid"], "tenant-a")
        self.assertTrue(response.json()["cache"]["stale"])
        self.assertEqual(response.json()["errors"][0]["source"], "cache")
        self.assertTrue(self.store.track_demand.await_args.kwargs["force"])

    async def test_database_failure_returns_503_without_source_fanout(self):
        self.store.read.side_effect = OSError("Database unavailable")
        with self.assertLogs("pipeline_ui.app", level="ERROR"):
            response = await self.client.get("/api/runs")
        self.assertEqual(response.status_code, 503)
        self.gateway.list_records.assert_not_called()
        self.gateway.list_kube.assert_not_called()

    async def test_uncached_mode_remains_viewer_scoped(self):
        with patch.object(api.app.state, "run_cache", None):
            response = await self.client.get("/api/runs?namespace=tenant-a")
        self.assertEqual(response.status_code, 200)
        self.assertNotIn("cache", response.json())
        self.gateway.list_records.assert_called_once()
