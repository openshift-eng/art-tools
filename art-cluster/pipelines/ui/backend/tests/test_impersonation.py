import os
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pipeline_ui import app as api
from pipeline_ui import cluster

GROUP = "art-acm-team-members"
NAMESPACE = "art-acm-tenant"


class ImpersonationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "IMPERSONATION_GROUPS": GROUP + ",art-quay-team-members,art-members,system:masters",
                    "IMPERSONATION_TOKEN_FILE": "/projected/token",
                },
            )
        )
        self.original = MagicMock()
        self.original.__aenter__.return_value = self.original
        self.original.kube_json = AsyncMock(return_value={"metadata": {"name": "alice"}, "groups": ["art-members"]})
        self.effective = MagicMock()
        self.effective.__aenter__.return_value = self.effective
        self.effective.kube_json = AsyncMock(return_value={})
        self.gateway = self.enterContext(
            patch.object(api, "Gateway", side_effect=lambda token, **kw: self.effective if kw else self.original)
        )
        self.enterContext(patch.object(api.Path, "read_text", return_value="delegate-token\n"))
        self.enterContext(patch.object(api, "NAMESPACES", (NAMESPACE,)))
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api.app),
            base_url="https://ui.example",
            headers={"x-forwarded-access-token": "viewer-token", "x-csrf-token": "csrf"},
        )
        self.client.cookies.set(api.CSRF_COOKIE, "csrf")

    async def asyncTearDown(self):
        await self.client.aclose()

    async def test_art_session_exposes_only_configured_tenant_groups(self):
        response = await self.client.get("/api/session")
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()["canImpersonate"])
        self.assertTrue(response.json()["isArtMember"])
        self.assertEqual(response.json()["impersonationGroups"], [GROUP, "art-quay-team-members"])
        self.assertIsNone(response.json()["impersonatingGroup"])

    async def test_lp_session_never_exposes_the_option_or_groups(self):
        self.original.kube_json.return_value["groups"] = [GROUP]
        self.client.headers["x-forwarded-groups"] = "art-members"
        self.client.cookies.set(api.IMPERSONATION_COOKIE, GROUP)
        response = await self.client.get("/api/session")
        self.assertFalse(response.json()["canImpersonate"])
        self.assertFalse(response.json()["isArtMember"])
        self.assertEqual(response.json()["impersonationGroups"], [])
        self.assertIsNone(response.json()["impersonatingGroup"])
        self.assertIn('Max-Age=0', response.headers.get_list("set-cookie")[-1])

    async def test_feature_is_hidden_when_not_configured(self):
        with patch.dict(os.environ, {"IMPERSONATION_GROUPS": ""}):
            response = await self.client.get("/api/session")
        self.assertFalse(response.json()["canImpersonate"])
        self.assertTrue(response.json()["isArtMember"])

    async def test_impersonating_an_lp_group_uses_lp_search_fields(self):
        self.client.cookies.set(api.IMPERSONATION_COOKIE, GROUP)
        response = await self.client.get("/api/session")
        self.assertTrue(response.json()["canImpersonate"])
        self.assertFalse(response.json()["isArtMember"])
        self.assertEqual(response.json()["impersonatingGroup"], GROUP)

    async def test_start_sets_secure_httponly_session_cookie(self):
        response = await self.client.post("/api/impersonation", json={"group": GROUP})
        self.assertEqual(response.status_code, 200)
        cookie = response.headers["set-cookie"]
        for value in (api.IMPERSONATION_COOKIE, GROUP, "HttpOnly", "Secure", "SameSite=strict", "Path=/"):
            self.assertIn(value, cookie)
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.gateway.assert_called_once_with("viewer-token")

    async def test_lp_cannot_start_even_with_forged_headers(self):
        self.original.kube_json.return_value["groups"] = [GROUP]
        self.client.headers["x-forwarded-user"] = "alice"
        self.client.headers["x-forwarded-groups"] = "art-members"
        response = await self.client.post("/api/impersonation", json={"group": GROUP})
        self.assertEqual(response.status_code, 403)
        self.assertNotIn("set-cookie", response.headers)

    async def test_rejects_privileged_unconfigured_and_invalid_groups(self):
        for group in (
            "art-members",
            "system:masters",
            "cluster-admins",
            "art-other-team-members",
            GROUP + "\r\nX-Test: 1",
        ):
            with self.subTest(group=group):
                response = await self.client.post("/api/impersonation", json={"group": group})
                self.assertEqual(response.status_code, 403)

    async def test_start_and_stop_require_csrf(self):
        del self.client.headers["x-csrf-token"]
        for method in ("POST", "DELETE"):
            response = await self.client.request(method, "/api/impersonation", json={"group": GROUP})
            self.assertEqual(response.status_code, 403)
        self.gateway.assert_not_called()

    async def test_missing_and_expired_login_cannot_impersonate(self):
        self.original.kube_json.side_effect = cluster.UpstreamError(401, "Expired")
        response = await self.client.post("/api/impersonation", json={"group": GROUP})
        self.assertEqual(response.status_code, 401)
        del self.client.headers["x-forwarded-access-token"]
        response = await self.client.post("/api/impersonation", json={"group": GROUP})
        self.assertEqual(response.status_code, 401)

    async def test_every_impersonated_request_revalidates_original_membership(self):
        self.client.cookies.set(api.IMPERSONATION_COOKIE, GROUP)
        response = await self.client.get("/api/namespaces")
        self.assertEqual(response.status_code, 200)
        self.gateway.assert_any_call("delegate-token", impersonate_group=GROUP, results_token="viewer-token")
        self.original.kube_json.return_value["groups"] = [GROUP]
        for path in (
            "/api/namespaces",
            "/api/pipelines",
            "/api/runs",
            "/api/pipeline-health",
            f"/api/runs/{NAMESPACE}/test/logs/stream",
        ):
            response = await self.client.get(path)
            self.assertEqual(response.status_code, 403, path)

    async def test_shared_and_detail_routes_reject_malformed_original_identity_without_delegating(self):
        self.client.cookies.set(api.IMPERSONATION_COOKIE, GROUP)
        paths = (f"/api/konflux-activity?namespace={NAMESPACE}", f"/api/konflux-load?access_namespace={NAMESPACE}")
        for identity in (None, [], {"groups": None}, {"groups": "not-art-members"}, {"groups": ["art-members", None]}):
            self.original.kube_json.return_value = identity
            for path in paths:
                with self.subTest(identity=identity, path=path):
                    self.gateway.reset_mock()
                    response = await self.client.get(path)
                    self.assertEqual(response.status_code, 502)
                    self.assertEqual(response.headers["cache-control"], "no-store")
                    self.assertEqual(response.json()["detail"], "Original user membership could not be verified")
                    self.gateway.assert_called_once_with("viewer-token")
        for error, expected in (
            (ValueError("sensitive upstream content"), 502),
            (cluster.UpstreamError(401, "Expired"), 401),
        ):
            self.original.kube_json.side_effect = error
            for path in paths:
                with self.subTest(error=type(error).__name__, path=path):
                    self.gateway.reset_mock()
                    response = await self.client.get(path)
                    self.assertEqual(response.status_code, expected)
                    self.assertNotIn("sensitive upstream content", response.text)
                    self.assertEqual(response.headers["cache-control"], "no-store")
                    self.gateway.assert_called_once_with("viewer-token")

    async def test_invalid_cookie_cannot_select_an_unconfigured_group(self):
        self.client.cookies.set(api.IMPERSONATION_COOKIE, "system:masters")
        response = await self.client.get("/api/namespaces")
        self.assertEqual(response.status_code, 403)
        self.gateway.assert_called_once_with("viewer-token")

    async def test_unavailable_delegate_credential_fails_closed(self):
        self.client.cookies.set(api.IMPERSONATION_COOKIE, GROUP)
        with patch.object(api.Path, "read_text", side_effect=OSError()):
            response = await self.client.get("/api/namespaces")
        self.assertEqual(response.status_code, 503)
        self.gateway.assert_called_once_with("viewer-token")

    async def test_delegate_failure_after_run_lookup_sends_stream_failure(self):
        self.client.cookies.set(api.IMPERSONATION_COOKIE, GROUP)
        self.effective.run = AsyncMock(return_value={"metadata": {"name": "test", "uid": "run-uid"}, "status": {}})
        with patch.object(api.Path, "read_text", side_effect=["delegate-token", OSError()]):
            response = await self.client.get(f"/api/runs/{NAMESPACE}/test/logs/stream")
        self.assertEqual(response.status_code, 200)
        self.assertIn('event: failure\ndata: {"status": 503', response.text)
        self.assertNotIn("event: done", response.text)

    async def test_stop_is_possible_after_art_membership_is_removed(self):
        self.client.cookies.set(api.IMPERSONATION_COOKIE, GROUP)
        self.original.kube_json.return_value["groups"] = [GROUP]
        response = await self.client.delete("/api/impersonation")
        self.assertEqual(response.status_code, 200)
        self.assertIsNone(response.json()["impersonatingGroup"])
        self.assertIn("Max-Age=0", response.headers["set-cookie"])
        self.gateway.assert_called_once_with("viewer-token")


class ImpersonatedGatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.enterContext(patch.object(cluster, "KUBE_CA", True))
        self.enterContext(patch.object(cluster, "RESULTS_CA", True))
        self.gateway = cluster.Gateway("delegate-token", impersonate_group=GROUP, results_token="viewer-token")
        self.kube_headers = self.gateway.kube.headers
        self.results_headers = self.gateway.results.headers
        await self.gateway.kube.aclose()
        await self.gateway.results.aclose()
        self.reviews = []
        self.result_requests = []
        self.allowed = True
        self.gateway.kube = httpx.AsyncClient(
            base_url=cluster.KUBE_API, headers=self.kube_headers, transport=httpx.MockTransport(self.kube)
        )
        self.gateway.results = httpx.AsyncClient(
            base_url=cluster.RESULTS_API, headers=self.results_headers, transport=httpx.MockTransport(self.results)
        )

    async def asyncTearDown(self):
        await self.gateway.__aexit__()

    def kube(self, request):
        import json

        self.reviews.append(json.loads(request.content)["spec"]["resourceAttributes"])
        return httpx.Response(200, json={"status": {"allowed": self.allowed}})

    def results(self, request):
        self.result_requests.append(request)
        return httpx.Response(200, json={"records": []})

    async def test_group_headers_never_include_original_art_privileges(self):
        self.assertEqual(self.kube_headers["Authorization"], "Bearer delegate-token")
        self.assertEqual(self.kube_headers["Impersonate-User"], "art-pipelines-ui-tenant-impersonation")
        self.assertEqual(
            self.kube_headers.get_list("Impersonate-Group"),
            [GROUP, "system:authenticated", "system:authenticated:oauth"],
        )
        self.assertNotIn("art-members", self.kube_headers.get_list("Impersonate-Group"))
        self.assertEqual(self.results_headers["Authorization"], "Bearer viewer-token")
        self.assertNotIn("Impersonate-User", self.results_headers)

    async def test_results_checks_effective_group_before_using_viewer_token(self):
        await self.gateway.results_json(f"{cluster.RESULTS_PREFIX}/{NAMESPACE}/results/-/records")
        self.assertEqual(len(self.reviews), 5)
        self.assertTrue(all(review["namespace"] == NAMESPACE for review in self.reviews))
        self.assertEqual(len(self.result_requests), 1)
        self.assertEqual(self.result_requests[0].headers["Authorization"], "Bearer viewer-token")
        self.assertNotIn("Impersonate-User", self.result_requests[0].headers)

    async def test_denied_group_never_queries_results(self):
        self.allowed = False
        with self.assertRaises(cluster.UpstreamError) as error:
            await self.gateway.results_json(f"{cluster.RESULTS_PREFIX}/{NAMESPACE}/results/-/records")
        self.assertEqual(error.exception.status, 403)
        self.assertEqual(self.result_requests, [])

    async def test_archived_logs_require_separate_group_log_permission(self):
        await self.gateway.authorize_results(f"{cluster.RESULTS_PREFIX}/{NAMESPACE}/results/-/records")
        await self.gateway.authorize_results(f"{cluster.RESULTS_PREFIX}/{NAMESPACE}/results/test/logs/test")
        self.assertTrue(any(review["resource"] == "logs" for review in self.reviews))
        self.allowed = False
        with self.assertRaises(cluster.UpstreamError):
            await self.gateway.authorize_results(f"{cluster.RESULTS_PREFIX}/art-other-tenant/results/test/logs/test")

    async def test_authorization_errors_fail_closed(self):
        self.gateway.kube_json = AsyncMock(return_value={"status": {"allowed": True, "evaluationError": "Unavailable"}})
        with self.assertRaises(cluster.UpstreamError) as error:
            await self.gateway.authorize_results(f"{cluster.RESULTS_PREFIX}/{NAMESPACE}/results/-/records")
        self.assertEqual(error.exception.status, 503)
        self.assertEqual(self.result_requests, [])

    async def test_console_export_checks_the_pod_log_subresource(self):
        await self.gateway.require_access(NAMESPACE, "", "pods/log", "get")
        self.assertEqual(
            self.reviews,
            [
                {
                    "namespace": NAMESPACE,
                    "group": "",
                    "resource": "pods",
                    "subresource": "log",
                    "verb": "get",
                }
            ],
        )
