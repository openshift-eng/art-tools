from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pipeline_ui import app as api
from pipeline_ui.cluster import UpstreamError
from pipeline_ui.cluster_observability import compute_workers, scale_down_events, scaling, values_by_node


class NodeEvidenceTests(TestCase):
    def test_compute_workers_excludes_infrastructure_and_control_plane(self):
        def node(name, *roles):
            return {"metadata": {"name": name, "labels": {"node-role.kubernetes.io/" + role: "" for role in roles}}}

        selected = compute_workers(
            [
                node("compute", "worker"),
                node("infra", "worker", "infra"),
                node("control", "worker", "control-plane"),
                node("master", "master"),
            ]
        )
        self.assertEqual([item["metadata"]["name"] for item in selected], ["compute"])

    def test_missing_or_invalid_node_measurements_are_not_zero(self):
        rows = [
            {"metric": {"instance": "idle"}, "value": [0, "0"]},
            {"metric": {"instance": "bad"}, "value": [0, "NaN"]},
        ]
        result = values_by_node(rows)
        self.assertEqual(result, {"idle": 0})
        self.assertIsNone(result.get("missing"))


class SchedulingEvidenceTests(IsolatedAsyncioTestCase):
    async def test_scale_down_events_show_latest_occurrence_without_claiming_candidates(self):
        def event(uid, message, **extra):
            return {
                "metadata": {"uid": uid},
                "source": {"component": "cluster-autoscaler"},
                "involvedObject": {"kind": "Node", "name": "worker-1"},
                "reason": "ScaleDown",
                "message": message,
                "lastTimestamp": "2026-12-16T00:01:00Z",
                **extra,
            }

        gateway = type(
            "GatewayStub",
            (),
            {
                "kube_json": AsyncMock(
                    return_value={
                        "items": [
                            event("started", "marked the node as toBeDeleted/unschedulable"),
                            event(
                                "removed",
                                "nodes removed by cluster autoscaler",
                                series={"lastObservedTime": "2026-12-16T00:02:00Z", "count": 2},
                            ),
                            event("other", "removed", source={"component": "unrelated-controller"}),
                        ]
                    }
                )
            },
        )()
        result = await scale_down_events(gateway, 1797379800, [])
        self.assertTrue(result["available"])
        self.assertEqual([row["outcome"] for row in result["items"]], ["Removed", "Removal started"])
        self.assertEqual(result["items"][0]["node"], "worker-1")
        self.assertEqual(result["items"][0]["count"], 2)
        self.assertTrue(gateway.kube_json.call_args.args[1].startswith("/api/v1/namespaces/default/events"))

    async def test_event_failure_does_not_masquerade_as_no_removals(self):
        gateway = type("GatewayStub", (), {"kube_json": AsyncMock(side_effect=UpstreamError(403, "Denied"))})()
        errors = []
        result = await scale_down_events(gateway, 1797379800, errors)
        self.assertFalse(result["available"])
        self.assertTrue(errors)

    async def test_disabled_dashboard_denies_scaling_before_loading_snapshot(self):
        gateway = MagicMock()
        gateway.__aenter__.return_value.kube_json = AsyncMock(return_value={"groups": ["art-members"]})
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api.app),
            base_url="https://ui.example",
            headers={"x-forwarded-access-token": "viewer"},
        ) as client:
            with (
                patch.object(api, "Gateway", return_value=gateway),
                patch.object(api.resource_usage, "deployment_enabled", return_value=False),
                patch("pipeline_ui.cluster_observability.snapshot") as snapshot,
            ):
                response = await client.get("/api/observability/scaling")
                self.assertEqual(response.status_code, 503)
                self.assertEqual(response.headers["cache-control"], "no-store")
                snapshot.assert_not_awaited()

    async def test_pending_totals_distinguish_incomplete_tenants_from_a_confirmed_zero(self):
        pod = {"metadata": {"name": "task", "creationTimestamp": "2026-12-16T00:00:00Z"}, "spec": {}, "status": {}}

        async def respond(method, path, **kwargs):
            if path == "/apis":
                return {"groups": []}
            if "configmaps" in path:
                return {"data": {"status": "autoscalerStatus: Running"}}
            if "/denied/" in path or kwargs.get("params", {}).get("continue"):
                raise UpstreamError(403, "Denied")
            if "/paginated/" in path:
                return {"items": [pod], "metadata": {"continue": "next"}}
            return {"items": [pod] if "/busy/" in path else []}

        gateway = AsyncMock()
        gateway.kube_json.side_effect = respond
        for tenants, total, partial in (
            (["empty", "idle"], 0, False),
            (["busy", "empty"], 1, False),
            (["denied"], None, False),
            (["empty", "denied"], 0, True),
            (["busy", "denied"], 1, True),
            (["paginated"], 1, True),
        ):
            with self.subTest(tenants=tenants):
                result = await scaling(gateway, tenants, 1797400000)
                self.assertEqual(result["pendingTotal"], total)
                self.assertEqual(result["pendingPartial"], partial)
                self.assertEqual([row["name"] for row in result["pending"]], ["task"] if total else [])
                self.assertEqual(bool(result["errors"]), partial or total is None)

    async def test_pending_init_image_failure_takes_priority(self):
        pod = {
            "metadata": {"name": "task-pod", "namespace": "tenant-a", "creationTimestamp": "2026-12-16T00:00:00Z"},
            "spec": {},
            "status": {
                "conditions": [{"type": "PodScheduled", "status": "True"}],
                "initContainerStatuses": [
                    {
                        "state": {
                            "waiting": {
                                "reason": "ImagePullBackOff",
                                "message": "Init image is unavailable",
                            }
                        }
                    }
                ],
                "containerStatuses": [{"state": {"waiting": {"reason": "PodInitializing"}}}],
            },
        }

        async def respond(method, path, **kwargs):
            if path == "/apis":
                return {"groups": []}
            if "configmaps" in path:
                return {"data": {"status": "autoscalerStatus: Running"}}
            return {"items": [pod]}

        gateway = type("GatewayStub", (), {"kube_json": AsyncMock(side_effect=respond)})()
        result = await scaling(gateway, ["tenant-a"], 1797400000)
        self.assertEqual(result["pending"][0]["reason"], "ImagePullBackOff")
        self.assertEqual(result["pending"][0]["message"], "Init image is unavailable")
