import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pipeline_ui import app as api
from pipeline_ui import build_history as history
from pipeline_ui.cluster import UpstreamError

NS = "art-acm-tenant"
NOW = datetime.now(timezone.utc)


async def items(values):
    for value in values:
        yield value


class QueryTests(unittest.TestCase):
    def test_failure_filter_includes_recorded_timeouts(self):
        pipeline = history.search_pipeline(
            history.HistoryQuery(namespace=NS, group="acm-5.0", outcome=["Failure"]), ["acm-5.0"], now=NOW
        )
        self.assertIn("timeout", pipeline[4]["$match"]["outcome"]["$in"])

    def test_default_search_is_hermetic_konflux(self):
        filters = history.HistoryQuery(namespace=NS, group="acm-5.0")
        pipeline = history.search_pipeline(filters, ["acm-5.0"], now=NOW)
        self.assertEqual(pipeline[0]["$match"]["engine"], "konflux")
        self.assertEqual(pipeline[4]["$match"]["hermetic"], True)

    def test_hermetic_filter_only_applies_to_the_image_schema(self):
        filters = history.HistoryQuery(namespace=NS, group="acm-5.0")
        for kind in ["bundle", "fbc"]:
            pipeline = history.search_pipeline(filters, ["acm-5.0"], kind=kind, now=NOW)
            self.assertNotIn("hermetic", pipeline[4]["$match"])
            self.assertEqual(pipeline[0]["$match"]["engine"], "konflux")

    def test_scope_is_exact_and_cannot_be_broadened(self):
        query = history.scope_query(["acm-5.0", "mce-5.0"])
        self.assertEqual(query["group"], {"$in": ["acm-5.0", "mce-5.0"]})
        self.assertEqual(query["embargoed"], {"$ne": True})
        for group in ["openshift-4.22", "acm-*", '{"$ne":null}']:
            with self.subTest(group=group), self.assertRaises(UpstreamError):
                history.scope_query(["acm-5.0"], group)
        with self.assertRaises(UpstreamError):
            history.scope_query([])

    def test_filters_and_literal_wildcards_are_applied_in_firestore(self):
        filters = history.HistoryQuery(
            namespace=NS,
            group="acm-5.0",
            name="operator.*",
            outcome=["Failure"],
            engine="konflux",
            hermetic="false",
            source_repo="stolostron/*",
            commitish="abc",
            image_sha_tag="sha256:xyz",
            after=NOW - timedelta(days=1),
            before=NOW,
        )
        pipeline = history.search_pipeline(filters, ["acm-5.0", "mce-5.0"], now=NOW)
        match = pipeline[0]["$match"]
        self.assertEqual(match["group"], {"$in": ["acm-5.0"]})
        self.assertEqual(match["name"]["$regex"], r"operator\..*")
        self.assertEqual(match["commitish"]["$regex"], "^abc")
        self.assertEqual(pipeline[4]["$match"]["hermetic"], False)
        self.assertEqual(len(pipeline[4]["$match"]["$and"][0]["$or"]), 3)
        # Stale Pending events must not reappear when filtering by outcome.
        group_index = next(i for i, stage in enumerate(pipeline) if "$group" in stage)
        outcome_index = next(i for i, stage in enumerate(pipeline) if "outcome" in stage.get("$match", {}))
        self.assertLess(group_index, outcome_index)
        self.assertIn("post_build_error", pipeline[outcome_index]["$match"]["outcome"]["$in"])
        self.assertEqual(pipeline[-2], {"$limit": 1001})
        self.assertEqual(pipeline[-1]["$project"]["installed_packages"], 0)

    def test_bad_or_unbounded_dates_are_rejected(self):
        for after, before in [(NOW, NOW), (NOW, NOW - timedelta(days=1)), (NOW - timedelta(days=181), NOW)]:
            with self.subTest(after=after), self.assertRaises(UpstreamError):
                history.search_pipeline(
                    history.HistoryQuery(namespace=NS, group="acm-5.0", after=after, before=before),
                    ["acm-5.0"],
                    now=NOW,
                )
        pipeline = history.search_pipeline(
            history.HistoryQuery(namespace=NS, group="acm-5.0", after=(NOW - timedelta(days=1)).replace(tzinfo=None)),
            ["acm-5.0"],
            now=NOW,
        )
        self.assertEqual(pipeline[0]["$match"]["$or"][0]["end_time"]["$gte"].tzinfo, timezone.utc)


class OpenShiftGroupsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch.object(history, "_openshift_group_cache", None))
        self.client = MagicMock()
        self.client.get = AsyncMock()
        context = self.enterContext(patch.object(history.httpx, "AsyncClient")).return_value
        context.__aenter__.return_value = self.client

    def response(self, value, status=200):
        self.client.get.return_value = httpx.Response(
            status, json=value, request=httpx.Request("GET", history.OPENSHIFT_BRANCH_URL)
        )

    async def test_discovers_exact_public_branches_and_caches_them(self):
        self.response(
            [
                {"ref": f"refs/heads/{name}"}
                for name in [
                    "openshift-4.9",
                    "openshift-4.22",
                    "openshift-4.22-test",
                    "openshift-4.19-create-repos",
                    "openshift-base-ruby",
                    "openshift-base-rhel9",
                    "openshift-4.22.1",
                    "openshift-4.22",
                    "other-4.22",
                    "openshift-*",
                    "openshift-4.22/other",
                    "openshift-" + "x" * 119,
                ]
            ]
            + [{"ref": "refs/tags/openshift-4.23"}, {"ref": None}]
        )
        expected = ["openshift-4.22", "openshift-4.9"]
        self.assertEqual(await history.openshift_branch_groups(), expected)
        self.assertEqual(await history.openshift_branch_groups(), expected)
        self.client.get.assert_awaited_once_with(history.OPENSHIFT_BRANCH_URL)

    async def test_expired_cache_refreshes(self):
        history._openshift_group_cache = (0, ("openshift-4.21",))
        self.response([{"ref": "refs/heads/openshift-4.22"}])
        self.assertEqual(await history.openshift_branch_groups(), ["openshift-4.22"])

    async def test_refresh_failure_keeps_groups_and_backs_off_before_retrying(self):
        history._openshift_group_cache = (0, ("openshift-4.22",))
        self.response({"message": "rate limited"}, status=403)
        with patch.object(history, "monotonic", return_value=1000) as clock:
            self.assertEqual(await history.openshift_branch_groups(), ["openshift-4.22"])
            self.assertEqual(history._openshift_group_cache, (1060, ("openshift-4.22",)))
            self.assertEqual(await history.openshift_branch_groups(), ["openshift-4.22"])
            self.client.get.assert_awaited_once()
            clock.return_value = 1061
            self.response([{"ref": "refs/heads/openshift-4.23"}])
            self.assertEqual(await history.openshift_branch_groups(), ["openshift-4.23"])
            self.assertEqual(self.client.get.await_count, 2)
            self.assertEqual(history._openshift_group_cache, (1961, ("openshift-4.23",)))

    async def test_initial_failure_is_retryable_and_sanitized(self):
        for payload, status in [({"message": "private response"}, 403), ({"ref": "bad"}, 200)]:
            with self.subTest(status=status):
                self.response(payload, status)
                with self.assertRaises(UpstreamError) as caught:
                    await history.openshift_branch_groups()
                self.assertEqual(caught.exception.status, 503)
                self.assertNotIn("private", caught.exception.message)

    async def test_only_authorized_openshift_tenant_gets_public_branches(self):
        gateway = MagicMock()
        gateway.list_kube.side_effect = lambda *_: items([])
        with patch.object(history, "openshift_branch_groups", AsyncMock(return_value=["openshift-4.22"])) as branches:
            self.assertEqual(await history.tenant_groups(gateway, NS), [])
            branches.assert_not_awaited()
            self.assertEqual(await history.tenant_groups(gateway, "art-openshift-tenant"), ["openshift-4.22"])
            gateway.list_kube.assert_called_with("art-openshift-tenant", "pipelines")
            branches.assert_awaited_once()

    async def test_denied_pipeline_read_does_not_discover_branches(self):
        async def denied(*_):
            raise UpstreamError(403, "Forbidden")
            yield

        gateway = MagicMock()
        gateway.list_kube.side_effect = denied
        with patch.object(history, "openshift_branch_groups", AsyncMock()) as branches:
            with self.assertRaises(UpstreamError) as caught:
                await history.tenant_groups(gateway, "art-openshift-tenant")
            self.assertEqual(caught.exception.status, 403)
            branches.assert_not_awaited()


class HistoryTests(unittest.IsolatedAsyncioTestCase):
    async def test_groups_come_only_from_viewer_readable_build_pipelines(self):
        gateway = MagicMock()

        def pipeline(name, default, enum):
            return {
                "metadata": {"name": name},
                "spec": {"params": [{"name": "group", "default": default, "enum": enum}]},
            }

        gateway.list_kube.side_effect = lambda *_: items(
            [
                pipeline("release-from-fbc", "acm-5.0", ["acm-2.17", "mce-5.0", "*"]),
                pipeline("build-layered-products", "acm-5.0", []),
                pipeline("unrelated", "openshift-4.22", []),
            ]
        )
        self.assertEqual(set(await history.tenant_groups(gateway, NS)), {"acm-5.0", "acm-2.17", "mce-5.0"})
        gateway.list_kube.assert_called_once_with(NS, "pipelines")

    async def test_search_merges_types_sorts_and_reports_truncation(self):
        db = MagicMock()
        db.__getitem__.side_effect = lambda name: SimpleNamespace(
            aggregate=lambda pipeline: [
                {"record_id": f"{name}-{i}", "start_time": NOW - timedelta(minutes=i)} for i in range(501)
            ]
        )
        with patch.object(history, "_database", return_value=db):
            result = await history.search(history.HistoryQuery(namespace=NS, group="acm-5.0"), ["acm-5.0"])
        self.assertEqual(len(result["items"]), 1000)
        self.assertTrue(result["truncated"])
        self.assertEqual({item["type"] for item in result["items"]}, {"image", "bundle", "fbc"})
        self.assertGreaterEqual(result["items"][0]["start_time"], result["items"][-1]["start_time"])

    async def test_detail_uses_scope_and_hides_foreign_or_embargoed_records(self):
        db = MagicMock()
        db.__getitem__.return_value.find_one.return_value = None
        with patch.object(history, "_database", return_value=db), self.assertRaises(UpstreamError) as caught:
            await history.detail(["acm-5.0"], "image", "foreign-record")
        self.assertEqual(caught.exception.status, 404)
        db.__getitem__.return_value.find_one.assert_called_once_with(
            {"group": {"$in": ["acm-5.0"]}, "embargoed": {"$ne": True}, "record_id": "foreign-record"}, {"_id": 0}
        )

    async def test_logs_never_query_taskruns_without_authorizing_build(self):
        with (
            patch.object(history, "detail", side_effect=UpstreamError(404, "Not found")),
            patch.object(history, "_read", new_callable=AsyncMock) as read,
        ):
            with self.assertRaises(UpstreamError):
                await history.logs(["acm-5.0"], "image", "foreign-record")
            read.assert_not_called()

    async def test_logs_choose_latest_snapshot_per_taskrun(self):
        db = MagicMock()
        cursor = db.__getitem__.return_value.find.return_value.sort.return_value.limit.return_value
        cursor.__enter__.return_value = [
            {"task_run_uid": "one", "containers": [{"log_output": "final"}]},
            {"task_run_uid": "one", "containers": [{"log_output": "old"}]},
            {"task_run_uid": "two", "containers": []},
        ]
        with (
            patch.object(history, "detail", new_callable=AsyncMock),
            patch.object(history, "_database", return_value=db),
        ):
            result = await history.logs(["acm-5.0"], "image", "record")
        self.assertEqual(len(result["items"]), 2)
        self.assertEqual(result["items"][0]["containers"][0]["log_output"], "final")
        self.assertFalse(result["truncated"])

    async def test_driver_errors_are_sanitized(self):
        with patch.object(history, "_database", side_effect=RuntimeError("private query or token")):
            with self.assertRaises(UpstreamError) as caught:
                await history.search(history.HistoryQuery(namespace=NS, group="acm-5.0"), ["acm-5.0"])
        self.assertEqual(caught.exception.status, 503)
        self.assertNotIn("private", caught.exception.message)


class RouteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.namespaces = patch.object(api, "NAMESPACES", (NS,))
        self.namespaces.start()
        self.gateway_patch = patch.object(api, "Gateway")
        self.gateway = self.gateway_patch.start().return_value.__aenter__.return_value
        self.gateway.list_kube = MagicMock(
            side_effect=lambda *_: items(
                [
                    {
                        "metadata": {"name": "build-layered-products"},
                        "spec": {"params": [{"name": "group", "default": "acm-5.0"}]},
                    }
                ]
            )
        )
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api.app),
            base_url="https://ui.test",
            headers={"x-forwarded-access-token": "viewer"},
        )

    async def asyncTearDown(self):
        await self.client.aclose()
        self.gateway_patch.stop()
        self.namespaces.stop()

    def configure_multiple_tenants(self):
        other = "art-logging-tenant"
        denied = "art-private-tenant"
        self.namespaces.stop()
        self.namespaces = patch.object(api, "NAMESPACES", (NS, other, denied))
        self.namespaces.start()

        async def pipelines(namespace, *_):
            if namespace == denied:
                raise UpstreamError(403, "Forbidden")
            group = "logging-6.8" if namespace == other else "acm-5.0"
            yield {
                "metadata": {"name": "build-layered-products"},
                "spec": {"params": [{"name": "group", "default": group}]},
            }

        self.gateway.list_kube.side_effect = pipelines
        return other, denied

    async def test_all_tenants_unions_only_groups_the_viewer_can_read(self):
        self.configure_multiple_tenants()
        response = await self.client.get('/api/build-history/groups')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(set(response.json()['groups']), {'acm-5.0', 'logging-6.8'})
        self.assertEqual(response.headers['cache-control'], 'no-store')

    async def test_selected_tenant_does_not_include_other_tenants_groups(self):
        other, denied = self.configure_multiple_tenants()
        response = await self.client.get(f'/api/build-history/groups?namespace={other}')
        self.assertEqual(response.json()['groups'], ['logging-6.8'])
        self.gateway.list_kube.assert_called_once_with(other, 'pipelines')
        self.assertEqual((await self.client.get(f'/api/build-history/groups?namespace={denied}')).status_code, 403)

    async def test_all_tenant_search_and_detail_use_verified_group_union(self):
        self.configure_multiple_tenants()
        with patch.object(history, 'search', new_callable=AsyncMock, return_value={'items': []}) as search:
            response = await self.client.get('/api/build-history?group=logging-6.8')
            self.assertEqual(response.status_code, 200)
            filters, groups = search.call_args.args
            self.assertEqual(filters.namespace, '')
            self.assertEqual(set(groups), {'acm-5.0', 'logging-6.8'})
        with patch.object(history, 'detail', new_callable=AsyncMock, return_value={'record_id': 'id'}) as detail:
            self.assertEqual((await self.client.get('/api/build-history/image/id')).status_code, 200)
            self.assertEqual(set(detail.call_args.args[0]), {'acm-5.0', 'logging-6.8'})
        with patch.object(history, '_read', new_callable=AsyncMock) as read:
            self.assertEqual((await self.client.get('/api/build-history?group=private-1.0')).status_code, 404)
            read.assert_not_called()

    async def test_all_tenant_discovery_does_not_hide_authentication_or_upstream_failures(self):
        for status in [401, 503]:
            self.gateway.list_kube.side_effect = UpstreamError(status, 'Unavailable')
            response = await self.client.get('/api/build-history/groups')
            self.assertEqual(response.status_code, status)

    async def test_search_requires_a_group_and_viewer_authentication(self):
        self.assertEqual((await self.client.get('/api/build-history')).status_code, 422)
        self.assertEqual((await self.client.get('/api/build-history?namespace=foreign&group=acm-5.0')).status_code, 404)
        self.client.headers.clear()
        self.assertEqual((await self.client.get(f'/api/build-history?namespace={NS}&group=acm-5.0')).status_code, 401)

    async def test_search_passes_verified_groups_and_serializes_dates(self):
        with patch.object(
            history, "search", new_callable=AsyncMock, return_value={"items": [{"start_time": NOW}], "truncated": False}
        ) as search:
            response = await self.client.get(
                f'/api/build-history?namespace={NS}&group=acm-5.0&outcome=Success&outcome=Failure&build_type=bundle'
            )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers['cache-control'], 'no-store')
        self.assertIsInstance(response.json()['items'][0]['start_time'], str)
        filters, groups = search.call_args.args
        self.assertEqual(groups, ['acm-5.0'])
        self.assertEqual(filters.outcome, ['Success', 'Failure'])
        self.assertEqual(filters.build_type, ['bundle'])

    async def test_permission_denial_never_reaches_service_credential(self):
        async def denied(*_):
            raise UpstreamError(403, 'Forbidden')
            yield

        self.gateway.list_kube.side_effect = denied
        with patch.object(history, "search", new_callable=AsyncMock) as search:
            for path in [
                '/api/build-history/groups',
                '/api/build-history',
                '/api/build-history/image/id',
                '/api/build-history/image/id/logs',
            ]:
                self.assertEqual((await self.client.get(f'{path}?namespace={NS}&group=acm-5.0')).status_code, 403)
            search.assert_not_called()

    async def test_foreign_group_is_rejected_before_database_read(self):
        with patch.object(history, '_read', new_callable=AsyncMock) as read:
            response = await self.client.get(f'/api/build-history?namespace={NS}&group=openshift-4.22')
            self.assertEqual(response.status_code, 404)
            read.assert_not_called()

    async def test_an_explicit_enabled_group_is_required(self):
        self.assertEqual((await self.client.get(f'/api/build-history?namespace={NS}')).status_code, 422)
        self.assertEqual((await self.client.get(f'/api/build-history?namespace={NS}&group=')).status_code, 422)

    async def test_invalid_types_and_boolean_values_are_rejected(self):
        for query in ['build_type=other', 'outcome=other', 'hermetic=invalid']:
            self.assertEqual(
                (await self.client.get(f'/api/build-history?namespace={NS}&group=acm-5.0&{query}')).status_code, 422
            )
