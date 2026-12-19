import json
import logging
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, patch

import jinja2
from doozerlib.backend.konflux_client import (
    API_VERSION,
    API_VERSION_V1BETA2,
    KIND_APPLICATION,
    KIND_INTEGRATION_TEST_SCENARIO,
    CustomIntegrationTestResult,
    ECVerificationResult,
    GitHubApiUrlInfo,
    ImageBuildParams,
    KonfluxClient,
    MintMakerComponentSpec,
    parse_github_api_url,
)
from doozerlib.backend.pipelinerun_utils import PipelineRunInfo

# Shared minimal PLR template used by all _new_pipelinerun_for_image_build tests
_MINIMAL_PLR_TEMPLATE = """
apiVersion: tekton.dev/v1
kind: PipelineRun
metadata:
  name: test-plr
  namespace: test-ns
  annotations:
    build.appstudio.openshift.io/repo: "{{ source_url }}?rev={{ revision }}"
    pipelinesascode.tekton.dev/on-cel-expression: "true"
  labels:
    appstudio.openshift.io/application: test-app
    appstudio.openshift.io/component: test-component
spec:
  params:
  - name: output-image
    value: ""
  - name: skip-checks
    value: "false"
  - name: build-source-image
    value: "false"
  - name: build-platforms
    value: []
  - name: build-args
    value: []
  pipelineSpec:
    tasks:
    - name: build-images
      params:
      - name: IMAGE
        value: ""
    - name: apply-tags
      params:
      - name: ADDITIONAL_TAGS
        value: []
    - name: prefetch-dependencies
      params: []
    - name: clone-repository
      params: []
  taskRunTemplate:
    serviceAccountName: default
  workspaces:
  - name: git-auth
    secret:
      secretName: "{{ git_auth_secret }}"
"""

# Common required kwargs for _new_pipelinerun_for_image_build calls
_COMMON_KWARGS = dict(
    generate_name="test-",
    namespace="test-ns",
    application_name="test-app",
    component_name="test-component",
    git_url="https://github.com/openshift/test.git",
    commit_sha="abc123",
    target_branch="main",
    output_image="quay.io/test/image:tag",
    build_platforms=["linux/amd64"],
)


def _make_mock_client(mock_get_template):
    """Create a KonfluxClient instance with a mocked template."""
    mock_get_template.return_value = jinja2.Template(_MINIMAL_PLR_TEMPLATE, autoescape=True)
    client = KonfluxClient.__new__(KonfluxClient)
    client._logger = MagicMock()
    return client


class TestResourceUrl(TestCase):
    @patch("doozerlib.constants.KONFLUX_UI_HOST", "https://konflux-ui.apps.kflux-ocp-p01.7ayg.p1.openshiftapps.com")
    def test_resource_url(self):
        pipeline_run_dict = {
            "kind": "PipelineRun",
            "metadata": {
                "name": "ose-4-19-ose-ovn-kubernetes-6wv6l",
                "namespace": "foobar-tenant",
                "labels": {
                    "appstudio.openshift.io/application": "openshift-4-19",
                },
            },
        }
        actual = KonfluxClient.resource_url(pipeline_run_dict)
        expected = "https://konflux-ui.apps.kflux-ocp-p01.7ayg.p1.openshiftapps.com/ns/foobar-tenant/applications/openshift-4-19/pipelineruns/ose-4-19-ose-ovn-kubernetes-6wv6l"

        self.assertEqual(actual, expected)


class TestListReleases(IsolatedAsyncioTestCase):
    """Tests for namespace-scoped Konflux Release listing."""

    async def test_list_releases_uses_default_namespace(self):
        client = KonfluxClient.__new__(KonfluxClient)
        client.default_namespace = 'art-logging-tenant'
        client.request_timeout = 30
        api = MagicMock()
        releases = [MagicMock(), MagicMock()]
        api.get.return_value = SimpleNamespace(items=releases)
        client._get_api = AsyncMock(return_value=api)

        result = await client.list_releases()

        self.assertEqual(result, releases)
        api.get.assert_called_once_with(namespace='art-logging-tenant', _request_timeout=30)


class TestParseGitHubApiUrl(TestCase):
    """Tests for parse_github_api_url function."""

    def test_parse_standard_url(self):
        """Test parsing a standard GitHub API contents URL."""
        url = "https://api.github.com/repos/openshift-priv/art-konflux-template/contents/.tekton/art-konflux-template-push.yaml?ref=main"
        result = parse_github_api_url(url)

        self.assertEqual(result.owner, "openshift-priv")
        self.assertEqual(result.repo, "art-konflux-template")
        self.assertEqual(result.file_path, ".tekton/art-konflux-template-push.yaml")
        self.assertEqual(result.ref, "main")

    def test_parse_url_with_different_ref(self):
        """Test parsing URL with a different ref (branch/tag)."""
        url = "https://api.github.com/repos/my-org/my-repo/contents/path/to/file.yaml?ref=v1.0.0"
        result = parse_github_api_url(url)

        self.assertEqual(result.owner, "my-org")
        self.assertEqual(result.repo, "my-repo")
        self.assertEqual(result.file_path, "path/to/file.yaml")
        self.assertEqual(result.ref, "v1.0.0")

    def test_parse_url_without_ref(self):
        """Test parsing URL without ref parameter (should default to main)."""
        url = "https://api.github.com/repos/owner/repo/contents/file.yaml"
        result = parse_github_api_url(url)

        self.assertEqual(result.owner, "owner")
        self.assertEqual(result.repo, "repo")
        self.assertEqual(result.file_path, "file.yaml")
        self.assertEqual(result.ref, "main")

    def test_parse_url_with_nested_path(self):
        """Test parsing URL with deeply nested file path."""
        url = "https://api.github.com/repos/org/repo/contents/a/b/c/d/file.yaml?ref=develop"
        result = parse_github_api_url(url)

        self.assertEqual(result.file_path, "a/b/c/d/file.yaml")

    def test_invalid_host(self):
        """Test that non-GitHub API URLs raise ValueError."""
        url = "https://github.com/owner/repo/blob/main/file.yaml"
        with self.assertRaises(ValueError) as context:
            parse_github_api_url(url)
        self.assertIn("api.github.com", str(context.exception))

    def test_invalid_path_format(self):
        """Test that URLs with wrong path format raise ValueError."""
        url = "https://api.github.com/users/octocat"
        with self.assertRaises(ValueError) as context:
            parse_github_api_url(url)
        self.assertIn("does not match expected format", str(context.exception))

    def test_result_is_named_tuple(self):
        """Test that result is a GitHubApiUrlInfo named tuple."""
        url = "https://api.github.com/repos/owner/repo/contents/file.yaml?ref=main"
        result = parse_github_api_url(url)

        self.assertIsInstance(result, GitHubApiUrlInfo)
        self.assertEqual(result[0], "owner")
        self.assertEqual(result[1], "repo")
        self.assertEqual(result[2], "file.yaml")
        self.assertEqual(result[3], "main")


class TestNewIntegrationTestScenario(TestCase):
    def test_explicit_pipeline_reference_overrides(self):
        manifest = KonfluxClient._new_integration_test_scenario(
            name="test-its",
            application_name="test-app",
            application_uid="test-uid",
            policy_configuration="tenant/policy",
            ec_pipeline_url="https://example.com/custom-pipeline",
            ec_pipeline_revision="custom-revision",
            ec_pipeline_path="custom/pipeline.yaml",
        )
        self.assertEqual(
            {param["name"]: param["value"] for param in manifest["spec"]["resolverRef"]["params"]},
            {
                "url": "https://example.com/custom-pipeline",
                "revision": "custom-revision",
                "pathInRepo": "custom/pipeline.yaml",
            },
        )

    def test_manifest_structure(self):
        manifest = KonfluxClient._new_integration_test_scenario(
            name="openshift-4-21-ec-registry-ocp-art-stage",
            application_name="openshift-4-21",
            application_uid="test-uid-1234",
            policy_configuration="rhtap-releng-tenant/registry-ocp-art-stage",
        )

        self.assertEqual(manifest["apiVersion"], API_VERSION_V1BETA2)
        self.assertEqual(manifest["kind"], KIND_INTEGRATION_TEST_SCENARIO)
        self.assertEqual(manifest["metadata"]["name"], "openshift-4-21-ec-registry-ocp-art-stage")
        self.assertEqual(manifest["metadata"]["labels"]["test.appstudio.openshift.io/optional"], "true")
        self.assertEqual(manifest["metadata"]["annotations"]["test.appstudio.openshift.io/kind"], "enterprise-contract")

        # ownerReferences
        owner_refs = manifest["metadata"]["ownerReferences"]
        self.assertEqual(len(owner_refs), 1)
        self.assertEqual(owner_refs[0]["apiVersion"], API_VERSION)
        self.assertEqual(owner_refs[0]["kind"], KIND_APPLICATION)
        self.assertEqual(owner_refs[0]["name"], "openshift-4-21")
        self.assertEqual(owner_refs[0]["uid"], "test-uid-1234")

        # spec - contexts must include disabled to prevent automatic EC runs
        self.assertEqual(len(manifest["spec"]["contexts"]), 1)
        self.assertEqual(manifest["spec"]["contexts"][0]["name"], "disabled")

        self.assertEqual(manifest["spec"]["application"], "openshift-4-21")
        params = {p["name"]: p["value"] for p in manifest["spec"]["params"]}
        self.assertEqual(params["POLICY_CONFIGURATION"], "rhtap-releng-tenant/registry-ocp-art-stage")
        self.assertEqual(params["SINGLE_COMPONENT"], "true")

        # resolverRef
        resolver_ref = manifest["spec"]["resolverRef"]
        self.assertEqual(resolver_ref["resolver"], "git")
        self.assertEqual(resolver_ref["resourceKind"], "pipeline")
        resolver_params = {p["name"]: p["value"] for p in resolver_ref["params"]}
        self.assertEqual(resolver_params["url"], "https://github.com/conforma/cli")
        self.assertEqual(resolver_params["revision"], "main")
        self.assertEqual(resolver_params["pathInRepo"], "pipelines/enterprise-contract/0.1/enterprise-contract.yaml")


class TestNewIntegrationTestScenarioPreGA(TestCase):
    """Test that preGA (PREVIEW) assemblies use the ec-stage policy."""

    def test_prega_policy_manifest(self):
        manifest = KonfluxClient._new_integration_test_scenario(
            name="openshift-4-22-ec-registry-ocp-art-ec-stage",
            application_name="openshift-4-22",
            application_uid="test-uid-prega",
            policy_configuration="rhtap-releng-tenant/registry-ocp-art-ec-stage",
        )

        self.assertEqual(manifest["metadata"]["name"], "openshift-4-22-ec-registry-ocp-art-ec-stage")
        params = {p["name"]: p["value"] for p in manifest["spec"]["params"]}
        self.assertEqual(params["POLICY_CONFIGURATION"], "rhtap-releng-tenant/registry-ocp-art-ec-stage")


class TestNewEcPipelinerun(TestCase):
    def test_explicit_pipeline_reference_overrides(self):
        manifest = KonfluxClient._new_ec_pipelinerun(
            generate_name="test-ec-",
            namespace="test-tenant",
            application_name="test-app",
            component_name="test-component",
            snapshot_json="{}",
            its_name="test-its",
            policy_configuration="tenant/policy",
            watch_labels={},
            ec_pipeline_url="https://example.com/custom-pipeline",
            ec_pipeline_revision="custom-revision",
            ec_pipeline_path="custom/pipeline.yaml",
        )
        self.assertEqual(
            {param["name"]: param["value"] for param in manifest["spec"]["pipelineRef"]["params"]},
            {
                "url": "https://example.com/custom-pipeline",
                "revision": "custom-revision",
                "pathInRepo": "custom/pipeline.yaml",
            },
        )

    def test_manifest_structure(self):
        snapshot_spec = {
            "application": "openshift-4-21",
            "components": [
                {
                    "name": "ose-4-21-openshift-apiserver",
                    "containerImage": "quay.io/repo@sha256:abc123",
                    "source": {"git": {"url": "https://github.com/org/repo", "revision": "deadbeef"}},
                }
            ],
        }
        snapshot_json = json.dumps(snapshot_spec)
        watch_labels = {"doozer-watch-id": "12345"}

        manifest = KonfluxClient._new_ec_pipelinerun(
            generate_name="openshift-4-21-ec-ose-4-21-openshift-apiserver-",
            namespace="ocp-art-tenant",
            application_name="openshift-4-21",
            component_name="ose-4-21-openshift-apiserver",
            snapshot_json=snapshot_json,
            its_name="openshift-4-21-ec-registry-ocp-art-stage",
            policy_configuration="rhtap-releng-tenant/registry-ocp-art-stage",
            watch_labels=watch_labels,
        )

        self.assertEqual(manifest["apiVersion"], "tekton.dev/v1")
        self.assertEqual(manifest["kind"], "PipelineRun")
        self.assertEqual(manifest["metadata"]["generateName"], "openshift-4-21-ec-ose-4-21-openshift-apiserver-")
        self.assertEqual(manifest["metadata"]["namespace"], "ocp-art-tenant")

        # labels
        labels = manifest["metadata"]["labels"]
        self.assertEqual(labels["appstudio.openshift.io/application"], "openshift-4-21")
        self.assertEqual(labels["appstudio.openshift.io/component"], "ose-4-21-openshift-apiserver")
        self.assertEqual(labels["test.appstudio.openshift.io/scenario"], "openshift-4-21-ec-registry-ocp-art-stage")
        self.assertEqual(labels["kueue.x-k8s.io/priority-class"], "build-priority-3")
        self.assertEqual(labels["doozer-watch-id"], "12345")

        # annotations
        self.assertEqual(manifest["metadata"]["annotations"]["test.appstudio.openshift.io/kind"], "enterprise-contract")
        self.assertIn("art-jenkins-job-url", manifest["metadata"]["annotations"])

        # pipelineRef
        pipeline_ref = manifest["spec"]["pipelineRef"]
        self.assertEqual(pipeline_ref["resolver"], "git")
        ref_params = {p["name"]: p["value"] for p in pipeline_ref["params"]}
        self.assertEqual(ref_params["url"], "https://github.com/conforma/cli")
        self.assertEqual(ref_params["revision"], "main")
        self.assertEqual(ref_params["pathInRepo"], "pipelines/enterprise-contract/0.1/enterprise-contract.yaml")

        # params
        params = {p["name"]: p["value"] for p in manifest["spec"]["params"]}
        self.assertEqual(params["POLICY_CONFIGURATION"], "rhtap-releng-tenant/registry-ocp-art-stage")
        self.assertEqual(params["SINGLE_COMPONENT"], "true")
        self.assertEqual(params["EFFECTIVE_TIME"], "now")
        parsed_snapshot = json.loads(params["SNAPSHOT"])
        self.assertEqual(parsed_snapshot["application"], "openshift-4-21")
        self.assertEqual(len(parsed_snapshot["components"]), 1)
        self.assertEqual(parsed_snapshot["components"][0]["name"], "ose-4-21-openshift-apiserver")

        # timeouts
        self.assertEqual(manifest["spec"]["timeouts"]["pipeline"], "1h")


class TestEnsureIntegrationTestScenario(IsolatedAsyncioTestCase):
    async def test_creates_its_with_application_uid(self):
        client = MagicMock(spec=KonfluxClient)
        client.get_application = AsyncMock()
        client.get_application.return_value = MagicMock()
        client.get_application.return_value.metadata.uid = "app-uid-5678"
        client._create_or_patch = AsyncMock()
        client._create_or_patch.return_value = MagicMock()
        # Ensure the static method is not mocked away
        client._new_integration_test_scenario = KonfluxClient._new_integration_test_scenario

        # Call the real method with mocked self
        await KonfluxClient.ensure_integration_test_scenario(
            client,
            name="openshift-4-21-ec-registry-ocp-art-stage",
            application_name="openshift-4-21",
            policy_configuration="rhtap-releng-tenant/registry-ocp-art-stage",
        )

        client.get_application.assert_called_once_with("openshift-4-21", strict=True)
        client._create_or_patch.assert_called_once()
        manifest = client._create_or_patch.call_args[0][0]
        self.assertEqual(manifest["metadata"]["ownerReferences"][0]["uid"], "app-uid-5678")
        self.assertEqual(manifest["spec"]["application"], "openshift-4-21")


class TestCustomIntegrationTestScenarios(IsolatedAsyncioTestCase):
    def setUp(self):
        self.captured_run = PipelineRunInfo({'metadata': {'name': 'check-run', 'namespace': 'tenant'}}, {})
        self.collect = self.enterContext(
            patch(
                'doozerlib.backend.konflux_client.collect_its_pipeline_run',
                new=AsyncMock(return_value=self.captured_run),
            )
        )

    async def _run_reported(self, client, **kwargs):
        callback = AsyncMock()
        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ['qe'],
            application_name='app',
            component_name='component',
            image_pullspec='quay.io/example/image@sha256:abc',
            source_url='https://github.com/example/repo',
            commit_sha='commit',
            poll_interval_seconds=0,
            on_check_update=callback,
            **kwargs,
        )
        return result, callback

    async def test_reports_each_scenario_without_changing_optional_gating(self):
        for native_status, blocking, expected, failed in (
            ('TestPassed', True, 'Succeeded', False),
            ('TestWarning', True, 'Succeeded', False),
            ('TestFail', True, 'Failed', True),
            ('TestFail', False, 'Failed', False),
        ):
            with self.subTest(native_status=native_status, blocking=blocking):
                client = self._client()
                client._create = AsyncMock(return_value=self._snapshot([]))
                client._trigger_integration_test_scenario = AsyncMock(
                    return_value=self._snapshot(
                        [
                            {
                                'scenario': 'qe',
                                'status': native_status,
                                'testPipelineRunName': 'qe-run',
                                'details': 'details',
                            }
                        ]
                    )
                )
                result, callback = await self._run_reported(client, blocking_scenario_names=['qe'] if blocking else [])
                self.assertEqual(result.blocking_failed, failed)
                self.assertEqual(result.pipeline_runs, [self.captured_run])
                self.collect.assert_awaited_with(client, "qe-run", client.default_namespace)
                self.assertEqual(callback.await_args.args, ('qe', expected))
                self.assertTrue(callback.await_args.kwargs['url'].endswith('/pipelineruns/qe-run'))
                self.assertEqual(callback.await_args.kwargs['reason'], 'details')

    async def test_collects_only_requested_custom_runs_without_reporting_callback(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(
            return_value=self._snapshot(
                [
                    {'scenario': 'qe', 'status': 'TestWarning', 'testPipelineRunName': 'qe-run'},
                    {'scenario': 'unrelated', 'status': 'TestPassed', 'testPipelineRunName': 'unrelated-run'},
                ]
            )
        )
        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ['qe'],
            application_name='app',
            component_name='component',
            image_pullspec='image',
            source_url='source',
            commit_sha='commit',
            blocking_scenario_names=['qe'],
        )
        self.assertFalse(result.blocking_failed)
        self.assertEqual(result.pipeline_runs, [self.captured_run])
        self.collect.assert_awaited_once_with(client, 'qe-run', client.default_namespace)

    async def test_custom_log_collection_error_does_not_fail_passing_its(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(
            return_value=self._snapshot(
                [
                    {'scenario': 'qe', 'status': 'TestPassed', 'testPipelineRunName': 'qe-run'},
                ]
            )
        )
        self.collect.side_effect = RuntimeError('logs unavailable')
        result, _ = await self._run_reported(client, blocking_scenario_names=['qe'])
        self.assertFalse(result.blocking_failed)
        self.assertEqual(result.pipeline_runs, [])

    async def test_reports_running_then_passed(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(
            return_value=self._snapshot([{'scenario': 'qe', 'status': 'InProgress', 'testPipelineRunName': 'qe-run'}])
        )
        client._get = AsyncMock(
            return_value=self._snapshot([{'scenario': 'qe', 'status': 'TestPassed', 'testPipelineRunName': 'qe-run'}])
        )
        result, callback = await self._run_reported(client)
        self.assertFalse(result.blocking_failed)
        self.assertIn(('qe', 'Running'), [call.args for call in callback.await_args_list])
        self.assertEqual(callback.await_args.args, ('qe', 'Succeeded'))

    async def test_reports_startup_failure_without_fabricated_link(self):
        client = self._client()
        client._create = AsyncMock(side_effect=RuntimeError('Snapshot creation failed'))
        result, callback = await self._run_reported(client, blocking_scenario_names=['qe'])
        self.assertTrue(result.blocking_failed)
        callback.assert_awaited_once_with('qe', 'Failed', url='', reason='Snapshot creation failed')

    async def test_reports_timeout_with_existing_link(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(
            return_value=self._snapshot([{'scenario': 'qe', 'status': 'InProgress', 'testPipelineRunName': 'qe-run'}])
        )
        result, callback = await self._run_reported(
            client,
            blocking_scenario_names=['qe'],
            completion_timeout_seconds=0,
        )
        self.assertTrue(result.blocking_failed)
        self.assertEqual(callback.await_args.args, ('qe', 'Failed'))
        self.assertIn('Timed out', callback.await_args.kwargs['reason'])
        self.assertTrue(callback.await_args.kwargs['url'].endswith('/pipelineruns/qe-run'))

    async def test_reports_trigger_failure_and_skips_unstarted_scenarios(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(side_effect=TimeoutError('trigger timed out'))
        callback = AsyncMock()
        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ['qe', 'later'],
            application_name='app',
            component_name='component',
            image_pullspec='image',
            source_url='source',
            commit_sha='commit',
            blocking_scenario_names=['qe'],
            on_check_update=callback,
        )
        self.assertTrue(result.blocking_failed)
        self.assertEqual(callback.await_args_list[0].args, ('qe', 'Failed'))
        self.assertEqual(callback.await_args_list[-1].args, ('later', 'Skipped'))

    @staticmethod
    def _client():
        client = MagicMock(spec=KonfluxClient)
        client.default_namespace = "test-tenant"
        client.dry_run = False
        client._logger = MagicMock()
        client._custom_integration_test_pipeline_url = KonfluxClient._custom_integration_test_pipeline_url
        client._new_custom_integration_test_snapshot = KonfluxClient._new_custom_integration_test_snapshot
        client._snapshot_test_statuses = KonfluxClient._snapshot_test_statuses
        return client

    @staticmethod
    def _snapshot(statuses, run_label=None):
        snapshot = MagicMock()
        snapshot.metadata.name = "test-snapshot"
        snapshot.to_dict.return_value = {
            "metadata": {
                "name": "test-snapshot",
                "labels": {"test.appstudio.openshift.io/run": run_label} if run_label else {},
                "annotations": {
                    "test.appstudio.openshift.io/status": json.dumps(statuses),
                },
            }
        }
        return snapshot

    async def test_validate_scenarios_accepts_matching_application(self):
        client = self._client()
        scenario = MagicMock()
        scenario.to_dict.return_value = {
            "metadata": {"labels": {"test.appstudio.openshift.io/optional": "true"}},
            "spec": {"application": "test-app", "contexts": [{"name": "disabled"}]},
        }
        client.get_integration_test_scenario = AsyncMock(return_value=scenario)

        blocking_scenarios = await KonfluxClient.validate_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            namespace="test-tenant",
        )

        self.assertEqual(blocking_scenarios, set())
        client.get_integration_test_scenario.assert_awaited_once_with("qe-test", namespace="test-tenant", strict=True)

    async def test_validate_scenarios_defaults_to_non_blocking(self):
        client = self._client()
        scenario = MagicMock()
        scenario.to_dict.return_value = {
            "metadata": {"labels": {}},
            "spec": {"application": "test-app", "contexts": [{"name": "disabled"}]},
        }
        client.get_integration_test_scenario = AsyncMock(return_value=scenario)

        blocking_scenarios = await KonfluxClient.validate_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            namespace="test-tenant",
        )

        self.assertEqual(blocking_scenarios, set())

    async def test_validate_scenarios_accepts_explicit_release_blocking_label(self):
        client = self._client()
        scenario = MagicMock()
        scenario.to_dict.return_value = {
            "metadata": {"labels": {"test.appstudio.openshift.io/optional": "false"}},
            "spec": {"application": "test-app", "contexts": [{"name": "disabled"}]},
        }
        client.get_integration_test_scenario = AsyncMock(return_value=scenario)

        blocking_scenarios = await KonfluxClient.validate_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            namespace="test-tenant",
        )

        self.assertEqual(blocking_scenarios, {"qe-test"})

    async def test_validate_scenarios_rejects_wrong_application(self):
        client = self._client()
        scenario = MagicMock()
        scenario.to_dict.return_value = {"spec": {"application": "other-app"}}
        client.get_integration_test_scenario = AsyncMock(return_value=scenario)

        with self.assertRaisesRegex(ValueError, "belongs to application"):
            await KonfluxClient.validate_integration_test_scenarios(
                client,
                ["qe-test"],
                application_name="test-app",
                namespace="test-tenant",
            )

    async def test_validate_scenarios_rejects_auto_trigger_context(self):
        client = self._client()
        scenario = MagicMock()
        scenario.to_dict.return_value = {"spec": {"application": "test-app", "contexts": [{"name": "application"}]}}
        client.get_integration_test_scenario = AsyncMock(return_value=scenario)

        with self.assertRaisesRegex(ValueError, "must use only the 'disabled' context"):
            await KonfluxClient.validate_integration_test_scenarios(
                client, ["qe-test"], application_name="test-app", namespace="test-tenant"
            )

    def test_new_snapshot_contains_build_and_configured_annotations(self):
        manifest = KonfluxClient._new_custom_integration_test_snapshot(
            namespace="test-tenant",
            application_name="installer-ove-ui-4-22",
            component_name="installer-ove-ui-4-22-art-agent-installer-iso",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/openshift-priv/agent-installer-utils",
            commit_sha="deadbeef",
            annotations={"pac.test.appstudio.openshift.io/branch": "release-4.22"},
        )

        self.assertEqual(manifest["metadata"]["generateName"], "installer-ove-ui-4-22-art-its-")
        self.assertNotIn("test.appstudio.openshift.io/type", manifest["metadata"]["labels"])
        self.assertEqual(
            manifest["metadata"]["annotations"]["pac.test.appstudio.openshift.io/branch"],
            "release-4.22",
        )
        component = manifest["spec"]["components"][0]
        self.assertEqual(component["containerImage"], "quay.io/example/image@sha256:abc123")
        self.assertEqual(component["source"]["git"]["revision"], "deadbeef")

    def test_snapshot_statuses_reject_malformed_annotation(self):
        snapshot = self._snapshot([])
        snapshot.to_dict.return_value["metadata"]["annotations"]["test.appstudio.openshift.io/status"] = "not-json"

        with self.assertRaisesRegex(ValueError, "malformed integration test status annotation"):
            KonfluxClient._snapshot_test_statuses(snapshot)

    async def test_trigger_patches_snapshot_and_waits_for_status(self):
        client = self._client()
        client._patch = AsyncMock()
        client._get = AsyncMock(
            return_value=self._snapshot(
                [{"scenario": "qe-test", "status": "Pending", "testPipelineRunName": "qe-test-123"}]
            )
        )

        snapshot = await KonfluxClient._trigger_integration_test_scenario(
            client,
            "test-snapshot",
            "qe-test",
            "test-tenant",
            timeout_seconds=1,
            poll_interval_seconds=0,
        )

        self.assertEqual(snapshot.metadata.name, "test-snapshot")
        patch_manifest = client._patch.await_args.args[0]
        self.assertEqual(patch_manifest["metadata"]["labels"]["test.appstudio.openshift.io/run"], "qe-test")

    async def test_run_creates_one_snapshot_and_accepts_passed_and_warning(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        completed_snapshot = self._snapshot(
            [
                {"scenario": "qe-a", "status": "TestPassed", "testPipelineRunName": "qe-a-123"},
                {"scenario": "qe-b", "status": "TestWarning", "testPipelineRunName": "qe-b-123"},
            ]
        )
        client._trigger_integration_test_scenario = AsyncMock(return_value=completed_snapshot)

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-a", "qe-b"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            snapshot_annotations={"pac.test.appstudio.openshift.io/branch": "release-4.22"},
            poll_interval_seconds=0,
        )

        self.assertIsInstance(result, CustomIntegrationTestResult)
        self.assertFalse(result.blocking_failed)
        self.assertEqual(len(result.pipeline_urls), 2)
        client._create.assert_awaited_once()
        self.assertEqual(client._trigger_integration_test_scenario.await_count, 2)

    async def test_run_waits_for_status_missing_after_last_trigger(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        qe_a = {"scenario": "qe-a", "status": "TestPassed", "testPipelineRunName": "qe-a-123"}
        qe_b = {"scenario": "qe-b", "status": "TestPassed", "testPipelineRunName": "qe-b-123"}
        client._trigger_integration_test_scenario = AsyncMock(
            side_effect=[self._snapshot([qe_a]), self._snapshot([qe_b])]
        )
        client._get = AsyncMock(return_value=self._snapshot([qe_a, qe_b]))

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-a", "qe-b"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=("qe-a",),
            completion_timeout_seconds=1,
            poll_interval_seconds=0,
        )

        self.assertFalse(result.blocking_failed)
        self.assertEqual(len(result.pipeline_urls), 2)
        client._get.assert_awaited_once()

    async def test_run_times_out_when_status_remains_missing(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        qe_a = {"scenario": "qe-a", "status": "TestPassed", "testPipelineRunName": "qe-a-123"}
        qe_b = {"scenario": "qe-b", "status": "TestPassed", "testPipelineRunName": "qe-b-123"}
        client._trigger_integration_test_scenario = AsyncMock(
            side_effect=[self._snapshot([qe_a]), self._snapshot([qe_b])]
        )

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-a", "qe-b"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=("qe-a",),
            completion_timeout_seconds=0,
            poll_interval_seconds=0,
        )

        self.assertTrue(result.blocking_failed)
        self.assertEqual(result.blocking_failed_pipeline_url, "")
        self.assertEqual(len(result.pipeline_urls), 1)
        client._logger.error.assert_called_once()

    async def test_run_missing_optional_status_does_not_block(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        qe_a = {"scenario": "qe-a", "status": "TestPassed", "testPipelineRunName": "qe-a-123"}
        qe_b = {"scenario": "qe-b", "status": "TestPassed", "testPipelineRunName": "qe-b-123"}
        client._trigger_integration_test_scenario = AsyncMock(
            side_effect=[self._snapshot([qe_a]), self._snapshot([qe_b])]
        )

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-a", "qe-b"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=("qe-b",),
            completion_timeout_seconds=0,
            poll_interval_seconds=0,
        )

        self.assertFalse(result.blocking_failed)
        self.assertEqual(len(result.pipeline_urls), 1)
        client._logger.warning.assert_called_once()

    async def test_run_reports_test_failure(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(
            return_value=self._snapshot(
                [{"scenario": "qe-test", "status": "TestFail", "testPipelineRunName": "qe-test-123"}]
            )
        )

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=("qe-test",),
            poll_interval_seconds=0,
        )

        self.assertTrue(result.blocking_failed)
        self.assertTrue(result.blocking_failed_pipeline_url.endswith("/pipelineruns/qe-test-123"))

    async def test_run_does_not_report_optional_test_failure_as_blocking(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(
            return_value=self._snapshot(
                [{"scenario": "qe-test", "status": "TestFail", "testPipelineRunName": "qe-test-123"}]
            )
        )

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=(),
            poll_interval_seconds=0,
        )

        self.assertFalse(result.blocking_failed)
        self.assertEqual(len(result.pipeline_urls), 1)

    async def test_run_allows_optional_failure_when_blocking_test_passes(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        completed_snapshot = self._snapshot(
            [
                {"scenario": "qe-optional", "status": "TestFail", "testPipelineRunName": "qe-optional-123"},
                {"scenario": "qe-blocking", "status": "TestPassed", "testPipelineRunName": "qe-blocking-123"},
            ]
        )
        client._trigger_integration_test_scenario = AsyncMock(return_value=completed_snapshot)

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-optional", "qe-blocking"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=("qe-blocking",),
            poll_interval_seconds=0,
        )

        self.assertFalse(result.blocking_failed)
        self.assertEqual(len(result.pipeline_urls), 2)

    async def test_run_reports_snapshot_creation_error(self):
        client = self._client()
        client._create = AsyncMock(side_effect=RuntimeError("create failed"))

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=("qe-test",),
            poll_interval_seconds=0,
        )

        self.assertTrue(result.blocking_failed)
        self.assertEqual(result.pipeline_urls, [])

    async def test_run_does_not_block_on_optional_snapshot_creation_error(self):
        client = self._client()
        client._create = AsyncMock(side_effect=RuntimeError("create failed"))

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=(),
            poll_interval_seconds=0,
        )

        self.assertFalse(result.blocking_failed)

    async def test_run_reports_trigger_timeout(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(side_effect=TimeoutError("not triggered"))

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=("qe-test",),
        )

        self.assertTrue(result.blocking_failed)
        self.assertEqual(result.pipeline_urls, [])

    async def test_run_does_not_block_on_optional_trigger_timeout(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(side_effect=TimeoutError("not triggered"))

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=(),
        )

        self.assertFalse(result.blocking_failed)

    async def test_run_reports_snapshot_deleted_during_completion(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(
            return_value=self._snapshot(
                [{"scenario": "qe-test", "status": "InProgress", "testPipelineRunName": "qe-test-123"}]
            )
        )
        client._get = AsyncMock(return_value=None)

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=("qe-test",),
            poll_interval_seconds=0,
        )

        self.assertTrue(result.blocking_failed)
        self.assertTrue(result.blocking_failed_pipeline_url.endswith("/pipelineruns/qe-test-123"))

    async def test_run_does_not_block_when_optional_test_times_out(self):
        client = self._client()
        client._create = AsyncMock(return_value=self._snapshot([]))
        client._trigger_integration_test_scenario = AsyncMock(
            return_value=self._snapshot(
                [{"scenario": "qe-test", "status": "InProgress", "testPipelineRunName": "qe-test-123"}]
            )
        )

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
            blocking_scenario_names=(),
            completion_timeout_seconds=0,
            poll_interval_seconds=0,
        )

        self.assertFalse(result.blocking_failed)

    async def test_run_dry_run_does_not_create_snapshot(self):
        client = self._client()
        client.dry_run = True
        client._create = AsyncMock()

        result = await KonfluxClient.run_integration_test_scenarios(
            client,
            ["qe-test"],
            application_name="test-app",
            component_name="test-component",
            image_pullspec="quay.io/example/image@sha256:abc123",
            source_url="https://github.com/example/repo",
            commit_sha="deadbeef",
        )

        self.assertFalse(result.blocking_failed)
        client._create.assert_not_awaited()


class TestStartEcPipelineRun(IsolatedAsyncioTestCase):
    @patch("doozerlib.backend.konflux_client.get_common_runtime_watcher_labels", return_value={"doozer-watch-id": "99"})
    async def test_dry_run_returns_fake_plr(self, _mock_labels):
        client = MagicMock(spec=KonfluxClient)
        client.dry_run = True
        client.dyn_client = MagicMock()
        client._logger = MagicMock()
        # Ensure the static method is not mocked away
        client._new_ec_pipelinerun = KonfluxClient._new_ec_pipelinerun

        result = await KonfluxClient.start_ec_pipeline_run(
            client,
            namespace="ocp-art-tenant",
            application_name="openshift-4-21",
            component_name="ose-4-21-openshift-apiserver",
            image_pullspec="quay.io/repo@sha256:abc123",
            source_url="https://github.com/org/repo",
            commit_sha="deadbeef",
            its_name="openshift-4-21-ec-registry-ocp-art-stage",
            policy_configuration="rhtap-releng-tenant/registry-ocp-art-stage",
        )

        self.assertEqual(result.name, "ose-4-21-openshift-apiserver-ec-dry-run")

    @patch("doozerlib.backend.konflux_client.get_common_runtime_watcher_labels", return_value={"doozer-watch-id": "99"})
    async def test_non_dry_run_creates_plr(self, _mock_labels):
        client = MagicMock(spec=KonfluxClient)
        client.dry_run = False
        client._logger = MagicMock()
        client._new_ec_pipelinerun = KonfluxClient._new_ec_pipelinerun

        mock_plr = MagicMock()
        mock_plr.to_dict.return_value = {
            "kind": "PipelineRun",
            "metadata": {
                "name": "openshift-4-21-ec-ose-4-21-openshift-apiserver-abc12",
                "namespace": "ocp-art-tenant",
                "labels": {"appstudio.openshift.io/application": "openshift-4-21"},
            },
        }
        client._create = AsyncMock(return_value=mock_plr)
        client.resource_url = KonfluxClient.resource_url

        result = await KonfluxClient.start_ec_pipeline_run(
            client,
            namespace="ocp-art-tenant",
            application_name="openshift-4-21",
            component_name="ose-4-21-openshift-apiserver",
            image_pullspec="quay.io/repo@sha256:abc123",
            source_url="https://github.com/org/repo",
            commit_sha="deadbeef",
            its_name="openshift-4-21-ec-registry-ocp-art-stage",
            policy_configuration="rhtap-releng-tenant/registry-ocp-art-stage",
        )

        client._create.assert_called_once()
        self.assertEqual(result.name, "openshift-4-21-ec-ose-4-21-openshift-apiserver-abc12")

        # Verify the manifest includes the correct serviceAccountName
        manifest = client._create.call_args[0][0]
        self.assertEqual(
            manifest["spec"]["taskRunTemplate"]["serviceAccountName"],
            "build-pipeline-ose-4-21-openshift-apiserver",
        )

    @patch("doozerlib.backend.konflux_client.get_common_runtime_watcher_labels", return_value={"doozer-watch-id": "99"})
    async def test_generate_name_truncation(self, _mock_labels):
        client = MagicMock(spec=KonfluxClient)
        client.dry_run = True
        client.dyn_client = MagicMock()
        client._logger = MagicMock()

        captured_kwargs = {}
        real_method = KonfluxClient._new_ec_pipelinerun

        def spy_new_ec_pipelinerun(**kwargs):
            captured_kwargs.update(kwargs)
            return real_method(**kwargs)

        client._new_ec_pipelinerun = spy_new_ec_pipelinerun

        long_app_name = "a" * 150
        long_component_name = "b" * 150

        await KonfluxClient.start_ec_pipeline_run(
            client,
            namespace="ocp-art-tenant",
            application_name=long_app_name,
            component_name=long_component_name,
            image_pullspec="quay.io/repo@sha256:abc123",
            source_url="https://github.com/org/repo",
            commit_sha="deadbeef",
            its_name="test-its",
            policy_configuration="test-policy",
        )

        self.assertLessEqual(len(captured_kwargs["generate_name"]), 248)

    @patch("doozerlib.backend.konflux_client.get_common_runtime_watcher_labels", return_value={"doozer-watch-id": "99"})
    async def test_snapshot_json_structure(self, _mock_labels):
        client = MagicMock(spec=KonfluxClient)
        client.dry_run = True
        client.dyn_client = MagicMock()
        client._logger = MagicMock()

        captured_kwargs = {}
        real_method = KonfluxClient._new_ec_pipelinerun

        def spy_new_ec_pipelinerun(**kwargs):
            captured_kwargs.update(kwargs)
            return real_method(**kwargs)

        client._new_ec_pipelinerun = spy_new_ec_pipelinerun

        await KonfluxClient.start_ec_pipeline_run(
            client,
            namespace="ocp-art-tenant",
            application_name="openshift-4-21",
            component_name="ose-4-21-openshift-apiserver",
            image_pullspec="quay.io/repo@sha256:abc123",
            source_url="https://github.com/org/repo",
            commit_sha="deadbeef",
            its_name="openshift-4-21-ec-registry-ocp-art-stage",
            policy_configuration="rhtap-releng-tenant/registry-ocp-art-stage",
        )

        snapshot = json.loads(captured_kwargs["snapshot_json"])

        self.assertEqual(snapshot["application"], "openshift-4-21")
        self.assertEqual(len(snapshot["components"]), 1)
        component = snapshot["components"][0]
        self.assertEqual(component["name"], "ose-4-21-openshift-apiserver")
        self.assertEqual(component["containerImage"], "quay.io/repo@sha256:abc123")
        self.assertEqual(component["source"]["git"]["url"], "https://github.com/org/repo")
        self.assertEqual(component["source"]["git"]["revision"], "deadbeef")


class TestEnsureIntegrationTestScenarioNotFound(IsolatedAsyncioTestCase):
    async def test_application_not_found_propagates(self):
        from kubernetes.dynamic import exceptions as dyn_exceptions

        client = MagicMock(spec=KonfluxClient)
        client.get_application = AsyncMock(side_effect=dyn_exceptions.NotFoundError(MagicMock(status=404)))
        client._new_integration_test_scenario = KonfluxClient._new_integration_test_scenario

        with self.assertRaises(dyn_exceptions.NotFoundError):
            await KonfluxClient.ensure_integration_test_scenario(
                client,
                name="openshift-4-21-ec-test",
                application_name="nonexistent-app",
                policy_configuration="test-policy",
            )


class TestVerifyEnterpriseContract(IsolatedAsyncioTestCase):
    def setUp(self):
        self.captured_run = PipelineRunInfo({'metadata': {'name': 'check-run', 'namespace': 'tenant'}}, {})
        self.collect = self.enterContext(
            patch(
                'doozerlib.backend.konflux_client.collect_its_pipeline_run',
                new=AsyncMock(return_value=self.captured_run),
            )
        )

    async def _run_reported(self, client, callback):
        return await KonfluxClient.verify_enterprise_contract(
            client,
            namespace='tenant',
            application_name='app',
            component_name='component',
            image_pullspec='image',
            source_url='source',
            commit_sha='commit',
            ec_policy='tenant/policy',
            logger=logging.getLogger('test'),
            on_check_update=callback,
        )

    async def test_reports_conforma_failure_after_build(self):
        client = self._make_client_with_ec_result(is_success=False)
        callback = AsyncMock()
        result = await self._run_reported(client, callback)
        self.assertTrue(result.ec_failed)
        self.assertEqual(callback.await_args_list[0].args, ('Conforma', 'Running'))
        self.assertEqual(callback.await_args.args, ('Conforma', 'Failed'))
        self.assertEqual(callback.await_args.kwargs['url'], 'https://example.com/plr/test')

    async def test_watcher_auth_failure_is_not_a_retryable_ec_result(self):
        from doozerlib.backend.konflux_watcher import KonfluxAuthenticationError

        client = self._make_client_with_ec_result(is_success=True)
        client.wait_for_pipelinerun.side_effect = KonfluxAuthenticationError('401 Unauthorized')
        callback = AsyncMock()
        with self.assertRaisesRegex(KonfluxAuthenticationError, '401'):
            await self._run_reported(client, callback)
        self.assertEqual(callback.await_args.args, ('Conforma', 'Failed'))
        self.collect.assert_not_awaited()

    async def test_wait_error_reports_created_link_without_changing_retry_result(self):
        client = self._make_client_with_ec_result(is_success=True)
        client.wait_for_pipelinerun.side_effect = TimeoutError('wait timed out')
        callback = AsyncMock()
        result = await self._run_reported(client, callback)
        self.assertTrue(result.ec_failed)
        self.assertEqual(result.ec_pipeline_url, '')
        self.assertEqual(result.pipeline_runs, [self.captured_run])
        callback.assert_awaited_with(
            'Conforma',
            'Failed',
            url='https://example.com/plr/test',
            reason='wait timed out',
        )

    async def test_callback_failure_does_not_fail_conforma(self):
        client = self._make_client_with_ec_result(is_success=True)
        callback = AsyncMock(side_effect=RuntimeError('reporting unavailable'))
        result = await self._run_reported(client, callback)
        self.assertFalse(result.ec_failed)

    async def test_reports_cancelled_conforma(self):
        client = self._make_client_with_ec_result(is_success=False)
        client.wait_for_pipelinerun.return_value.find_condition.return_value.reason = 'Cancelled'
        callback = AsyncMock()
        result = await self._run_reported(client, callback)
        self.assertTrue(result.ec_failed)
        self.assertEqual(callback.await_args.args, ('Conforma', 'Cancelled'))

    def _make_client_with_ec_result(self, is_success: bool):
        """Create a mocked KonfluxClient that returns the given EC outcome."""
        from artcommonlib.util import KubeCondition

        client = MagicMock(spec=KonfluxClient)
        client.dry_run = False
        client.ensure_integration_test_scenario = AsyncMock()

        ec_plr_mock = MagicMock()
        ec_plr_mock.name = "test-ec-plr"
        client.start_ec_pipeline_run = AsyncMock(return_value=ec_plr_mock)

        condition = KubeCondition(
            {
                'type': 'Succeeded',
                'status': 'True' if is_success else 'False',
                'reason': 'Succeeded' if is_success else 'Failed',
                'message': '',
            }
        )
        waited_plr = MagicMock()
        waited_plr.find_condition.return_value = condition
        waited_plr.to_dict.return_value = {"metadata": {"name": "test-ec-plr"}}
        client.wait_for_pipelinerun = AsyncMock(return_value=waited_plr)
        client.resource_url = MagicMock(return_value="https://example.com/plr/test")
        return client

    async def test_ec_passed(self):
        client = self._make_client_with_ec_result(is_success=True)

        result = await KonfluxClient.verify_enterprise_contract(
            client,
            namespace="ocp-art-tenant",
            application_name="openshift-4-21",
            component_name="ose-4-21-openshift-apiserver",
            image_pullspec="quay.io/repo@sha256:abc123",
            source_url="https://github.com/org/repo",
            commit_sha="deadbeef",
            ec_policy="rhtap-releng-tenant/registry-ocp-art-stage",
            logger=logging.getLogger("test"),
            effective_time="2026-09-22T00:00:00Z",
        )

        self.assertIsInstance(result, ECVerificationResult)
        self.assertEqual(result.pipeline_runs, [self.captured_run])
        self.collect.assert_awaited_once()
        self.assertFalse(result.ec_failed)
        self.assertEqual(result.ec_pipeline_url, "https://example.com/plr/test")
        client.ensure_integration_test_scenario.assert_called_once_with(
            name="openshift-4-21-ec-registry-ocp-art-stage",
            application_name="openshift-4-21",
            policy_configuration="rhtap-releng-tenant/registry-ocp-art-stage",
        )
        self.assertEqual(client.start_ec_pipeline_run.call_args.kwargs["effective_time"], "2026-09-22T00:00:00Z")

    async def test_ec_failed(self):
        client = self._make_client_with_ec_result(is_success=False)

        result = await KonfluxClient.verify_enterprise_contract(
            client,
            namespace="ocp-art-tenant",
            application_name="openshift-4-21",
            component_name="ose-4-21-openshift-apiserver",
            image_pullspec="quay.io/repo@sha256:abc123",
            source_url="https://github.com/org/repo",
            commit_sha="deadbeef",
            ec_policy="rhtap-releng-tenant/registry-ocp-art-stage",
            logger=logging.getLogger("test"),
        )

        self.assertTrue(result.ec_failed)

    async def test_ec_exception_returns_failed(self):
        client = MagicMock(spec=KonfluxClient)
        client.ensure_integration_test_scenario = AsyncMock(side_effect=RuntimeError("connection error"))

        result = await KonfluxClient.verify_enterprise_contract(
            client,
            namespace="ocp-art-tenant",
            application_name="openshift-4-21",
            component_name="ose-4-21-openshift-apiserver",
            image_pullspec="quay.io/repo@sha256:abc123",
            source_url="https://github.com/org/repo",
            commit_sha="deadbeef",
            ec_policy="rhtap-releng-tenant/registry-ocp-art-stage",
            logger=logging.getLogger("test"),
        )

        self.assertTrue(result.ec_failed)

    async def test_log_collection_failure_does_not_fail_verification(self):
        client = self._make_client_with_ec_result(is_success=True)
        self.collect.side_effect = RuntimeError('log API unavailable')
        result = await self._run_reported(client, AsyncMock())
        self.assertFalse(result.ec_failed)
        self.assertEqual(result.pipeline_runs, [])

    async def test_dry_run_does_not_collect_logs(self):
        client = self._make_client_with_ec_result(is_success=True)
        client.dry_run = True
        result = await self._run_reported(client, AsyncMock())
        self.assertFalse(result.ec_failed)
        self.collect.assert_not_awaited()

    async def test_its_name_derived_from_fbc_policy(self):
        client = self._make_client_with_ec_result(is_success=True)

        await KonfluxClient.verify_enterprise_contract(
            client,
            namespace="ns",
            application_name="fbc-openshift-4-21",
            component_name="comp",
            image_pullspec="quay.io/repo@sha256:abc",
            source_url="https://github.com/org/repo",
            commit_sha="abc",
            ec_policy="rhtap-releng-tenant/fbc-ocp-art-stage",
            logger=logging.getLogger("test"),
        )

        client.ensure_integration_test_scenario.assert_called_once_with(
            name="fbc-openshift-4-21-ec-fbc-ocp-art-stage",
            application_name="fbc-openshift-4-21",
            policy_configuration="rhtap-releng-tenant/fbc-ocp-art-stage",
        )

    async def test_its_name_derived_from_base_image_policy(self):
        client = self._make_client_with_ec_result(is_success=True)

        await KonfluxClient.verify_enterprise_contract(
            client,
            namespace="ns",
            application_name="openshift-4-21",
            component_name="comp",
            image_pullspec="quay.io/repo@sha256:abc",
            source_url="https://github.com/org/repo",
            commit_sha="abc",
            ec_policy="rhtap-releng-tenant/registry-ocp-art-base-prod",
            logger=logging.getLogger("test"),
        )

        client.ensure_integration_test_scenario.assert_called_once_with(
            name="openshift-4-21-ec-registry-ocp-art-base-prod",
            application_name="openshift-4-21",
            policy_configuration="rhtap-releng-tenant/registry-ocp-art-base-prod",
        )


class TestNewPipelinerunBuildArgs(IsolatedAsyncioTestCase):
    """Tests for build_args in _new_pipelinerun_for_image_build."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_build_args_set_on_params(self, mock_get_template):
        """Test that build_args are set as the build-args pipeline parameter."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(
                build_args=[
                    "RELEASE_FLAG=--release-image-url",
                    "RELEASE_VALUE=$(params.release-value)",
                    "MAJOR_MINOR_VERSION=$(params.major-minor-version)",
                    "ARCH=x86_64",
                ]
            ),
        )

        plr_params = result["spec"]["params"]
        param_dict = {p["name"]: p["value"] for p in plr_params}

        self.assertEqual(
            param_dict["build-args"],
            [
                "RELEASE_FLAG=--release-image-url",
                "RELEASE_VALUE=$(params.release-value)",
                "MAJOR_MINOR_VERSION=$(params.major-minor-version)",
                "ARCH=x86_64",
            ],
        )

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_build_args_none_is_noop(self, mock_get_template):
        """Test that None build_args leaves the default build-args param unchanged."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(build_args=None),
        )

        plr_params = result["spec"]["params"]
        param_dict = {p["name"]: p["value"] for p in plr_params}
        self.assertEqual(param_dict["build-args"], [])


class TestNewPipelinerunEnableSymlinkCheck(IsolatedAsyncioTestCase):
    """Tests for enable_symlink_check in _new_pipelinerun_for_image_build."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_enable_symlink_check_false_sets_pipeline_and_task_param(self, mock_get_template):
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(enable_symlink_check=False),
        )

        plr_params = result["spec"]["params"]
        param_dict = {p["name"]: p["value"] for p in plr_params}
        self.assertEqual(param_dict["enable-symlink-check"], "false")

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        clone_task = next(t for t in tasks if t["name"] == "clone-repository")
        task_param_dict = {p["name"]: p["value"] for p in clone_task["params"]}
        self.assertEqual(task_param_dict["enableSymlinkCheck"], "false")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_enable_symlink_check_none_is_noop(self, mock_get_template):
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(enable_symlink_check=None),
        )

        plr_params = result["spec"]["params"]
        param_dict = {p["name"]: p["value"] for p in plr_params}
        self.assertNotIn("enable-symlink-check", param_dict)

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        clone_task = next(t for t in tasks if t["name"] == "clone-repository")
        task_param_names = {p["name"] for p in clone_task["params"]}
        self.assertNotIn("enableSymlinkCheck", task_param_names)


class TestNewPipelinerunEnablePackageRegistryProxy(IsolatedAsyncioTestCase):
    """Tests for enable_package_registry_proxy in _new_pipelinerun_for_image_build."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_enable_package_registry_proxy_false_sets_param(self, mock_get_template):
        """Test that enable_package_registry_proxy=False sets enable-package-registry-proxy to 'false'."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(enable_package_registry_proxy=False),
        )

        plr_params = result["spec"]["params"]
        param_dict = {p["name"]: p["value"] for p in plr_params}
        self.assertEqual(param_dict["enable-package-registry-proxy"], "false")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_enable_package_registry_proxy_true_sets_param(self, mock_get_template):
        """Test that enable_package_registry_proxy=True sets enable-package-registry-proxy to 'true'."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(enable_package_registry_proxy=True),
        )

        plr_params = result["spec"]["params"]
        param_dict = {p["name"]: p["value"] for p in plr_params}
        self.assertEqual(param_dict["enable-package-registry-proxy"], "true")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_enable_package_registry_proxy_none_is_noop(self, mock_get_template):
        """Test that None enable_package_registry_proxy doesn't set the param (lets pipeline default apply)."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(enable_package_registry_proxy=None),
        )

        plr_params = result["spec"]["params"]
        param_dict = {p["name"]: p["value"] for p in plr_params}
        self.assertNotIn("enable-package-registry-proxy", param_dict)


class TestNewPipelinerunFetchTags(IsolatedAsyncioTestCase):
    """Tests for fetch_tags in _new_pipelinerun_for_image_build."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_fetch_tags_default_is_true(self, mock_get_template):
        """Test that fetchTags defaults to 'true' when fetch_tags is None."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(fetch_tags=None),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        clone_task = next(t for t in tasks if t["name"] == "clone-repository")
        task_param_dict = {p["name"]: p["value"] for p in clone_task["params"]}
        self.assertEqual(task_param_dict["fetchTags"], "true")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_fetch_tags_true(self, mock_get_template):
        """Test that fetchTags is 'true' when fetch_tags=True."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(fetch_tags=True),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        clone_task = next(t for t in tasks if t["name"] == "clone-repository")
        task_param_dict = {p["name"]: p["value"] for p in clone_task["params"]}
        self.assertEqual(task_param_dict["fetchTags"], "true")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_fetch_tags_false(self, mock_get_template):
        """Test that fetchTags is 'false' when fetch_tags=False."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(fetch_tags=False),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        clone_task = next(t for t in tasks if t["name"] == "clone-repository")
        task_param_dict = {p["name"]: p["value"] for p in clone_task["params"]}
        self.assertEqual(task_param_dict["fetchTags"], "false")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_fetch_tags_no_build_params_defaults_to_true(self, mock_get_template):
        """Test that fetchTags is 'true' when build_params is None."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=None,
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        clone_task = next(t for t in tasks if t["name"] == "clone-repository")
        task_param_dict = {p["name"]: p["value"] for p in clone_task["params"]}
        self.assertEqual(task_param_dict["fetchTags"], "true")


class TestNewPipelinerunAdditionalSecret(IsolatedAsyncioTestCase):
    """Tests for additional_secret in _new_pipelinerun_for_image_build."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_additional_secret_set_on_build_images_task(self, mock_get_template):
        """Test that additional_secret is set as ADDITIONAL_SECRET on the build-images task."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(additional_secret="ove-ui-image-pull-secret"),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        build_images_task = next(t for t in tasks if t["name"] == "build-images")
        task_param_dict = {p["name"]: p["value"] for p in build_images_task["params"]}

        self.assertEqual(task_param_dict["ADDITIONAL_SECRET"], "ove-ui-image-pull-secret")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_additional_secret_none_is_noop(self, mock_get_template):
        """Test that None additional_secret doesn't add ADDITIONAL_SECRET to the task."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(additional_secret=None),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        build_images_task = next(t for t in tasks if t["name"] == "build-images")
        task_param_names = {p["name"] for p in build_images_task["params"]}

        self.assertNotIn("ADDITIONAL_SECRET", task_param_names)


class TestNewPipelinerunPrivilegedNested(IsolatedAsyncioTestCase):
    """Tests for privileged_nested in _new_pipelinerun_for_image_build."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_privileged_nested_true_set_on_build_images_task(self, mock_get_template):
        """Test that privileged_nested=True sets PRIVILEGED_NESTED=true on the build-images task."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(privileged_nested=True),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        build_images_task = next(t for t in tasks if t["name"] == "build-images")
        task_param_dict = {p["name"]: p["value"] for p in build_images_task["params"]}

        self.assertEqual(task_param_dict["PRIVILEGED_NESTED"], "true")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_privileged_nested_none_is_noop(self, mock_get_template):
        """Test that None privileged_nested doesn't add PRIVILEGED_NESTED to the task."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(privileged_nested=None),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        build_images_task = next(t for t in tasks if t["name"] == "build-images")
        task_param_names = {p["name"] for p in build_images_task["params"]}

        self.assertNotIn("PRIVILEGED_NESTED", task_param_names)


class TestNewPipelinerunAllowCrossPlatformImages(IsolatedAsyncioTestCase):
    """Tests for allow_cross_platform_images in _new_pipelinerun_for_image_build."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_allow_cross_platform_images_true_set_on_build_images_task(self, mock_get_template):
        """allow_cross_platform_images=True sets ALLOW_CROSS_PLATFORM_IMAGES=true on the build-images task."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(allow_cross_platform_images=True),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        build_images_task = next(t for t in tasks if t["name"] == "build-images")
        task_param_dict = {p["name"]: p["value"] for p in build_images_task["params"]}

        self.assertEqual(task_param_dict["ALLOW_CROSS_PLATFORM_IMAGES"], "true")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_allow_cross_platform_images_none_is_noop(self, mock_get_template):
        """None allow_cross_platform_images does not add ALLOW_CROSS_PLATFORM_IMAGES to the task."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(allow_cross_platform_images=None),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        build_images_task = next(t for t in tasks if t["name"] == "build-images")
        task_param_names = {p["name"] for p in build_images_task["params"]}

        self.assertNotIn("ALLOW_CROSS_PLATFORM_IMAGES", task_param_names)


class TestNewPipelinerunBuildStepResources(IsolatedAsyncioTestCase):
    """Tests for build_step_resources in _new_pipelinerun_for_image_build."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_build_step_resources_set_on_build_step(self, mock_get_template):
        """Test that build_step_resources are applied to the build step."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(build_step_resources={"memory": "8Gi"}),
        )

        task_run_specs = result["spec"]["taskRunSpecs"]
        build_images_spec = next(s for s in task_run_specs if s["pipelineTaskName"] == "build-images")
        build_step = next(s for s in build_images_spec["stepSpecs"] if s["name"] == "build")
        self.assertEqual(build_step["computeResources"]["requests"]["memory"], "8Gi")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_build_step_resources_none_no_build_step(self, mock_get_template):
        """Test that None build_step_resources doesn't add a build stepSpec (SBOM steps still present)."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(build_step_resources=None),
        )

        task_run_specs = result["spec"]["taskRunSpecs"]
        build_images_spec = next(s for s in task_run_specs if s["pipelineTaskName"] == "build-images")
        step_names = {s["name"] for s in build_images_spec["stepSpecs"]}
        self.assertNotIn("build", step_names, "Expected no build stepSpec when build_step_resources is None")
        # SBOM steps should still be present with default memory
        self.assertIn("prepare-sboms", step_names)
        self.assertIn("upload-sbom", step_names)


class TestNewPipelinerunWorkspaceStorage(IsolatedAsyncioTestCase):
    """Tests for workspace_storage volumeClaimTemplate injection."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_workspace_storage_adds_volume_claim(self, mock_get_template):
        """Test that workspace_storage injects a volumeClaimTemplate into the PLR."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(workspace_storage="100Gi"),
        )

        pipeline_workspaces = result["spec"]["pipelineSpec"].get("workspaces", [])
        ws_entry = next((ws for ws in pipeline_workspaces if ws["name"] == "workspace"), None)
        self.assertIsNotNone(ws_entry)
        self.assertTrue(ws_entry.get("optional"))

        plr_workspaces = result["spec"].get("workspaces", [])
        plr_ws = next((ws for ws in plr_workspaces if ws["name"] == "workspace"), None)
        self.assertIsNotNone(plr_ws)
        self.assertIn("volumeClaimTemplate", plr_ws)
        self.assertEqual(
            plr_ws["volumeClaimTemplate"]["spec"]["resources"]["requests"]["storage"],
            "100Gi",
        )

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_no_workspace_storage_no_volume_claim(self, mock_get_template):
        """Test that without workspace_storage, no volumeClaimTemplate is injected."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(),
        )

        plr_workspaces = result["spec"].get("workspaces", [])
        ws_entry = next((ws for ws in plr_workspaces if ws.get("name") == "workspace"), None)
        self.assertIsNone(ws_entry)


class TestNewPipelinerunEphemeralStorage(IsolatedAsyncioTestCase):
    """Tests for ephemeral-storage in build_step_resources propagating to post-build steps."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_ephemeral_storage_propagates_to_post_build_steps(self, mock_get_template):
        """Test that ephemeral-storage in build_step_resources adds 1Gi to post-build steps."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(build_step_resources={"memory": "8Gi", "ephemeral-storage": "250Gi"}),
        )

        task_run_specs = result["spec"]["taskRunSpecs"]
        build_images_spec = next(s for s in task_run_specs if s["pipelineTaskName"] == "build-images")
        step_specs = {s["name"]: s for s in build_images_spec["stepSpecs"]}

        self.assertEqual(step_specs["build"]["computeResources"]["requests"]["ephemeral-storage"], "250Gi")
        for step_name in ("prepare-sboms", "upload-sbom"):
            self.assertIn(step_name, step_specs, f"Missing stepSpec for {step_name}")
            self.assertEqual(
                step_specs[step_name]["computeResources"]["requests"]["ephemeral-storage"],
                "1Gi",
                f"Wrong ephemeral-storage for {step_name}",
            )
        self.assertNotIn("sbom-syft-generate", step_specs)
        self.assertNotIn("push", step_specs)

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_no_ephemeral_storage_sbom_steps_have_memory_only(self, mock_get_template):
        """Test that without ephemeral-storage, SBOM steps get default memory but no ephemeral-storage."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(build_step_resources={"memory": "8Gi"}),
        )

        task_run_specs = result["spec"]["taskRunSpecs"]
        build_images_spec = next(s for s in task_run_specs if s["pipelineTaskName"] == "build-images")
        step_specs = {s["name"]: s for s in build_images_spec["stepSpecs"]}
        self.assertIn("build", step_specs)
        self.assertNotIn("sbom-syft-generate", step_specs)
        self.assertNotIn("push", step_specs)
        # SBOM steps always present with default memory
        for step_name in ("prepare-sboms", "upload-sbom"):
            self.assertIn(step_name, step_specs)
            self.assertEqual(step_specs[step_name]["computeResources"]["requests"]["memory"], "8Gi")
            self.assertNotIn("ephemeral-storage", step_specs[step_name]["computeResources"]["requests"])


class TestNewPipelinerunSbomStepResources(IsolatedAsyncioTestCase):
    """Tests for SBOM step resource overrides in _new_pipelinerun_for_image_build."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_default_memory_applied_without_sbom_step_resources(self, mock_get_template):
        """Test that default 8Gi memory is applied to SBOM steps when no sbom_step_resources is set."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(),
        )

        task_run_specs = result["spec"]["taskRunSpecs"]
        build_images_spec = next(s for s in task_run_specs if s["pipelineTaskName"] == "build-images")
        step_specs = {s["name"]: s for s in build_images_spec["stepSpecs"]}
        for step_name in ("prepare-sboms", "upload-sbom"):
            self.assertIn(step_name, step_specs, f"Missing stepSpec for {step_name}")
            resources = step_specs[step_name]["computeResources"]
            self.assertEqual(resources["requests"]["memory"], "8Gi")
            self.assertEqual(resources["limits"]["memory"], "8Gi")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_custom_sbom_step_resources_override_defaults(self, mock_get_template):
        """Test that sbom_step_resources from ocp-build-data override the default memory."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(sbom_step_resources={"memory": "16Gi", "cpu": "2"}),
        )

        task_run_specs = result["spec"]["taskRunSpecs"]
        build_images_spec = next(s for s in task_run_specs if s["pipelineTaskName"] == "build-images")
        step_specs = {s["name"]: s for s in build_images_spec["stepSpecs"]}
        for step_name in ("prepare-sboms", "upload-sbom"):
            resources = step_specs[step_name]["computeResources"]
            self.assertEqual(resources["requests"]["memory"], "16Gi", f"Custom memory not applied to {step_name}")
            self.assertEqual(resources["limits"]["memory"], "16Gi")
            self.assertEqual(resources["requests"]["cpu"], "2", f"Custom cpu not applied to {step_name}")
            self.assertEqual(resources["limits"]["cpu"], "2")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_ephemeral_storage_combined_with_sbom_defaults(self, mock_get_template):
        """Test that ephemeral-storage from build_step_resources is combined with SBOM default memory."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(build_step_resources={"ephemeral-storage": "250Gi"}),
        )

        task_run_specs = result["spec"]["taskRunSpecs"]
        build_images_spec = next(s for s in task_run_specs if s["pipelineTaskName"] == "build-images")
        step_specs = {s["name"]: s for s in build_images_spec["stepSpecs"]}
        for step_name in ("prepare-sboms", "upload-sbom"):
            resources = step_specs[step_name]["computeResources"]
            self.assertEqual(resources["requests"]["memory"], "8Gi", f"Default memory missing for {step_name}")
            self.assertEqual(
                resources["requests"]["ephemeral-storage"],
                "1Gi",
                f"Ephemeral-storage missing for {step_name}",
            )

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_sbom_step_resources_override_ephemeral_storage(self, mock_get_template):
        """Test that sbom_step_resources can override the 1Gi ephemeral-storage default."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(
                build_step_resources={"ephemeral-storage": "250Gi"},
                sbom_step_resources={"memory": "12Gi", "ephemeral-storage": "5Gi"},
            ),
        )

        task_run_specs = result["spec"]["taskRunSpecs"]
        build_images_spec = next(s for s in task_run_specs if s["pipelineTaskName"] == "build-images")
        step_specs = {s["name"]: s for s in build_images_spec["stepSpecs"]}
        for step_name in ("prepare-sboms", "upload-sbom"):
            resources = step_specs[step_name]["computeResources"]
            self.assertEqual(resources["requests"]["memory"], "12Gi")
            self.assertEqual(resources["requests"]["ephemeral-storage"], "5Gi")


class TestSkipTasks(IsolatedAsyncioTestCase):
    """Tests for the generic skip_tasks mechanism in _new_pipelinerun_for_image_build."""

    MINIMAL_TEMPLATE = jinja2.Template(
        json.dumps(
            {
                "metadata": {
                    "name": "test-plr",
                    "namespace": "test-ns",
                    "annotations": {
                        "pipelinesascode.tekton.dev/on-cel-expression": "dummy",
                        "build.appstudio.openshift.io/repo": "",
                    },
                    "labels": {
                        "appstudio.openshift.io/application": "test-app",
                        "appstudio.openshift.io/component": "test-comp",
                    },
                },
                "spec": {
                    "params": [],
                    "timeouts": {},
                    "taskRunTemplate": {"serviceAccountName": "default"},
                    "pipelineSpec": {
                        "tasks": [
                            {
                                "name": "clone-repository",
                                "params": [{"name": "refspec", "value": ""}, {"name": "fetchTags", "value": "false"}],
                            },
                            {"name": "build-images", "params": [{"name": "SBOM_TYPE", "value": ""}]},
                            {"name": "clair-scan", "params": []},
                            {"name": "sast-snyk-check", "params": []},
                            {"name": "sast-unicode-check", "params": []},
                            {"name": "sast-shell-check", "params": []},
                            {"name": "apply-tags", "params": [{"name": "ADDITIONAL_TAGS", "value": []}]},
                            {"name": "fbc-fips-check-oci-ta", "params": []},
                        ],
                    },
                },
            }
        )
    )

    def _make_client(self):
        client = MagicMock(spec=KonfluxClient)
        client._logger = logging.getLogger("test")
        client.dry_run = False

        async def fake_get_template(url):
            return self.MINIMAL_TEMPLATE

        client._get_pipelinerun_template = fake_get_template
        return client

    async def _build_plr(self, **kwargs):
        """Helper to call _new_pipelinerun_for_image_build with minimal defaults."""
        defaults = dict(
            generate_name="test-",
            namespace="ns",
            application_name="app",
            component_name="comp",
            git_url="https://github.com/org/repo",
            commit_sha="abc123",
            target_branch="main",
            output_image="quay.io/test:latest",
            build_platforms=["linux/x86_64"],
        )
        defaults.update(kwargs)
        client = self._make_client()
        return await KonfluxClient._new_pipelinerun_for_image_build(client, **defaults)

    async def test_skip_tasks_removes_named_tasks(self):
        result = await self._build_plr(build_params=ImageBuildParams(skip_tasks=["clair-scan"]))
        task_names = [t["name"] for t in result["spec"]["pipelineSpec"]["tasks"]]
        self.assertNotIn("clair-scan", task_names)
        self.assertIn("build-images", task_names)
        self.assertIn("sast-snyk-check", task_names)

    async def test_skip_tasks_multiple(self):
        result = await self._build_plr(build_params=ImageBuildParams(skip_tasks=["clair-scan", "sast-snyk-check"]))
        task_names = [t["name"] for t in result["spec"]["pipelineSpec"]["tasks"]]
        self.assertNotIn("clair-scan", task_names)
        self.assertNotIn("sast-snyk-check", task_names)
        self.assertIn("build-images", task_names)

    async def test_legacy_sast_false_still_removes_tasks(self):
        result = await self._build_plr(build_params=ImageBuildParams(sast=False))
        task_names = [t["name"] for t in result["spec"]["pipelineSpec"]["tasks"]]
        self.assertNotIn("sast-unicode-check", task_names)
        self.assertNotIn("sast-shell-check", task_names)
        self.assertIn("clair-scan", task_names)
        self.assertNotIn("sast-unicode-check", [s["pipelineTaskName"] for s in result["spec"]["taskRunSpecs"]])

    async def test_legacy_skip_fips_check_still_removes_task(self):
        result = await self._build_plr(build_params=ImageBuildParams(skip_fips_check=True))
        task_names = [t["name"] for t in result["spec"]["pipelineSpec"]["tasks"]]
        self.assertNotIn("fbc-fips-check-oci-ta", task_names)
        self.assertIn("clair-scan", task_names)

    async def test_skip_tasks_combined_with_legacy_flags(self):
        result = await self._build_plr(
            build_params=ImageBuildParams(
                skip_tasks=["clair-scan"],
                sast=False,
                skip_fips_check=True,
            )
        )
        task_names = [t["name"] for t in result["spec"]["pipelineSpec"]["tasks"]]
        self.assertNotIn("clair-scan", task_names)
        self.assertNotIn("sast-unicode-check", task_names)
        self.assertNotIn("sast-shell-check", task_names)
        self.assertNotIn("fbc-fips-check-oci-ta", task_names)
        self.assertIn("build-images", task_names)
        self.assertIn("clone-repository", task_names)

    async def test_skip_tasks_unknown_name_is_silently_ignored(self):
        result = await self._build_plr(build_params=ImageBuildParams(skip_tasks=["nonexistent-task"]))
        task_names = [t["name"] for t in result["spec"]["pipelineSpec"]["tasks"]]
        self.assertEqual(len(task_names), 8)


class TestNewPipelinerunPrefetchMode(IsolatedAsyncioTestCase):
    """Tests for prefetch_mode in _new_pipelinerun_for_image_build."""

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_prefetch_mode_permissive_sets_mode_param(self, mock_get_template):
        """Test that prefetch_mode='permissive' sets mode on the prefetch-dependencies task."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(prefetch_mode="permissive"),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        prefetch_task = next(t for t in tasks if t["name"] == "prefetch-dependencies")
        task_param_dict = {p["name"]: p["value"] for p in prefetch_task["params"]}

        self.assertEqual(task_param_dict["mode"], "permissive")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_prefetch_mode_strict_sets_mode_param(self, mock_get_template):
        """Test that prefetch_mode='strict' sets mode on the prefetch-dependencies task."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(prefetch_mode="strict"),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        prefetch_task = next(t for t in tasks if t["name"] == "prefetch-dependencies")
        task_param_dict = {p["name"]: p["value"] for p in prefetch_task["params"]}

        self.assertEqual(task_param_dict["mode"], "strict")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_prefetch_mode_none_is_noop(self, mock_get_template):
        """Test that None prefetch_mode doesn't add mode to the prefetch-dependencies task."""
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS,
            build_params=ImageBuildParams(prefetch_mode=None),
        )

        tasks = result["spec"]["pipelineSpec"]["tasks"]
        prefetch_task = next(t for t in tasks if t["name"] == "prefetch-dependencies")
        task_param_names = {p["name"] for p in prefetch_task["params"]}

        self.assertNotIn("mode", task_param_names)


def _make_existing_component(
    application="test-app",
    component_name="test-component",
    image_repo="quay.io/test/image",
    source_url="https://github.com/org/repo",
    revision="main",
    extra_annotations=None,
):
    """Build a mock ResourceInstance for an existing component."""
    annotations = {}
    if extra_annotations:
        annotations.update(extra_annotations)
    d = {
        "metadata": {"name": "test-component", "annotations": annotations},
        "spec": {
            "application": application,
            "componentName": component_name,
            "containerImage": image_repo,
            "source": {"git": {"url": source_url, "revision": revision}},
        },
    }
    mock = MagicMock()
    mock.to_dict.return_value = d
    return mock


class TestComponentMatches(TestCase):
    def test_returns_true_for_matching_resource(self):
        existing = _make_existing_component()
        self.assertTrue(
            KonfluxClient._component_matches(
                existing,
                application="test-app",
                component_name="test-component",
                image_repo="quay.io/test/image",
                source_url="https://github.com/org/repo",
                revision="main",
            )
        )

    def test_returns_false_for_different_application(self):
        existing = _make_existing_component(application="other-app")
        self.assertFalse(
            KonfluxClient._component_matches(
                existing,
                application="test-app",
                component_name="test-component",
                image_repo="quay.io/test/image",
                source_url="https://github.com/org/repo",
                revision="main",
            )
        )

    def test_returns_true_even_with_extended_annotations(self):
        # Konflux controllers may extend annotations (e.g. status with extra fields).
        # Annotation differences must not cause a mismatch on spec-correct components.
        existing = _make_existing_component(
            extra_annotations={
                "build.appstudio.openshift.io/status": '{"pac":{"state":"disabled"},"extra":"data"}',
                "mintmaker.appstudio.redhat.com/disabled": "false",
            }
        )
        self.assertTrue(
            KonfluxClient._component_matches(
                existing,
                application="test-app",
                component_name="test-component",
                image_repo="quay.io/test/image",
                source_url="https://github.com/org/repo",
                revision="main",
            )
        )

    def test_skips_optional_fields_when_none(self):
        existing = _make_existing_component()
        # image_repo, source_url, revision all None — should be ignored in comparison
        self.assertTrue(
            KonfluxClient._component_matches(
                existing,
                application="test-app",
                component_name="test-component",
                image_repo=None,
                source_url=None,
                revision=None,
            )
        )

    def test_returns_false_for_different_revision(self):
        existing = _make_existing_component(revision="old-sha")
        self.assertFalse(
            KonfluxClient._component_matches(
                existing,
                application="test-app",
                component_name="test-component",
                image_repo="quay.io/test/image",
                source_url="https://github.com/org/repo",
                revision="new-sha",
            )
        )


class TestEnsureComponent(IsolatedAsyncioTestCase):
    async def test_skips_update_when_component_matches(self):
        client = MagicMock(spec=KonfluxClient)
        existing = _make_existing_component()
        client.get_component = AsyncMock(return_value=existing)
        client._component_matches = KonfluxClient._component_matches
        client._create_or_replace = AsyncMock()

        result = await KonfluxClient.ensure_component(
            client,
            name="test-component",
            application="test-app",
            component_name="test-component",
            image_repo="quay.io/test/image",
            source_url="https://github.com/org/repo",
            revision="main",
        )

        client._create_or_replace.assert_not_called()
        self.assertIs(result, existing)

    async def test_updates_when_component_differs(self):
        client = MagicMock(spec=KonfluxClient)
        existing = _make_existing_component(revision="old-sha")
        client.get_component = AsyncMock(return_value=existing)
        client._component_matches = KonfluxClient._component_matches
        client._new_component = KonfluxClient._new_component
        new_resource = MagicMock()
        client._create_or_replace = AsyncMock(return_value=new_resource)

        result = await KonfluxClient.ensure_component(
            client,
            name="test-component",
            application="test-app",
            component_name="test-component",
            image_repo="quay.io/test/image",
            source_url="https://github.com/org/repo",
            revision="new-sha",
        )

        client._create_or_replace.assert_called_once()
        self.assertIs(result, new_resource)

    async def test_creates_when_component_not_found(self):
        client = MagicMock(spec=KonfluxClient)
        client.get_component = AsyncMock(return_value=None)
        client._new_component = KonfluxClient._new_component
        new_resource = MagicMock()
        client._create_or_replace = AsyncMock(return_value=new_resource)

        result = await KonfluxClient.ensure_component(
            client,
            name="test-component",
            application="test-app",
            component_name="test-component",
            image_repo="quay.io/test/image",
            source_url="https://github.com/org/repo",
            revision="main",
        )

        client._create_or_replace.assert_called_once()
        self.assertIs(result, new_resource)

    async def test_deletes_and_recreates_when_source_url_changes(self):
        client = MagicMock(spec=KonfluxClient)
        existing = _make_existing_component(source_url="https://github.com/org/old-repo")
        # Add namespace to the existing component metadata for the delete call
        existing.to_dict.return_value["metadata"]["namespace"] = "test-ns"
        # 1st call: initial lookup returns the existing component.
        # 2nd call: wait-loop poll — component still present (finalizer).
        # 3rd call: wait-loop poll — component gone.
        client.get_component = AsyncMock(side_effect=[existing, existing, None])
        client._component_matches = KonfluxClient._component_matches
        client._new_component = KonfluxClient._new_component
        client.default_namespace = "test-ns"
        client.dry_run = False
        client._logger = logging.getLogger("test")
        client._delete = AsyncMock()
        new_resource = MagicMock()
        client._create_or_replace = AsyncMock(return_value=new_resource)

        with patch("asyncio.sleep", new_callable=AsyncMock):
            result = await KonfluxClient.ensure_component(
                client,
                name="test-component",
                application="test-app",
                component_name="test-component",
                image_repo="quay.io/test/image",
                source_url="https://github.com/org/new-repo",
                revision="main",
            )

        client._delete.assert_called_once_with(
            "appstudio.redhat.com/v1alpha1", "Component", "test-component", "test-ns"
        )
        # 3 get_component calls: initial lookup + 2 wait-loop polls
        self.assertEqual(client.get_component.call_count, 3)
        client._create_or_replace.assert_called_once()
        self.assertIs(result, new_resource)


def _mintmaker_resource(name, application, url, revision, namespace="test-ns", component_name=None):
    data = {
        "metadata": {"name": name, "namespace": namespace, "annotations": {}},
        "spec": {
            "application": application,
            "componentName": component_name or name,
            "source": {"git": {"url": url, "revision": revision}},
        },
    }
    mock = MagicMock()
    mock.to_dict.return_value = data
    return mock


class TestMintMakerComponent(IsolatedAsyncioTestCase):
    def test_build_component_keeps_mintmaker_disabled(self):
        manifest = KonfluxClient._new_component(
            name="app-image",
            application="app",
            component_name="app-image",
            image_repo="quay.io/test/image",
            source_url="https://github.com/openshift-priv/repo",
            revision="art-group-assembly-test-dgk-image",
        )
        annotations = manifest["metadata"]["annotations"]
        self.assertEqual(annotations["mintmaker.appstudio.redhat.com/disabled"], "true")
        self.assertIn("build.appstudio.openshift.io/pipeline", annotations)
        self.assertEqual(manifest["spec"]["containerImage"], "quay.io/test/image")
        self.assertEqual(manifest["spec"]["source"]["git"]["url"], "https://github.com/openshift-priv/repo")

    def test_mintmaker_manifest_omits_build_fields(self):
        manifest = KonfluxClient._new_mintmaker_component(
            name="mintmaker-app-image",
            application="mintmaker-app",
            source_url="https://github.com/openshift/repo",
            revision="release-4.18",
        )
        annotations = manifest["metadata"]["annotations"]
        self.assertEqual(annotations, {"build.appstudio.openshift.io/status": '{"pac":{"state":"disabled"}}'})
        self.assertNotIn("mintmaker.appstudio.redhat.com/disabled", annotations)
        self.assertNotIn("build.appstudio.openshift.io/pipeline", annotations)
        self.assertNotIn("containerImage", manifest["spec"])
        self.assertNotIn("releasePlan", manifest["spec"])
        self.assertEqual(manifest["spec"]["application"], "mintmaker-app")
        self.assertEqual(manifest["spec"]["source"]["git"]["revision"], "release-4.18")

    async def test_reuses_matching_component(self):
        client = MagicMock(spec=KonfluxClient)
        existing = _mintmaker_resource(
            "mintmaker-app-image",
            "mintmaker-app",
            "https://github.com/openshift/repo.git",
            "release-4.18",
        )
        client.get_component = AsyncMock(return_value=existing)
        client._create_or_replace = AsyncMock()
        client._delete = AsyncMock()
        client.default_namespace = "test-ns"
        client.dry_run = False
        client._logger = logging.getLogger("test")

        first = await KonfluxClient.ensure_mintmaker_component(
            client,
            name="mintmaker-app-image",
            application="mintmaker-app",
            source_url="https://github.com/openshift/repo",
            revision="release-4.18",
        )
        second = await KonfluxClient.ensure_mintmaker_component(
            client,
            name="mintmaker-app-image",
            application="mintmaker-app",
            source_url="https://github.com/openshift/repo",
            revision="release-4.18",
        )

        client._create_or_replace.assert_not_called()
        client._delete.assert_not_called()
        self.assertIs(first, existing)
        self.assertIs(second, existing)

    async def test_creates_when_component_is_absent(self):
        client = MagicMock(spec=KonfluxClient)
        client.get_component = AsyncMock(return_value=None)
        client._new_mintmaker_component = KonfluxClient._new_mintmaker_component
        client.default_namespace = "test-ns"
        client._get = AsyncMock(return_value=None)
        created = MagicMock()
        client._create = AsyncMock(return_value=created)
        client._replace = AsyncMock()

        result = await KonfluxClient.ensure_mintmaker_component(
            client,
            name="mintmaker-app-image",
            application="mintmaker-app",
            source_url="https://github.com/openshift/repo",
            revision="release-4.18",
        )

        manifest = client._create.await_args.args[0]
        self.assertNotIn("containerImage", manifest["spec"])
        self.assertNotIn("mintmaker.appstudio.redhat.com/disabled", manifest["metadata"]["annotations"])
        self.assertEqual(manifest["spec"]["source"]["git"]["url"], "https://github.com/openshift/repo")
        client._replace.assert_not_called()
        self.assertIs(result, created)

    async def test_deletes_and_recreates_when_source_url_changes(self):
        client = MagicMock(spec=KonfluxClient)
        existing = _mintmaker_resource(
            "mintmaker-app-image",
            "mintmaker-app",
            "https://github.com/openshift/old",
            "release-4.18",
        )
        client.get_component = AsyncMock(side_effect=[existing, existing, None])
        client._new_mintmaker_component = KonfluxClient._new_mintmaker_component
        client.default_namespace = "test-ns"
        client.dry_run = False
        client._logger = logging.getLogger("test")
        client._delete = AsyncMock()
        client._get = AsyncMock(return_value=None)
        created = MagicMock()
        client._create = AsyncMock(return_value=created)
        client._replace = AsyncMock()

        with patch("asyncio.sleep", new_callable=AsyncMock):
            result = await KonfluxClient.ensure_mintmaker_component(
                client,
                name="mintmaker-app-image",
                application="mintmaker-app",
                source_url="https://github.com/openshift/new",
                revision="release-4.18",
            )

        client._delete.assert_called_once_with(
            "appstudio.redhat.com/v1alpha1", "Component", "mintmaker-app-image", "test-ns"
        )
        manifest = client._create.await_args.args[0]
        self.assertEqual(manifest["spec"]["source"]["git"]["url"], "https://github.com/openshift/new")
        client._replace.assert_not_called()
        self.assertIs(result, created)

    async def test_rejects_component_name_over_63_chars(self):
        client = MagicMock(spec=KonfluxClient)
        with self.assertRaises(ValueError) as ctx:
            await KonfluxClient.ensure_mintmaker_component(
                client,
                name="m" * 64,
                application="mintmaker-app",
                source_url="https://github.com/openshift/repo",
                revision="main",
            )
        self.assertIn("63-char limit", str(ctx.exception))

    async def test_rejects_name_owned_by_another_application(self):
        client = MagicMock(spec=KonfluxClient)
        existing = _mintmaker_resource(
            "mintmaker-app-image",
            "build-app",
            "https://github.com/openshift-priv/repo",
            "art-assembly",
        )
        client.get_component = AsyncMock(return_value=existing)
        client._delete = AsyncMock()
        client._create_or_replace = AsyncMock()
        client.default_namespace = "test-ns"
        client.dry_run = False
        client._logger = logging.getLogger("test")

        with self.assertRaises(ValueError) as ctx:
            await KonfluxClient.ensure_mintmaker_component(
                client,
                name="mintmaker-app-image",
                application="mintmaker-app",
                source_url="https://github.com/openshift/repo",
                revision="release-4.18",
            )

        self.assertIn("build-app", str(ctx.exception))
        client._delete.assert_not_called()
        client._create_or_replace.assert_not_called()

    async def test_recreates_after_a_matching_component_is_terminating(self):
        client = MagicMock(spec=KonfluxClient)
        existing = _mintmaker_resource(
            "mintmaker-app-image",
            "mintmaker-app",
            "https://github.com/openshift/repo",
            "release-4.18",
        )
        existing.to_dict.return_value["metadata"]["deletionTimestamp"] = "2026-01-01T00:00:00Z"
        client.get_component = AsyncMock(side_effect=[existing, None])
        client._new_mintmaker_component = KonfluxClient._new_mintmaker_component
        client.default_namespace = "test-ns"
        client.dry_run = False
        client._logger = logging.getLogger("test")
        client._delete = AsyncMock()
        client._get = AsyncMock(return_value=None)
        created = MagicMock()
        client._create = AsyncMock(return_value=created)
        client._replace = AsyncMock()

        with patch("asyncio.sleep", new_callable=AsyncMock):
            result = await KonfluxClient.ensure_mintmaker_component(
                client,
                name="mintmaker-app-image",
                application="mintmaker-app",
                source_url="https://github.com/openshift/repo",
                revision="release-4.18",
            )

        client._delete.assert_not_called()
        client._create.assert_awaited_once()
        client._replace.assert_not_called()
        self.assertIs(result, created)

    async def test_uses_component_created_by_another_process(self):
        from types import SimpleNamespace

        from kubernetes.dynamic.exceptions import ConflictError

        client = MagicMock(spec=KonfluxClient)
        winner = _mintmaker_resource(
            "mintmaker-app-image",
            "mintmaker-app",
            "https://github.com/openshift/repo",
            "release-4.18",
        )
        client.get_component = AsyncMock(side_effect=[None, winner])
        client._new_mintmaker_component = KonfluxClient._new_mintmaker_component
        client.default_namespace = "test-ns"
        client.dry_run = False
        client._logger = logging.getLogger("test")
        client._get = AsyncMock(return_value=None)
        client._create = AsyncMock(
            side_effect=ConflictError(
                SimpleNamespace(status=409, reason="Conflict", body="already exists", headers=None)
            )
        )
        client._replace = AsyncMock()

        result = await KonfluxClient.ensure_mintmaker_component(
            client,
            name="mintmaker-app-image",
            application="mintmaker-app",
            source_url="https://github.com/openshift/repo",
            revision="release-4.18",
        )

        client._create.assert_awaited_once()
        client._replace.assert_not_called()
        self.assertIs(result, winner)

    async def test_rejects_component_created_concurrently_for_another_application(self):
        client = MagicMock(spec=KonfluxClient)
        foreign = _mintmaker_resource(
            "mintmaker-app-image",
            "build-app",
            "https://github.com/openshift-priv/repo",
            "art-assembly",
        )
        client.get_component = AsyncMock(return_value=None)
        client._new_mintmaker_component = KonfluxClient._new_mintmaker_component
        client.default_namespace = "test-ns"
        client.dry_run = False
        client._logger = logging.getLogger("test")
        client._get = AsyncMock(return_value=foreign)
        client._create = AsyncMock()
        client._replace = AsyncMock()
        client._delete = AsyncMock()

        with self.assertRaises(ValueError) as ctx:
            await KonfluxClient.ensure_mintmaker_component(
                client,
                name="mintmaker-app-image",
                application="mintmaker-app",
                source_url="https://github.com/openshift/repo",
                revision="release-4.18",
            )

        self.assertIn("build-app", str(ctx.exception))
        client._create.assert_not_called()
        client._replace.assert_not_called()
        client._delete.assert_not_called()

    async def test_rejects_foreign_component_found_after_a_create_conflict(self):
        from types import SimpleNamespace

        from kubernetes.dynamic.exceptions import ConflictError

        client = MagicMock(spec=KonfluxClient)
        foreign = _mintmaker_resource(
            "mintmaker-app-image",
            "build-app",
            "https://github.com/openshift-priv/repo",
            "art-assembly",
        )
        client.get_component = AsyncMock(return_value=None)
        client._new_mintmaker_component = KonfluxClient._new_mintmaker_component
        client.default_namespace = "test-ns"
        client.dry_run = False
        client._logger = logging.getLogger("test")
        client._get = AsyncMock(side_effect=[None, foreign])
        client._create = AsyncMock(
            side_effect=ConflictError(
                SimpleNamespace(status=409, reason="Conflict", body="already exists", headers=None)
            )
        )
        client._replace = AsyncMock()
        client._delete = AsyncMock()

        with self.assertRaises(ValueError) as ctx:
            await KonfluxClient.ensure_mintmaker_component(
                client,
                name="mintmaker-app-image",
                application="mintmaker-app",
                source_url="https://github.com/openshift/repo",
                revision="release-4.18",
            )

        self.assertIn("build-app", str(ctx.exception))
        client._replace.assert_not_called()
        client._delete.assert_not_called()


def _reconcile_client(resources):
    client = MagicMock()
    client.default_namespace = "test-ns"
    client.dry_run = False
    client._logger = logging.getLogger("test")
    client.get_application = AsyncMock(return_value=MagicMock())
    client.ensure_application = AsyncMock()
    client.list_components = AsyncMock(return_value=resources)
    client._delete = AsyncMock()
    client.ensure_mintmaker_component = AsyncMock()
    return client


class TestReconcileMintMakerComponents(IsolatedAsyncioTestCase):
    async def test_deletes_component_no_configured_image_uses(self):
        application = "mintmaker-acm-5-1"
        keep = _mintmaker_resource(
            "mintmaker-acm-5-1-agent",
            application,
            "https://github.com/openshift/agent",
            "main",
        )
        orphan = _mintmaker_resource(
            "mintmaker-acm-5-1-removed",
            application,
            "https://github.com/openshift/removed",
            "main",
        )
        other_app = _mintmaker_resource(
            "acm-5-1-agent",
            "acm-5-1",
            "https://github.com/openshift-priv/agent",
            "art-assembly",
        )
        client = _reconcile_client([keep, orphan, other_app])

        await KonfluxClient.reconcile_mintmaker_components(
            client,
            application,
            [
                MintMakerComponentSpec(
                    source_url="https://github.com/openshift/agent",
                    revision="main",
                    candidate_names=("mintmaker-acm-5-1-agent",),
                )
            ],
        )

        client._delete.assert_awaited_once_with(
            "appstudio.redhat.com/v1alpha1", "Component", "mintmaker-acm-5-1-removed", "test-ns"
        )
        client.ensure_mintmaker_component.assert_awaited_once_with(
            name="mintmaker-acm-5-1-agent",
            application=application,
            source_url="https://github.com/openshift/agent",
            revision="main",
        )

    async def test_keeps_existing_name_for_shared_repository(self):
        application = "mintmaker-acm-5-1"
        existing = _mintmaker_resource(
            "mintmaker-acm-5-1-legacy",
            application,
            "https://github.com/openshift/operator.git",
            "release-4.18",
        )
        client = _reconcile_client([existing])

        await KonfluxClient.reconcile_mintmaker_components(
            client,
            application,
            [
                MintMakerComponentSpec(
                    source_url="https://github.com/openshift/operator",
                    revision="release-4.18",
                    candidate_names=("mintmaker-acm-5-1-operator", "mintmaker-acm-5-1-agent"),
                )
            ],
        )

        client._delete.assert_not_called()
        client.ensure_mintmaker_component.assert_awaited_once_with(
            name="mintmaker-acm-5-1-legacy",
            application=application,
            source_url="https://github.com/openshift/operator",
            revision="release-4.18",
        )

    async def test_deletes_duplicate_and_reuses_preferred_name(self):
        application = "mintmaker-acm-5-1"
        preferred = _mintmaker_resource(
            "mintmaker-acm-5-1-operator",
            application,
            "https://github.com/openshift/operator",
            "main",
        )
        duplicate = _mintmaker_resource(
            "mintmaker-acm-5-1-agent",
            application,
            "https://github.com/openshift/operator",
            "main",
        )
        client = _reconcile_client([preferred, duplicate])

        await KonfluxClient.reconcile_mintmaker_components(
            client,
            application,
            [
                MintMakerComponentSpec(
                    source_url="https://github.com/openshift/operator",
                    revision="main",
                    candidate_names=("mintmaker-acm-5-1-operator",),
                )
            ],
        )

        client._delete.assert_awaited_once_with(
            "appstudio.redhat.com/v1alpha1", "Component", "mintmaker-acm-5-1-agent", "test-ns"
        )
        self.assertEqual(
            client.ensure_mintmaker_component.await_args.kwargs["name"],
            "mintmaker-acm-5-1-operator",
        )

    async def test_absent_application_with_nothing_desired_does_not_list(self):
        client = _reconcile_client([])
        client.get_application = AsyncMock(return_value=None)

        await KonfluxClient.reconcile_mintmaker_components(client, "mintmaker-acm-5-1", [])

        client.list_components.assert_not_called()
        client._delete.assert_not_called()
        client.ensure_application.assert_not_called()

    async def test_disabling_every_image_deletes_remaining_components(self):
        application = "mintmaker-acm-5-1"
        leftover = _mintmaker_resource(
            "mintmaker-acm-5-1-operator",
            application,
            "https://github.com/openshift/operator",
            "main",
        )
        client = _reconcile_client([leftover])

        await KonfluxClient.reconcile_mintmaker_components(client, application, [])

        client._delete.assert_awaited_once()
        client.ensure_mintmaker_component.assert_not_called()
        client.ensure_application.assert_not_called()

    async def test_selects_another_candidate_when_the_name_belongs_to_another_application(self):
        application = "mintmaker-acm-5-1"
        foreign = _mintmaker_resource(
            "mintmaker-acm-5-1-operator",
            "acm-5-1",
            "https://github.com/openshift-priv/operator",
            "art-assembly",
        )
        client = _reconcile_client([foreign])

        await KonfluxClient.reconcile_mintmaker_components(
            client,
            application,
            [
                MintMakerComponentSpec(
                    source_url="https://github.com/openshift/operator",
                    revision="main",
                    candidate_names=("mintmaker-acm-5-1-operator", "mintmaker-acm-5-1-agent"),
                )
            ],
        )

        client._delete.assert_not_called()
        client.ensure_mintmaker_component.assert_awaited_once_with(
            name="mintmaker-acm-5-1-agent",
            application=application,
            source_url="https://github.com/openshift/operator",
            revision="main",
        )

    async def test_keeps_existing_component_when_no_new_name_fits(self):
        application = "mintmaker-acm-5-1"
        existing = _mintmaker_resource(
            "mintmaker-acm-5-1-short",
            application,
            "https://github.com/openshift/operator",
            "main",
        )
        client = _reconcile_client([existing])

        await KonfluxClient.reconcile_mintmaker_components(
            client,
            application,
            [
                MintMakerComponentSpec(
                    source_url="https://github.com/openshift/operator",
                    revision="main",
                    candidate_names=(),
                )
            ],
        )

        client._delete.assert_not_called()
        self.assertEqual(
            client.ensure_mintmaker_component.await_args.kwargs["name"],
            "mintmaker-acm-5-1-short",
        )

    async def test_raises_when_creation_needs_a_name_and_none_fits(self):
        client = _reconcile_client([])
        with self.assertRaises(ValueError) as ctx:
            await KonfluxClient.reconcile_mintmaker_components(
                client,
                "mintmaker-acm-5-1",
                [
                    MintMakerComponentSpec(
                        source_url="https://github.com/openshift/operator",
                        revision="main",
                        candidate_names=(),
                    )
                ],
            )
        self.assertIn("63-char limit", str(ctx.exception))
        client.ensure_mintmaker_component.assert_not_called()

    async def test_treats_missing_orphan_as_already_removed(self):
        from types import SimpleNamespace

        from kubernetes.dynamic.exceptions import NotFoundError

        application = "mintmaker-acm-5-1"
        leftover = _mintmaker_resource(
            "mintmaker-acm-5-1-removed",
            application,
            "https://github.com/openshift/removed",
            "main",
        )
        client = _reconcile_client([leftover])
        client._delete = AsyncMock(
            side_effect=NotFoundError(SimpleNamespace(status=404, reason="Not Found", body="not found", headers=None))
        )

        await KonfluxClient.reconcile_mintmaker_components(client, application, [])

        client._delete.assert_awaited_once()
        client.ensure_mintmaker_component.assert_not_called()


class TestScanMemoryOverrides(IsolatedAsyncioTestCase):
    """Tests for scanner step memory overrides in _new_pipelinerun_for_image_build."""

    _TEMPLATE_WITH_SCANS = jinja2.Template(
        """
apiVersion: tekton.dev/v1
kind: PipelineRun
metadata:
  name: test-plr
  namespace: test-ns
  annotations:
    build.appstudio.openshift.io/repo: "{{ source_url }}?rev={{ revision }}"
    pipelinesascode.tekton.dev/on-cel-expression: "true"
  labels:
    appstudio.openshift.io/application: test-app
    appstudio.openshift.io/component: test-component
spec:
  params:
  - name: output-image
    value: ""
  - name: skip-checks
    value: "false"
  - name: build-source-image
    value: "false"
  - name: build-platforms
    value: []
  - name: build-args
    value: []
  pipelineSpec:
    tasks:
    - name: build-images
      params:
      - name: IMAGE
        value: ""
    - name: apply-tags
      params:
      - name: ADDITIONAL_TAGS
        value: []
    - name: prefetch-dependencies
      params: []
    - name: clone-repository
      params: []
    - name: sast-unicode-check
      params: []
    - name: rpms-signature-scan
      params: []
  taskRunTemplate:
    serviceAccountName: default
  workspaces:
  - name: git-auth
    secret:
      secretName: "{{ git_auth_secret }}"
""",
        autoescape=True,
    )

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_rpms_signature_scan_gets_2gi_memory(self, mock_get_template):
        """Test that rpms-signature-scan task gets a 2Gi memory override when present in the pipeline."""
        client = _make_mock_client(mock_get_template)
        mock_get_template.return_value = self._TEMPLATE_WITH_SCANS

        result = await client._new_pipelinerun_for_image_build(**_COMMON_KWARGS)

        task_run_specs = result["spec"]["taskRunSpecs"]
        rpm_scan_spec = next(s for s in task_run_specs if s["pipelineTaskName"] == "rpms-signature-scan")
        self.assertIn("stepSpecs", rpm_scan_spec)
        step = next(s for s in rpm_scan_spec["stepSpecs"] if s["name"] == "rpms-signature-scan")
        self.assertEqual(step["computeResources"]["requests"]["memory"], "2Gi")
        self.assertEqual(step["computeResources"]["limits"]["memory"], "2Gi")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_no_rpms_signature_scan_override_when_task_absent(self, mock_get_template):
        """Test that no rpms-signature-scan override is added when the task is not in the pipeline."""
        # Use the default template which does NOT have rpms-signature-scan
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(**_COMMON_KWARGS)

        task_run_specs = result["spec"]["taskRunSpecs"]
        rpm_scan_specs = [s for s in task_run_specs if s["pipelineTaskName"] == "rpms-signature-scan"]
        self.assertEqual(len(rpm_scan_specs), 0, "Expected no rpms-signature-scan override when task is absent")

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_unicode_scan_gets_4gi_memory(self, mock_get_template):
        client = _make_mock_client(mock_get_template)
        mock_get_template.return_value = self._TEMPLATE_WITH_SCANS

        result = await client._new_pipelinerun_for_image_build(**_COMMON_KWARGS)

        task_spec = next(s for s in result["spec"]["taskRunSpecs"] if s["pipelineTaskName"] == "sast-unicode-check")
        self.assertEqual(
            task_spec["stepSpecs"],
            [
                {
                    "name": "sast-unicode-check",
                    "computeResources": {
                        "requests": {"cpu": "600m", "memory": "4Gi"},
                        "limits": {"memory": "4Gi"},
                    },
                }
            ],
        )

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_no_unicode_scan_override_when_task_absent(self, mock_get_template):
        client = _make_mock_client(mock_get_template)

        result = await client._new_pipelinerun_for_image_build(**_COMMON_KWARGS)

        self.assertNotIn("sast-unicode-check", [s["pipelineTaskName"] for s in result["spec"]["taskRunSpecs"]])

    @patch("doozerlib.backend.konflux_client.KonfluxClient._get_pipelinerun_template")
    async def test_no_unicode_scan_override_when_task_skipped(self, mock_get_template):
        client = _make_mock_client(mock_get_template)
        mock_get_template.return_value = self._TEMPLATE_WITH_SCANS

        result = await client._new_pipelinerun_for_image_build(
            **_COMMON_KWARGS, build_params=ImageBuildParams(skip_tasks=["sast-unicode-check"])
        )

        self.assertNotIn("sast-unicode-check", [s["pipelineTaskName"] for s in result["spec"]["taskRunSpecs"]])


class TestBuildPriorityLabel(IsolatedAsyncioTestCase):
    @patch.object(KonfluxClient, "_get_pipelinerun_template", new_callable=AsyncMock)
    async def test_sets_resolved_priority_class(self, mock_get_template):
        client = _make_mock_client(mock_get_template)
        for priority in ("2", "3", "4", "6"):
            with self.subTest(priority=priority):
                manifest = await client._new_pipelinerun_for_image_build(
                    **_COMMON_KWARGS, build_params=ImageBuildParams(build_priority=priority)
                )
                self.assertEqual(
                    manifest["metadata"]["labels"]["kueue.x-k8s.io/priority-class"],
                    f"build-priority-{priority}",
                )
