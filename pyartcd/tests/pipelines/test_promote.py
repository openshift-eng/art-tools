import asyncio
import hashlib
import json
import os
import tempfile
from pathlib import Path
from unittest import IsolatedAsyncioTestCase
from unittest.mock import ANY, AsyncMock, MagicMock, Mock, patch
from unittest.mock import call as mock_call

from artcommonlib.assembly import AssemblyTypes
from artcommonlib.exceptions import VerificationError
from artcommonlib.jira_config import JIRA_EMAIL, JIRA_SERVER_URL
from artcommonlib.model import Model
from pyartcd.pipelines.advisory_drop import drop_advisory
from pyartcd.pipelines.promote import PromotePipeline
from ruamel.yaml import YAML

from pyartcd import constants


class TestPromotePipeline(IsolatedAsyncioTestCase):
    FAKE_DEST_MANIFEST_LIST = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.docker.distribution.manifest.list.v2+json",
        "manifests": [
            {
                "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                "size": 1583,
                "digest": "fake:deadbeef-dest-multi-amd64",
                "platform": {
                    "architecture": "amd64",
                    "os": "linux",
                },
            },
            {
                "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                "size": 1583,
                "digest": "fake:deadbeef-dest-multi-ppc64le",
                "platform": {
                    "architecture": "ppc64le",
                    "os": "linux",
                },
            },
            {
                "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                "size": 1583,
                "digest": "fake:deadbeef-dest-multi-s390x",
                "platform": {
                    "architecture": "s390x",
                    "os": "linux",
                },
            },
            {
                "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                "size": 1583,
                "digest": "fake:deadbeef-dest-multi-aarch64",
                "platform": {
                    "architecture": "arm64",
                    "os": "linux",
                },
            },
        ],
    }
    FAKE_SOURCE_MANIFEST_LIST = {
        "schemaVersion": 2,
        "mediaType": "application/vnd.docker.distribution.manifest.list.v2+json",
        "manifests": [
            {
                "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                "size": 1583,
                "digest": "fake:deadbeef-source-multi-amd64",
                "platform": {
                    "architecture": "amd64",
                    "os": "linux",
                },
            },
            {
                "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                "size": 1583,
                "digest": "fake:deadbeef-source-multi-ppc64le",
                "platform": {
                    "architecture": "ppc64le",
                    "os": "linux",
                },
            },
            {
                "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                "size": 1583,
                "digest": "fake:deadbeef-source-multi-s390x",
                "platform": {
                    "architecture": "s390x",
                    "os": "linux",
                },
            },
            {
                "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                "size": 1583,
                "digest": "fake:deadbeef-source-multi-arm64",
                "platform": {
                    "architecture": "arm64",
                    "os": "linux",
                },
            },
        ],
    }

    _ENV_KEYS = [
        "GITHUB_TOKEN",
        "JIRA_TOKEN",
        "QUAY_PASSWORD",
        "QUAY_AUTH_FILE",
        "SIGNING_CERT",
        "SIGNING_KEY",
        "REDIS_SERVER_PASSWORD",
        "JENKINS_SERVICE_ACCOUNT",
        "JENKINS_SERVICE_ACCOUNT_TOKEN",
        "AWS_SHARED_CREDENTIALS_FILE",
        "CLOUDFLARE_ENDPOINT",
        "ART_CLUSTER_ART_CD_PIPELINE_KUBECONFIG",
    ]

    def setUp(self) -> None:
        """Set up deterministic promotion state and isolate external services."""
        self._saved_env = {k: os.environ.get(k) for k in self._ENV_KEYS}
        os.environ.update(
            {
                "GITHUB_TOKEN": "fake-github-token",
                "JIRA_TOKEN": "fake-jira-token",
                "QUAY_PASSWORD": "fake-quay-password",
                "QUAY_AUTH_FILE": "/fake/quay-auth.json",
                "SIGNING_CERT": "/path/to/signing.crt",
                "SIGNING_KEY": "/path/to/signing.key",
                "REDIS_SERVER_PASSWORD": "fake-redis-server-password",
                "JENKINS_SERVICE_ACCOUNT": "fake-jenkins-service-account",
                "JENKINS_SERVICE_ACCOUNT_TOKEN": "fake-jenkins-service-account-token",
                "AWS_SHARED_CREDENTIALS_FILE": "/path/to/credentials/file",
                "CLOUDFLARE_ENDPOINT": "fake-cloudflare-endpoint",
                "ART_CLUSTER_ART_CD_PIPELINE_KUBECONFIG": "/path/to/kube/config",
            }
        )
        # GroupRuntime.create() calls util.load_group_config via pyartcd.runtime,
        # which is a different reference than pyartcd.pipelines.promote.util.
        # Patch it here so PromotePipeline.create() doesn't hit real ocp-build-data.
        self._runtime_load_group_config_patcher = patch(
            "pyartcd.runtime.util.load_group_config",
            new_callable=AsyncMock,
            return_value={},
        )
        self._runtime_load_group_config_patcher.start()
        self._installer_trigger_patcher = patch(
            "pyartcd.pipelines.promote.trigger_installer_build", new_callable=AsyncMock
        )
        self.installer_trigger = self._installer_trigger_patcher.start()

    def tearDown(self) -> None:
        """Restore the environment and external service patches."""
        self._installer_trigger_patcher.stop()
        self._runtime_load_group_config_patcher.stop()
        for key, value in self._saved_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    async def test_promote_homogeneous_payloads_in_parallel(self):
        pipeline = PromotePipeline(
            MagicMock(config={}, working_dir=Path("/path/to/working"), dry_run=False),
            group="openshift-4.22",
            assembly="4.22.1",
            signing_env="prod",
        )
        first_started = asyncio.Event()
        second_finished = asyncio.Event()
        completed = []
        release_infos = {"x86_64": {"digest": "fake:amd64"}, "aarch64": {"digest": "fake:arm64"}}

        async def promote_arch(assembly_type, release_name, arch, previous_list, next_list, metadata, tag_stable):
            if arch == "x86_64":
                first_started.set()
                await asyncio.wait_for(second_finished.wait(), timeout=1)
            else:
                await asyncio.wait_for(first_started.wait(), timeout=1)
                second_finished.set()
            completed.append(arch)
            return release_infos[arch]

        pipeline._promote_arch = AsyncMock(side_effect=promote_arch)
        result = await pipeline._promote_homogeneous_payloads(
            AssemblyTypes.STANDARD, "4.22.1", ["x86_64", "aarch64"], ["4.22.0"], [], {}, tag_stable=True
        )

        self.assertEqual(completed, ["aarch64", "x86_64"])
        self.assertEqual(result, release_infos)
        for arch in release_infos:
            pipeline._promote_arch.assert_any_await(
                AssemblyTypes.STANDARD, "4.22.1", arch, ["4.22.0"], [], {}, tag_stable=True
            )

    async def test_promote_homogeneous_payloads_cleans_up_siblings_on_failure(self):
        pipeline = PromotePipeline(
            MagicMock(config={}, working_dir=Path("/path/to/working"), dry_run=False),
            group="openshift-4.22",
            assembly="4.22.1",
            signing_env="prod",
        )
        sibling_started = asyncio.Event()
        sibling_cleaned_up = asyncio.Event()
        failure = ValueError("Image stream is not found")
        promotions = []

        async def promote_arch(assembly_type, release_name, arch, previous_list, next_list, metadata, tag_stable):
            promotions.append(asyncio.current_task())
            if arch == "x86_64":
                await sibling_started.wait()
                raise failure
            sibling_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                sibling_cleaned_up.set()

        pipeline._promote_arch = AsyncMock(side_effect=promote_arch)
        with self.assertRaises(ValueError) as raised:
            await asyncio.wait_for(
                pipeline._promote_homogeneous_payloads(
                    AssemblyTypes.STANDARD, "4.22.1", ["x86_64", "aarch64"], [], [], {}, tag_stable=True
                ),
                timeout=1,
            )

        self.assertIs(raised.exception, failure)
        self.assertTrue(sibling_cleaned_up.is_set())
        self.assertTrue(all(task.done() for task in promotions))
        self.assertTrue(promotions[1].cancelled())

    async def test_promote_homogeneous_payloads_cleans_up_on_cancellation(self):
        pipeline = PromotePipeline(
            MagicMock(config={}, working_dir=Path("/path/to/working"), dry_run=False),
            group="openshift-4.22",
            assembly="4.22.1",
            signing_env="prod",
        )
        started = {arch: asyncio.Event() for arch in ["x86_64", "aarch64"]}
        cleaned_up = []

        async def promote_arch(assembly_type, release_name, arch, previous_list, next_list, metadata, tag_stable):
            started[arch].set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                cleaned_up.append(arch)

        pipeline._promote_arch = AsyncMock(side_effect=promote_arch)
        promotion = asyncio.create_task(
            pipeline._promote_homogeneous_payloads(
                AssemblyTypes.STANDARD, "4.22.1", list(started), [], [], {}, tag_stable=True
            )
        )
        for event in started.values():
            await asyncio.wait_for(event.wait(), timeout=1)
        promotion.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(promotion, timeout=1)

        self.assertCountEqual(cleaned_up, started)

    @patch("pyartcd.pipelines.promote.GroupRuntime.create")
    async def test_custom_build_data_refs_are_rejected_before_loading_build_data(self, group_runtime):
        for dry_run in (False, True):
            for ref in (
                "auto-gen-assembly-openshift-4.22-4.22.1",
                "refs/heads/custom",
                "refs/heads/refs/heads/openshift-4.22",
                "release-tag",
                "a" * 40,
            ):
                for source in ("argument", "group"):
                    with self.subTest(dry_run=dry_run, ref=ref, source=source):
                        runtime = MagicMock(config={}, working_dir=Path("/path/to/working"), dry_run=dry_run)
                        with self.assertRaisesRegex(ValueError, "Merge the assembly definition into 'openshift-4.22'"):
                            await PromotePipeline.create(
                                runtime,
                                group=f"openshift-4.22@{ref}" if source == "group" else "openshift-4.22",
                                assembly="4.22.1",
                                signing_env="prod",
                                data_gitref=ref if source == "argument" else None,
                            )
                        group_runtime.assert_not_awaited()
                        runtime.new_slack_client.assert_not_called()

    @patch("pyartcd.pipelines.promote.exectools.cmd_assert_async")
    @patch("pyartcd.pipelines.promote.exectools.cmd_gather_async", return_value=(0, "{}", ""))
    async def test_elliott_validation_uses_selected_build_data_ref(self, gather, execute):
        for gitref, expected_group in [
            (None, "openshift-4.22"),
            ("openshift-4.22", "openshift-4.22@openshift-4.22"),
            ("refs/heads/openshift-4.22", "openshift-4.22@openshift-4.22"),
        ]:
            with self.subTest(gitref=gitref):
                pipeline = PromotePipeline(
                    MagicMock(config={}, working_dir=Path("/path/to/working"), dry_run=False),
                    group="openshift-4.22",
                    assembly="art1",
                    signing_env="prod",
                    data_path="https://example.com/build-data",
                    data_gitref=gitref,
                )
                await pipeline.verify_attached_bugs([123], no_verify_blocking_bugs=False)
                await pipeline.verify_payload(AssemblyTypes.CUSTOM, ["aarch64"])

                self.assertIn(f"--group={expected_group}", execute.await_args.args[0])
                self.assertIn(f"--group={expected_group}", gather.await_args.args[0])
                self.assertIn("verify-attached-bugs", execute.await_args.args[0])
                self.assertIn("verify-payload", gather.await_args.args[0])

    @patch("pyartcd.pipelines.promote.exectools.cmd_gather_async")
    async def test_private_multi_promotion_reads_arm64_only_manifest_digest(self, gather):
        pipeline = PromotePipeline(
            MagicMock(config={}, working_dir=Path("/path/to/working"), dry_run=False),
            group="openshift-4.22",
            assembly="art1",
            signing_env="prod",
        )
        pipeline.private_only = True
        pipeline._registry_config = "/path/to/registry-auth.json"
        release_name = "4.22.1-assembly.art1"
        repo = "quay.io/openshift-release-dev/ocp-release-priv"
        source = f"{repo}@sha256:{'a' * 64}"
        destination = f"{repo}:{release_name}-multi"
        manifest_list = {
            "mediaType": "application/vnd.docker.distribution.manifest.list.v2+json",
            "manifests": [{"digest": f"sha256:{'b' * 64}", "platform": {"architecture": "arm64", "os": "linux"}}],
        }
        raw_manifest = json.dumps(manifest_list, indent=2) + "\n"
        gather.side_effect = [ChildProcessError("manifest unknown"), (0, raw_manifest, "")]
        pipeline.get_image_stream = AsyncMock(return_value={"spec": {"tags": [{"from": {"name": source}}]}})
        pipeline.get_image_info = AsyncMock(return_value=manifest_list)
        pipeline.build_release_image = AsyncMock()
        pipeline.push_manifest_list = AsyncMock()

        result = await pipeline._promote_heterogeneous_payload(
            AssemblyTypes.CUSTOM, release_name, ["aarch64"], [], [], {}, tag_stable=False
        )

        self.assertEqual(result["digest"], f"sha256:{hashlib.sha256(raw_manifest.encode()).hexdigest()}")
        self.assertEqual(result["manifests"], manifest_list["manifests"])
        pipeline.build_release_image.assert_awaited_once()
        pipeline.push_manifest_list.assert_awaited_once()
        self.assertEqual(gather.await_count, 2)
        for call in gather.await_args_list:
            self.assertEqual(
                call.args[0],
                [
                    "skopeo",
                    "inspect",
                    "--raw",
                    "--retry-times=2",
                    "--retry-delay=10s",
                    "--authfile",
                    "/path/to/registry-auth.json",
                    f"docker://{destination}",
                ],
            )

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_private_multi_promotion_requires_private_staging(self, _jira):
        pipeline = PromotePipeline(
            MagicMock(config={}, working_dir=Path("/path/to/working"), dry_run=False),
            group="openshift-4.22",
            assembly="art1",
            signing_env="prod",
        )
        pipeline.private_only = True
        pipeline.get_multi_image_digest = AsyncMock(return_value=None)
        pipeline.get_image_stream = AsyncMock(
            return_value={
                "spec": {
                    "tags": [{"from": {"name": "quay.io/openshift-release-dev/ocp-release-nightly@sha256:example"}}]
                }
            }
        )
        pipeline.get_image_info = AsyncMock()
        with self.assertRaisesRegex(ValueError, "must reference a digest in the private payload repository"):
            await pipeline._promote_heterogeneous_payload(
                AssemblyTypes.CUSTOM, "4.22.1-assembly.art1", ["x86_64"], [], [], {}, tag_stable=False
            )
        pipeline.get_multi_image_digest.assert_awaited_once_with(
            "quay.io/openshift-release-dev/ocp-release-priv:4.22.1-assembly.art1-multi"
        )
        pipeline.get_image_stream.assert_awaited_once_with("ocp-multi-priv", "4.22-art-assembly-art1-multi-priv")
        pipeline.get_image_info.assert_not_awaited()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.SigstoreSignatory")
    async def test_private_sigstore_uses_private_registry_and_disables_rekor(self, signatory, _jira):
        pipeline = PromotePipeline(
            MagicMock(config={}, working_dir=Path("/path/to/working"), dry_run=False),
            group="openshift-4.22",
            assembly="art1",
            signing_env="prod",
        )
        pipeline.private_only = True
        repo = "quay.io/openshift-release-dev/ocp-release-priv"
        component_repo = "quay.io/openshift-release-dev/ocp-v4.0-art-dev-priv"
        signed_digest = "sha256:" + "a" * 64
        cosign = signatory.return_value
        release = Mock(manifests_to_sign=[f"{repo}@{signed_digest}"])
        cosign.discover_release_image = AsyncMock(return_value=(release, {}))
        cosign.discover_component_images = AsyncMock(
            return_value=({f"{component_repo}@{signed_digest}", f"quay.io/example/public@{signed_digest}"}, {})
        )
        cosign.sign_release_images = AsyncMock(return_value={})
        cosign.sign_component_images = AsyncMock(return_value={})
        with patch.dict(os.environ, {"REKOR_URL": "https://rekor.example.com"}):
            await pipeline.sigstore_sign(
                "4.22.1-assembly.art1", {"x86_64": {"image": f"{repo}:test", "digest": signed_digest}}
            )
        self.assertEqual(signatory.call_args.kwargs["rekor_url"], "")
        cosign.sign_release_images.assert_awaited_once_with([release])
        cosign.sign_component_images.assert_awaited_once_with({f"{component_repo}@{signed_digest}"})

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.util.load_releases_config", return_value={})
    @patch("pyartcd.pipelines.promote.util.load_group_config", return_value=dict(arches=["x86_64", "s390x"]))
    async def test_run_without_explicit_assembly_definition(
        self, load_group_config: AsyncMock, load_releases_config: AsyncMock, _, __
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod", skip_sigstore=True
        )
        with self.assertRaisesRegex(ValueError, "must be explicitly defined"):
            await pipeline.run()
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url")
    @patch.dict(
        os.environ,
        {"KMS_CRED_FILE": "fake", "KMS_KEY_ID": "fake", "QUAY_AUTH_FILE": "/path/to/quay-auth.json"},
        clear=True,
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {
                "art1": {"assembly": {"type": "custom", "visibility": "private", "basis": {"patch_version": 1}}}
            }
        },
    )
    async def test_private_promotion_uses_selected_ref_and_private_destinations(self, releases, jira, _registry):
        runtime = MagicMock(
            config={"jira": {"url": JIRA_SERVER_URL}},
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        build_data = "https://example.com/private-build-data"
        build_data_ref = "openshift-4.22"
        pipeline = await PromotePipeline.create(
            runtime,
            group="openshift-4.22",
            assembly="art1",
            signing_env="prod",
            data_path=build_data,
            data_gitref=build_data_ref,
        )
        pipeline.group_runtime._group_config = Model({"konflux": {"arches": ["aarch64"]}})
        pipeline.get_image_stream = AsyncMock(return_value={"metadata": {}})
        pipeline._fix_failed_imagestream_imports = AsyncMock()
        pipeline.get_image_stream_tag = AsyncMock(return_value=None)
        pipeline.build_release_image = AsyncMock()
        pipeline.sigstore_sign = AsyncMock()
        pipeline.sign_artifacts = AsyncMock()
        pipeline.extract_and_publish_clients = AsyncMock()
        pipeline.update_shipment_with_payload_shas = AsyncMock()
        pipeline.ocp_doomsday_backup = AsyncMock()
        release_name = "4.22.1-assembly.art1"
        repo = "quay.io/openshift-release-dev/ocp-release-priv"
        digest = "sha256:" + "b" * 64
        payload = {"image": f"{repo}:{release_name}-aarch64", "digest": digest, "metadata": {"version": release_name}}

        async def tag_after_signing(*_):
            pipeline.sigstore_sign.assert_awaited_once_with(release_name, {"aarch64": payload})

        pipeline.tag_release = AsyncMock(side_effect=tag_after_signing)
        with (
            patch("pyartcd.pipelines.promote.SigstoreSignatory.ENV", {}),
            patch("pyartcd.pipelines.promote.get_release_image_info", side_effect=[None, payload]),
        ):
            await pipeline.run()

        jira.assert_not_called()
        releases.assert_awaited_once_with(group=f"openshift-4.22@{build_data_ref}", data_path=build_data)
        pipeline.get_image_stream.assert_any_await("ocp-arm64-priv", "4.22-art-assembly-art1-arm64-priv")
        pipeline._fix_failed_imagestream_imports.assert_awaited_once_with(
            "ocp-arm64-priv", "4.22-art-assembly-art1-arm64-priv"
        )
        pipeline.build_release_image.assert_awaited_once_with(
            release_name,
            "aarch64",
            [],
            [],
            {},
            payload["image"],
            None,
            "4.22-art-assembly-art1-arm64-priv",
            keep_manifest_list=False,
        )
        pipeline.tag_release.assert_awaited_once_with(
            f"{repo}@{digest}", f"ocp-arm64-priv/release-arm64-priv:{release_name}"
        )
        pipeline.sign_artifacts.assert_not_awaited()
        pipeline.extract_and_publish_clients.assert_not_awaited()
        pipeline.update_shipment_with_payload_shas.assert_not_awaited()
        pipeline.ocp_doomsday_backup.assert_not_awaited()
        pipeline._slack_client.say_in_thread.assert_not_called()

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"stream": {"assembly": {"type": "stream"}}},
        },
    )
    @patch("pyartcd.pipelines.promote.util.load_group_config", return_value=dict(arches=["x86_64", "s390x"]))
    async def test_run_with_stream_assembly(self, load_group_config: AsyncMock, load_releases_config: AsyncMock, _, __):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="stream", signing_env="prod", skip_sigstore=True
        )
        with self.assertRaisesRegex(ValueError, "not supported"):
            await pipeline.run()
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"art0001": {"assembly": {"type": "custom", "basis": {}}}},
        },
    )
    @patch("pyartcd.pipelines.promote.util.load_group_config", return_value=dict(arches=["x86_64", "s390x"]))
    async def test_run_with_custom_assembly_and_missing_release_offset(
        self, load_group_config: AsyncMock, load_releases_config: AsyncMock, _, __
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
            new_slack_client=MagicMock(return_value=AsyncMock()),
        )
        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="art0001", signing_env="prod", skip_sigstore=True
        )
        with self.assertRaisesRegex(ValueError, "patch_version is not set"):
            await pipeline.run()
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.build_release_image", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.get_release_image_info",
        side_effect=lambda pullspec, raise_if_not_found=False, registry_config=None: (
            {
                "image": pullspec,
                "digest": f"fake:deadbeef-{pullspec}",
                "metadata": {
                    "version": "4.10.99-assembly.art0001",
                },
                "references": {
                    "spec": {
                        "tags": [
                            {
                                "name": "machine-os-content",
                                "annotations": {"io.openshift.build.versions": "machine-os=00.00.212301010000-0"},
                            },
                        ],
                    },
                },
            }
            if raise_if_not_found
            else None
        ),
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"art0001": {"assembly": {"type": "custom", "basis": {"patch_version": 99}}}},
        },
    )
    @patch("pyartcd.pipelines.promote.util.load_group_config", return_value=Model(dict(arches=["x86_64", "s390x"])))
    @patch("pyartcd.pipelines.promote.PromotePipeline.get_image_stream")
    @patch("pyartcd.pipelines.promote.PromotePipeline.send_promote_complete_email")
    @patch("pyartcd.pipelines.promote.PromotePipeline.sign_artifacts")
    async def test_run_with_custom_assembly(
        self,
        sign_artifacts: Mock,
        send_promote_complete_email: Mock,
        get_image_stream: AsyncMock,
        load_group_config: AsyncMock,
        load_releases_config: AsyncMock,
        get_release_image_info: AsyncMock,
        build_release_image: AsyncMock,
        jira,
        __,
    ):
        """Verify run with custom assembly."""
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = await PromotePipeline.create(
            runtime,
            group="openshift-4.10",
            assembly="art0001",
            skip_attached_bug_check=True,
            skip_mirror_binaries=True,
            signing_env="prod",
            skip_sigstore=True,
        )
        get_image_stream.return_value = {"status": {"tags": []}}

        jira.assert_not_called()
        await pipeline.run()
        jira.assert_called_once_with(JIRA_SERVER_URL, basic_auth=(JIRA_EMAIL, "fake-jira-token"))
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )
        get_release_image_info.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-assembly.art0001-x86_64",
            raise_if_not_found=ANY,
            registry_config=ANY,
        )
        get_release_image_info.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-assembly.art0001-s390x",
            raise_if_not_found=ANY,
            registry_config=ANY,
        )
        build_release_image.assert_any_await(
            "4.10.99-assembly.art0001",
            "x86_64",
            [],
            [],
            {},
            "quay.io/openshift-release-dev/ocp-release:4.10.99-assembly.art0001-x86_64",
            None,
            '4.10-konflux-art-assembly-art0001',
            keep_manifest_list=False,
        )
        build_release_image.assert_any_await(
            "4.10.99-assembly.art0001",
            "s390x",
            [],
            [],
            {},
            "quay.io/openshift-release-dev/ocp-release:4.10.99-assembly.art0001-s390x",
            None,
            '4.10-konflux-art-assembly-art0001-s390x',
            keep_manifest_list=False,
        )
        pipeline._slack_client.bind_channel.assert_called_once_with("4.10.99-assembly.art0001")
        self.installer_trigger.assert_not_awaited()

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"4.10.99": {"assembly": {"type": "standard"}}},
        },
    )
    @patch("pyartcd.pipelines.promote.util.load_group_config", return_value=Model(dict(arches=["x86_64", "s390x"])))
    async def test_run_with_standard_assembly_without_upgrade_edges(
        self, load_group_config: AsyncMock, load_releases_config: AsyncMock, _, __
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()
        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod", skip_sigstore=True
        )

        with self.assertRaisesRegex(ValueError, "missing the required `upgrades` field"):
            await pipeline.run()
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"4.10.99": {"assembly": {"type": "standard"}}},
        },
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_group_config",
        return_value=Model(dict(arches=["x86_64", "s390x"], upgrades="4.10.98,4.9.99")),
    )
    async def test_run_with_standard_assembly_without_image_advisory(
        self, load_group_config: AsyncMock, load_releases_config: AsyncMock, _, __
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod", skip_sigstore=True
        )
        pipeline.check_blocker_bugs = AsyncMock()

        with self.assertRaisesRegex(VerificationError, "No associated image advisory"):
            await pipeline.run()
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"4.10.99": {"assembly": {"type": "standard"}}},
        },
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_group_config",
        return_value=Model(dict(arches=["x86_64", "s390x"], upgrades="4.10.98,4.9.99", advisories={"image": 2})),
    )
    async def test_run_with_standard_assembly_without_liveid(
        self, load_group_config: AsyncMock, load_releases_config: AsyncMock, _, __
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod", skip_sigstore=True
        )
        pipeline.check_blocker_bugs = AsyncMock()
        pipeline._drop_empty_advisories = AsyncMock()
        pipeline.change_advisory_state_qe = AsyncMock()
        pipeline.get_advisory_info = AsyncMock(
            return_value={
                "id": 2,
                "errata_id": 2,
                "status": "QE",
            }
        )

        with self.assertRaisesRegex(VerificationError, "Could not find live ID from image advisory"):
            await pipeline.run()
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"4.10.99": {"assembly": {"type": "standard"}}},
        },
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_group_config",
        return_value=Model(dict(arches=["x86_64", "s390x"], upgrades="4.10.98,4.9.99", advisories={"image": 2})),
    )
    async def test_run_with_standard_assembly_invalid_errata_status(
        self, load_group_config: AsyncMock, load_releases_config: AsyncMock, _, __
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod", skip_sigstore=True
        )
        pipeline.check_blocker_bugs = AsyncMock()
        pipeline._drop_empty_advisories = AsyncMock()
        pipeline.change_advisory_state_qe = AsyncMock()
        pipeline.get_advisory_info = AsyncMock(
            return_value={"id": 2, "errata_id": 2222, "fulladvisory": "RHBA-2099:2222-02", "status": "NEW_FILES"}
        )

        with self.assertRaisesRegex(VerificationError, "should not be in NEW_FILES state"):
            await pipeline.run()
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.locks.run_with_lock", new_callable=MagicMock)
    @patch("pyartcd.pipelines.promote.PromotePipeline.sign_artifacts")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.build_release_image", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.get_release_image_info",
        side_effect=lambda pullspec, raise_if_not_found=False, registry_config=None: (
            {
                "image": pullspec,
                "digest": f"fake:deadbeef-{pullspec}",
                "metadata": {
                    "version": "4.10.99",
                },
                "references": {
                    "spec": {
                        "tags": [
                            {
                                "name": "machine-os-content",
                                "annotations": {"io.openshift.build.versions": "machine-os=00.00.212301010000-0"},
                            },
                        ],
                    },
                    "metadata": {
                        "annotations": {
                            "release.openshift.io/from-release": 'registry.ci.openshift.org/ocp/release:nightly'
                        }
                    },
                },
            }
            if raise_if_not_found
            else None
        ),
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"4.10.99": {"assembly": {"type": "standard"}}},
        },
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_group_config",
        return_value=Model(
            {
                "upgrades": "4.10.98,4.9.99",
                "upgrades_next": "4.11.45",
                "advisories": {"rpm": 1, "image": 2, "extras": 3, "metadata": 4},
                "description": "whatever",
                "arches": ["x86_64", "s390x", "ppc64le", "aarch64"],
            }
        ),
    )
    @patch("pyartcd.pipelines.promote.PromotePipeline.get_image_stream")
    @patch("pyartcd.pipelines.promote.PromotePipeline.send_promote_complete_email")
    @patch("pyartcd.pipelines.promote.PromotePipeline.create_cincinnati_prs")
    @patch("pyartcd.pipelines.promote.PromotePipeline.verify_payload")
    @patch("pyartcd.pipelines.promote.jenkins.start_rhcos_sync")
    async def test_run_with_standard_assembly(
        self,
        start_rhcos_sync: Mock,
        verify_payload: AsyncMock,
        create_cincinnati_prs: AsyncMock,
        send_promote_complete_email: Mock,
        get_image_stream: AsyncMock,
        load_group_config: AsyncMock,
        load_releases_config: AsyncMock,
        get_release_image_info: AsyncMock,
        build_release_image: AsyncMock,
        from_url: Mock,
        sign_artifacts: AsyncMock,
        run_with_lock: AsyncMock,
        mock_registry_config: MagicMock,
    ):
        """Verify run with standard assembly."""

        def fake_run_with_lock(*args, **kwargs):
            async def inner():
                return await kwargs["coro"]

            return inner()

        run_with_lock.side_effect = fake_run_with_lock
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()
        pipeline = await PromotePipeline.create(
            runtime,
            group="openshift-4.10",
            assembly="4.10.99",
            skip_mirror_binaries=False,
            signing_env="prod",
            skip_sigstore=True,
        )
        pipeline.check_blocker_bugs = AsyncMock()
        pipeline._drop_empty_advisories = AsyncMock()
        pipeline.change_advisory_state_qe = AsyncMock()
        pipeline.get_advisory_info = AsyncMock(
            return_value={
                "id": 2,
                "errata_id": 2222,
                "fulladvisory": "RHBA-2099:2222-02",
                "status": "QE",
            }
        )
        pipeline.verify_attached_bugs = AsyncMock(return_value=None)
        pipeline.get_image_stream_tag = AsyncMock(return_value=None)
        pipeline.tag_release = AsyncMock(return_value=None)
        pipeline.wait_for_stable = AsyncMock(return_value=None)
        pipeline.send_image_list_email = AsyncMock()
        pipeline.is_accepted = AsyncMock(return_value=False)
        pipeline.ocp_doomsday_backup = AsyncMock(return_value=None)
        pipeline.extract_and_publish_clients = AsyncMock(return_value=[])
        steps = Mock()
        for name, step in (
            ("wait_for_stable", pipeline.wait_for_stable),
            ("create_cincinnati_prs", create_cincinnati_prs),
            ("send_image_list_email", pipeline.send_image_list_email),
            ("extract_and_publish_clients", pipeline.extract_and_publish_clients),
            ("sign_artifacts", sign_artifacts),
            ("start_rhcos_sync", start_rhcos_sync),
        ):
            steps.attach_mock(step, name)
        get_image_stream.return_value = {"status": {"tags": []}}
        await pipeline.run()
        self.assertEqual(
            [step[0] for step in steps.mock_calls],
            ["wait_for_stable"] * 4
            + ["create_cincinnati_prs", "send_image_list_email", "extract_and_publish_clients", "sign_artifacts"]
            + ["start_rhcos_sync"] * 4,
        )
        create_cincinnati_prs.assert_awaited_once_with(AssemblyTypes.STANDARD, ANY)
        release_data = create_cincinnati_prs.await_args.args[1]
        self.assertEqual(release_data["name"], "4.10.99")
        self.assertEqual(release_data["advisory"], 2)
        self.assertEqual(release_data["live_url"], "https://access.redhat.com/errata/RHBA-2099:2222")
        self.assertEqual(release_data["justifications"], [])
        for arch in ["x86_64", "s390x", "ppc64le", "aarch64"]:
            self.assertEqual(
                release_data["content"][arch]["from_release"], "registry.ci.openshift.org/ocp/release:nightly"
            )
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )
        pipeline.check_blocker_bugs.assert_awaited_once_with()
        for advisory in [1, 2, 3, 4]:
            pipeline.change_advisory_state_qe.assert_any_await(advisory)
        pipeline.get_advisory_info.assert_awaited_once_with(2)
        pipeline.verify_attached_bugs.assert_awaited_once_with(
            [1, 2, 3, 4], no_verify_blocking_bugs=False, verify_flaws=True
        )
        get_release_image_info.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-x86_64",
            raise_if_not_found=ANY,
            registry_config=ANY,
        )
        get_release_image_info.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-s390x",
            raise_if_not_found=ANY,
            registry_config=ANY,
        )
        build_release_image.assert_any_await(
            "4.10.99",
            "x86_64",
            ["4.10.98", "4.9.99"],
            ["4.11.45"],
            {"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"},
            "quay.io/openshift-release-dev/ocp-release:4.10.99-x86_64",
            None,
            "4.10-konflux-art-assembly-4.10.99",
            keep_manifest_list=False,
        )
        build_release_image.assert_any_await(
            "4.10.99",
            "s390x",
            ["4.10.98", "4.9.99"],
            ["4.11.45"],
            {"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"},
            "quay.io/openshift-release-dev/ocp-release:4.10.99-s390x",
            None,
            "4.10-konflux-art-assembly-4.10.99-s390x",
            keep_manifest_list=False,
        )
        build_release_image.assert_any_await(
            "4.10.99",
            "ppc64le",
            ["4.10.98", "4.9.99"],
            ["4.11.45"],
            {"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"},
            "quay.io/openshift-release-dev/ocp-release:4.10.99-ppc64le",
            None,
            "4.10-konflux-art-assembly-4.10.99-ppc64le",
            keep_manifest_list=False,
        )
        build_release_image.assert_any_await(
            "4.10.99",
            "aarch64",
            ["4.10.98", "4.9.99"],
            ["4.11.45"],
            {"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"},
            "quay.io/openshift-release-dev/ocp-release:4.10.99-aarch64",
            None,
            "4.10-konflux-art-assembly-4.10.99-arm64",
            keep_manifest_list=False,
        )
        pipeline._slack_client.bind_channel.assert_called_once_with("4.10.99")
        pipeline.get_image_stream_tag.assert_any_await("ocp", "release:4.10.99")
        pipeline.tag_release.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-x86_64", "ocp/release:4.10.99"
        )
        pipeline.tag_release.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-s390x", "ocp-s390x/release-s390x:4.10.99"
        )
        pipeline.tag_release.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-ppc64le", "ocp-ppc64le/release-ppc64le:4.10.99"
        )
        pipeline.tag_release.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-aarch64", "ocp-arm64/release-arm64:4.10.99"
        )
        pipeline.wait_for_stable.assert_any_await("4.10.99", "x86_64", "4-stable")
        pipeline.wait_for_stable.assert_any_await("4.10.99", "s390x", "4-stable-s390x")
        pipeline.wait_for_stable.assert_any_await("4.10.99", "ppc64le", "4-stable-ppc64le")
        pipeline.wait_for_stable.assert_any_await("4.10.99", "aarch64", "4-stable-arm64")
        pipeline.send_image_list_email.assert_awaited_once_with("4.10.99", 2, ANY)
        sign_artifacts.assert_awaited_once_with("4.10.99", "ocp", ANY, [])
        for arch in ["x86_64", "s390x", "ppc64le", "aarch64"]:
            start_rhcos_sync.assert_any_call(f"4.10.99-{arch}", dry_run=False, sign_only=True)

        self.installer_trigger.assert_awaited_once()
        self.assertIn('4.10.99-x86_64', self.installer_trigger.await_args.args[0])

        # A PR or its notification can fail without blocking the remaining promotion work.
        steps.reset_mock()
        self.installer_trigger.reset_mock()
        send_promote_complete_email.reset_mock()
        pipeline._slack_client.say_in_thread.reset_mock()
        pr_error = RuntimeError("Cincinnati PR failed")
        create_cincinnati_prs.side_effect = pr_error
        with self.assertRaises(RuntimeError) as raised:
            await pipeline.run()
        self.assertIs(raised.exception, pr_error)
        self.assertEqual(
            [step[0] for step in steps.mock_calls],
            ["wait_for_stable"] * 4
            + ["create_cincinnati_prs", "send_image_list_email", "extract_and_publish_clients", "sign_artifacts"]
            + ["start_rhcos_sync"] * 4,
        )
        send_promote_complete_email.assert_not_called()
        self.installer_trigger.assert_not_awaited()
        pipeline._slack_client.say_in_thread.assert_any_await("Promoting release 4.10.99 failed")
        create_cincinnati_prs.side_effect = None

        # Neither acceptance failure nor a later promotion failure may submit an ISO build.
        for step in ("wait_for_stable", "extract_and_publish_clients", "ocp_doomsday_backup"):
            with self.subTest(failed_step=step):
                self.installer_trigger.reset_mock()
                create_cincinnati_prs.reset_mock()
                with patch.object(pipeline, step, AsyncMock(side_effect=RuntimeError('promotion failed'))):
                    with self.assertRaises(RuntimeError):
                        await pipeline.run()
                self.installer_trigger.assert_not_awaited()
                if step == "wait_for_stable":
                    create_cincinnati_prs.assert_not_awaited()
                else:
                    create_cincinnati_prs.assert_awaited_once()

        # Already accepted payloads still open PRs, respecting skip and dry-run options.
        pipeline.is_accepted.return_value = True
        for skip_prs, dry_run in ((False, False), (True, False), (False, True)):
            with self.subTest(skip_prs=skip_prs, dry_run=dry_run):
                create_cincinnati_prs.reset_mock()
                pipeline.wait_for_stable.reset_mock()
                with (
                    patch.object(pipeline, "skip_cincinnati_prs", skip_prs),
                    patch.object(runtime, "dry_run", dry_run),
                ):
                    await pipeline.run()
                pipeline.wait_for_stable.assert_not_awaited()
                if skip_prs or dry_run:
                    create_cincinnati_prs.assert_not_awaited()
                else:
                    create_cincinnati_prs.assert_awaited_once()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.tag_release", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.get_image_stream_tag", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.build_release_image", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.get_release_image_info",
        side_effect=lambda pullspec, raise_if_not_found=False, registry_config=None: (
            {
                "image": pullspec,
                "digest": "fake:deadbeef",
                "metadata": {
                    "version": "4.10.99",
                },
                "references": {
                    "spec": {
                        "tags": [
                            {
                                "name": "machine-os-content",
                                "annotations": {"io.openshift.build.versions": "machine-os=00.00.212301010000-0"},
                            },
                        ],
                    },
                },
            }
            if raise_if_not_found
            else None
        ),
    )
    @patch("pyartcd.pipelines.promote.PromotePipeline.get_image_stream")
    async def test_promote_arch(
        self,
        get_image_stream: AsyncMock,
        get_release_image_info: AsyncMock,
        build_release_image: AsyncMock,
        get_image_stream_tag: AsyncMock,
        tag_release: AsyncMock,
        _,
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")
        get_image_stream.return_value = {"status": {"tags": []}}
        previous_list = ["4.10.98", "4.10.97", "4.9.99"]
        metadata = {"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"}

        # test x86_64
        actual = await pipeline._promote_arch(
            release_name="4.10.99",
            arch="x86_64",
            previous_list=previous_list,
            next_list=[],
            metadata=metadata,
            tag_stable=True,
            assembly_type=AssemblyTypes.CUSTOM,
        )
        get_release_image_info.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-x86_64",
            registry_config=ANY,
        )
        build_release_image.assert_awaited_once_with(
            "4.10.99",
            "x86_64",
            previous_list,
            [],
            metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-x86_64",
            None,
            '4.10-konflux-art-assembly-4.10.99',
            keep_manifest_list=False,
        )
        get_image_stream_tag.assert_awaited_once_with("ocp", "release:4.10.99")
        tag_release.assert_awaited_once_with(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-x86_64", "ocp/release:4.10.99"
        )
        self.assertEqual(actual["image"], "quay.io/openshift-release-dev/ocp-release:4.10.99-x86_64")

        # test aarch64
        get_release_image_info.reset_mock()
        build_release_image.reset_mock()
        get_image_stream_tag.reset_mock()
        tag_release.reset_mock()
        actual = await pipeline._promote_arch(
            release_name="4.10.99",
            arch="aarch64",
            previous_list=previous_list,
            next_list=[],
            metadata=metadata,
            tag_stable=True,
            assembly_type=AssemblyTypes.CUSTOM,
        )
        get_release_image_info.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-aarch64",
            registry_config=ANY,
        )
        build_release_image.assert_awaited_once_with(
            "4.10.99",
            "aarch64",
            previous_list,
            [],
            metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-aarch64",
            None,
            '4.10-konflux-art-assembly-4.10.99-arm64',
            keep_manifest_list=False,
        )
        get_image_stream_tag.assert_awaited_once_with("ocp-arm64", "release-arm64:4.10.99")
        tag_release.assert_awaited_once_with(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-aarch64", "ocp-arm64/release-arm64:4.10.99"
        )
        self.assertEqual(actual["image"], "quay.io/openshift-release-dev/ocp-release:4.10.99-aarch64")

        # test release tag already exists but doesn't match the to-be-promoted release image
        get_image_stream_tag.return_value = {
            "image": {
                "dockerImageReference": "quay.io/openshift-release-dev/ocp-release@fake:foobar",
            },
        }
        get_release_image_info.reset_mock()
        build_release_image.reset_mock()
        get_image_stream_tag.reset_mock()
        tag_release.reset_mock()
        with self.assertRaisesRegex(ValueError, "already exists, but it has a different digest"):
            await pipeline._promote_arch(
                release_name="4.10.99",
                arch="aarch64",
                previous_list=previous_list,
                next_list=[],
                metadata=metadata,
                tag_stable=True,
                assembly_type=AssemblyTypes.CUSTOM,
            )
        get_release_image_info.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-aarch64",
            registry_config=ANY,
        )
        build_release_image.assert_awaited_once_with(
            "4.10.99",
            "aarch64",
            previous_list,
            [],
            metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-aarch64",
            None,
            '4.10-konflux-art-assembly-4.10.99-arm64',
            keep_manifest_list=False,
        )
        get_image_stream_tag.assert_awaited_once_with("ocp-arm64", "release-arm64:4.10.99")
        tag_release.assert_not_awaited()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.exectools.cmd_gather_async", return_value=0)
    async def test_build_release_image_from_reference_release(self, cmd_gather_async: AsyncMock, _):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")
        previous_list = ["4.10.98", "4.10.97", "4.9.99"]
        metadata = {"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"}

        # test x86_64
        reference_release = "registry.ci.openshift.org/ocp/release:whatever-x86_64"
        dest_pullspec = "example.com/foo/release:4.10.99-x86_64"
        await pipeline.build_release_image(
            "4.10.99",
            "x86_64",
            previous_list,
            [],
            metadata,
            dest_pullspec,
            reference_release,
            None,
            keep_manifest_list=False,
        )
        expected_cmd = [
            "oc",
            "adm",
            "release",
            "new",
            "-n",
            "ocp",
            "--name=4.10.99",
            "--to-image=example.com/foo/release:4.10.99-x86_64",
            f"--from-release={reference_release}",
            "--previous=4.10.98,4.10.97,4.9.99",
            "--metadata",
            "{\"description\": \"whatever\", \"url\": \"https://access.redhat.com/errata/RHBA-2099:2222\"}",
        ]
        cmd_gather_async.assert_awaited_once_with(expected_cmd, env=ANY)

        # test aarch64
        reference_release = "registry.ci.openshift.org/ocp-arm64/release-arm64:whatever-aarch64"
        dest_pullspec = "example.com/foo/release:4.10.99-aarch64"
        cmd_gather_async.reset_mock()
        await pipeline.build_release_image(
            "4.10.99",
            "aarch64",
            previous_list,
            [],
            metadata,
            dest_pullspec,
            reference_release,
            None,
            keep_manifest_list=False,
        )
        expected_cmd = [
            "oc",
            "adm",
            "release",
            "new",
            "-n",
            "ocp-arm64",
            "--name=4.10.99",
            "--to-image=example.com/foo/release:4.10.99-aarch64",
            f"--from-release={reference_release}",
            "--previous=4.10.98,4.10.97,4.9.99",
            "--metadata",
            "{\"description\": \"whatever\", \"url\": \"https://access.redhat.com/errata/RHBA-2099:2222\"}",
        ]
        cmd_gather_async.assert_awaited_once_with(expected_cmd, env=ANY)

        # test multi-aarch64
        reference_release = "registry.ci.openshift.org/ocp-arm64/release-arm64:whatever-multi-aarch64"
        dest_pullspec = "example.com/foo/release:4.10.99-multi-aarch64"
        cmd_gather_async.reset_mock()
        await pipeline.build_release_image(
            "4.10.99",
            "aarch64",
            previous_list,
            [],
            metadata,
            dest_pullspec,
            reference_release,
            None,
            keep_manifest_list=True,
        )
        expected_cmd = [
            "oc",
            "adm",
            "release",
            "new",
            "-n",
            "ocp-arm64",
            "--name=4.10.99",
            "--to-image=example.com/foo/release:4.10.99-multi-aarch64",
            f"--from-release={reference_release}",
            "--keep-manifest-list",
            "--previous=4.10.98,4.10.97,4.9.99",
            "--metadata",
            "{\"description\": \"whatever\", \"url\": \"https://access.redhat.com/errata/RHBA-2099:2222\"}",
        ]
        cmd_gather_async.assert_awaited_once_with(expected_cmd, env=ANY)

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.exectools.cmd_gather_async", return_value=0)
    async def test_build_release_image_from_image_stream(self, cmd_gather_async: AsyncMock, _):
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")
        previous_list = ["4.10.98", "4.10.97", "4.9.99"]
        metadata = {"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"}

        # test x86_64
        reference_release = None
        dest_pullspec = "example.com/foo/release:4.10.99-x86_64"
        from_image_stream = "4.10-art-assembly-4.10.99"
        await pipeline.build_release_image(
            "4.10.99",
            "x86_64",
            previous_list,
            [],
            metadata,
            dest_pullspec,
            reference_release,
            from_image_stream,
            keep_manifest_list=False,
        )
        expected_cmd = [
            'oc',
            'adm',
            'release',
            'new',
            '-n',
            'ocp',
            '--name=4.10.99',
            '--to-image=example.com/foo/release:4.10.99-x86_64',
            '--reference-mode=source',
            '--from-image-stream=4.10-art-assembly-4.10.99',
            '--previous=4.10.98,4.10.97,4.9.99',
            '--metadata',
            '{"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"}',
        ]
        cmd_gather_async.assert_awaited_once_with(expected_cmd, env=ANY)

        # test aarch64
        reference_release = None
        dest_pullspec = "example.com/foo/release:4.10.99-aarch64"
        from_image_stream = "4.10-art-assembly-4.10.99-arm64"
        cmd_gather_async.reset_mock()
        await pipeline.build_release_image(
            "4.10.99",
            "aarch64",
            previous_list,
            [],
            metadata,
            dest_pullspec,
            reference_release,
            from_image_stream,
            keep_manifest_list=False,
        )
        expected_cmd = [
            'oc',
            'adm',
            'release',
            'new',
            '-n',
            'ocp-arm64',
            '--name=4.10.99',
            '--to-image=example.com/foo/release:4.10.99-aarch64',
            '--reference-mode=source',
            '--from-image-stream=4.10-art-assembly-4.10.99-arm64',
            '--previous=4.10.98,4.10.97,4.9.99',
            '--metadata',
            '{"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"}',
        ]
        cmd_gather_async.assert_awaited_once_with(expected_cmd, env=ANY)

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.tag_release", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.PromotePipeline.get_image_stream_tag",
        return_value={
            "tag": {
                "from": {
                    "name": "quay.io/openshift-release-dev/ocp-release:4.10.99-multi",
                },
            },
        },
    )
    @patch("pyartcd.pipelines.promote.PromotePipeline.push_manifest_list", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.build_release_image", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.PromotePipeline.get_image_stream",
        return_value={
            "spec": {
                "tags": [
                    {
                        "name": "4.10.99-0.art-assembly-4.10.99-multi-2022-07-26-210300",
                        "from": {"name": "example.com/ocp-release@fake:deadbeef-source-manifest-list"},
                    },
                ],
            },
        },
    )
    @patch(
        'pyartcd.pipelines.promote.PromotePipeline.get_image_info',
        side_effect=lambda pullspec, raise_if_not_found=False: {
            (
                "quay.io/openshift-release-dev/ocp-release:4.10.99-multi",
                True,
            ): TestPromotePipeline.FAKE_DEST_MANIFEST_LIST,
        }[pullspec, raise_if_not_found],
    )
    @patch(
        'pyartcd.pipelines.promote.PromotePipeline.get_multi_image_digest',
        return_value='fake:deadbeef-toplevel-manifest-list',
    )
    async def test_promote_heterogeneous_payload(
        self,
        get_image_digest: AsyncMock,
        get_image_info: AsyncMock,
        get_image_stream: AsyncMock,
        build_release_image: AsyncMock,
        push_manifest_list: AsyncMock,
        get_image_stream_tag: AsyncMock,
        tag_release: AsyncMock,
        _,
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")
        previous_list = ["4.10.98", "4.10.97", "4.9.99"]
        metadata = {"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"}

        # test: heterogeneous payload already exists
        await pipeline._promote_heterogeneous_payload(
            release_name="4.10.99",
            include_arches=["x86_64", "aarch64"],
            previous_list=previous_list,
            next_list=[],
            metadata=metadata,
            tag_stable=True,
            assembly_type=AssemblyTypes.CUSTOM,
        )
        get_image_digest.assert_awaited_once_with("quay.io/openshift-release-dev/ocp-release:4.10.99-multi")
        get_image_info.assert_awaited_once_with(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", raise_if_not_found=True
        )
        get_image_stream_tag.assert_awaited_once_with("ocp-multi", "release-multi:4.10.99")
        build_release_image.assert_not_called()
        tag_release.assert_not_called()

        # test: promote a GA heterogeneous payload
        get_image_digest.reset_mock()
        get_image_digest.side_effect = lambda pullspec, raise_if_not_found=False: {
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", False): None,
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", True): "fake:deadbeef-dest-multi",
        }[pullspec, raise_if_not_found]
        get_image_info.reset_mock()

        get_image_info.side_effect = lambda pullspec, raise_if_not_found=False: {
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", True): None
            if not push_manifest_list.called
            else TestPromotePipeline.FAKE_DEST_MANIFEST_LIST,
            ('example.com/ocp-release@fake:deadbeef-source-manifest-list', True): {
                "schemaVersion": 2,
                "mediaType": "application/vnd.docker.distribution.manifest.list.v2+json",
                "manifests": [
                    {
                        "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                        "size": 1583,
                        "digest": "fake:deadbeef-source-multi-amd64",
                        "platform": {
                            "architecture": "amd64",
                            "os": "linux",
                        },
                    },
                    {
                        "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                        "size": 1583,
                        "digest": "fake:deadbeef-source-multi-ppc64le",
                        "platform": {
                            "architecture": "ppc64le",
                            "os": "linux",
                        },
                    },
                    {
                        "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                        "size": 1583,
                        "digest": "fake:deadbeef-source-multi-s390x",
                        "platform": {
                            "architecture": "s390x",
                            "os": "linux",
                        },
                    },
                    {
                        "mediaType": "application/vnd.docker.distribution.manifest.v2+json",
                        "size": 1583,
                        "digest": "fake:deadbeef-source-multi-arm64",
                        "platform": {
                            "architecture": "arm64",
                            "os": "linux",
                        },
                    },
                ],
            },
        }[pullspec, raise_if_not_found]
        get_image_stream.reset_mock()
        get_image_stream_tag.reset_mock()
        get_image_stream_tag.return_value = None
        build_release_image.reset_mock()
        push_manifest_list.reset_mock()
        tag_release.reset_mock()
        actual = await pipeline._promote_heterogeneous_payload(
            release_name="4.10.99",
            include_arches=["x86_64", "aarch64"],
            previous_list=previous_list,
            next_list=[],
            metadata=metadata,
            tag_stable=True,
            assembly_type=AssemblyTypes.CUSTOM,
        )
        get_image_digest.assert_any_await("quay.io/openshift-release-dev/ocp-release:4.10.99-multi")
        get_image_digest.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", raise_if_not_found=True
        )
        get_image_info.assert_any_await(
            "example.com/ocp-release@fake:deadbeef-source-manifest-list", raise_if_not_found=True
        )
        get_image_info.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", raise_if_not_found=True
        )
        get_image_stream.assert_awaited_once_with("ocp-multi", "4.10-art-assembly-4.10.99-multi")
        get_image_stream_tag.assert_awaited_once_with("ocp-multi", "release-multi:4.10.99")
        dest_metadata = metadata.copy()
        dest_metadata["release.openshift.io/architecture"] = "multi"
        build_release_image.assert_any_await(
            "4.10.99",
            "aarch64",
            previous_list,
            [],
            dest_metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi-aarch64",
            'example.com/ocp-release@fake:deadbeef-source-multi-arm64',
            None,
            keep_manifest_list=True,
        )
        build_release_image.assert_any_await(
            "4.10.99",
            "x86_64",
            previous_list,
            [],
            dest_metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi-x86_64",
            'example.com/ocp-release@fake:deadbeef-source-multi-amd64',
            None,
            keep_manifest_list=True,
        )
        dest_manifest_list = {
            'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi',
            'manifests': [
                {
                    'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi-x86_64',
                    'platform': {'os': 'linux', 'architecture': 'amd64'},
                },
                {
                    'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi-aarch64',
                    'platform': {'os': 'linux', 'architecture': 'arm64'},
                },
            ],
        }
        push_manifest_list.assert_awaited_once_with("4.10.99", dest_manifest_list)
        tag_release.assert_awaited_once_with(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", "ocp-multi/release-multi:4.10.99"
        )
        self.assertEqual(actual["image"], "quay.io/openshift-release-dev/ocp-release:4.10.99-multi")
        self.assertEqual(actual["digest"], "fake:deadbeef-dest-multi")

        # test: promote GA heterogeneous payload
        get_image_digest.reset_mock()
        get_image_digest.side_effect = lambda pullspec, raise_if_not_found=False: {
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", False): None,
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", True): "fake:deadbeef-dest-multi",
        }[pullspec, raise_if_not_found]
        get_image_info.reset_mock()
        get_image_info.side_effect = lambda pullspec, raise_if_not_found=False: {
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", True): None
            if not push_manifest_list.called
            else TestPromotePipeline.FAKE_DEST_MANIFEST_LIST,
            (
                'example.com/ocp-release@fake:deadbeef-source-manifest-list',
                True,
            ): TestPromotePipeline.FAKE_SOURCE_MANIFEST_LIST,
        }[pullspec, raise_if_not_found]
        get_image_stream.reset_mock()
        get_image_stream_tag.reset_mock()
        get_image_stream_tag.return_value = None
        build_release_image.reset_mock()
        push_manifest_list.reset_mock()
        tag_release.reset_mock()
        actual = await pipeline._promote_heterogeneous_payload(
            release_name="4.10.99",
            include_arches=["x86_64", "aarch64"],
            previous_list=previous_list,
            next_list=[],
            metadata=metadata,
            tag_stable=True,
            assembly_type=AssemblyTypes.CUSTOM,
        )
        get_image_digest.assert_any_await("quay.io/openshift-release-dev/ocp-release:4.10.99-multi")
        get_image_digest.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", raise_if_not_found=True
        )
        get_image_info.assert_any_await(
            "example.com/ocp-release@fake:deadbeef-source-manifest-list", raise_if_not_found=True
        )
        get_image_info.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", raise_if_not_found=True
        )
        get_image_stream.assert_awaited_once_with("ocp-multi", "4.10-art-assembly-4.10.99-multi")
        get_image_stream_tag.assert_awaited_once_with("ocp-multi", "release-multi:4.10.99")
        dest_metadata = metadata.copy()
        dest_metadata["release.openshift.io/architecture"] = "multi"
        build_release_image.assert_any_await(
            "4.10.99",
            "aarch64",
            previous_list,
            [],
            dest_metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi-aarch64",
            'example.com/ocp-release@fake:deadbeef-source-multi-arm64',
            None,
            keep_manifest_list=True,
        )
        build_release_image.assert_any_await(
            "4.10.99",
            "x86_64",
            previous_list,
            [],
            dest_metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi-x86_64",
            'example.com/ocp-release@fake:deadbeef-source-multi-amd64',
            None,
            keep_manifest_list=True,
        )
        dest_manifest_list = {
            'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi',
            'manifests': [
                {
                    'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi-x86_64',
                    'platform': {'os': 'linux', 'architecture': 'amd64'},
                },
                {
                    'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi-aarch64',
                    'platform': {'os': 'linux', 'architecture': 'arm64'},
                },
            ],
        }
        push_manifest_list.assert_awaited_once_with("4.10.99", dest_manifest_list)
        tag_release.assert_awaited_once_with(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", "ocp-multi/release-multi:4.10.99"
        )
        self.assertEqual(actual["image"], "quay.io/openshift-release-dev/ocp-release:4.10.99-multi")
        self.assertEqual(actual["digest"], "fake:deadbeef-dest-multi")

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.tag_release", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.PromotePipeline.get_image_stream_tag",
        return_value={
            "tag": {
                "from": {
                    "name": "quay.io/openshift-release-dev/ocp-release:4.10.99-multi",
                },
            },
        },
    )
    @patch("pyartcd.pipelines.promote.PromotePipeline.push_manifest_list", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.build_release_image", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.PromotePipeline.get_image_stream",
        return_value={
            "spec": {
                "tags": [
                    {
                        "name": "4.10.99-0.art-assembly-4.10.99-multi-2022-07-26-210300",
                        "from": {"name": "example.com/ocp-release@fake:deadbeef-source-manifest-list"},
                    },
                ],
            },
        },
    )
    @patch(
        'pyartcd.pipelines.promote.PromotePipeline.get_image_info',
        side_effect=lambda pullspec, raise_if_not_found=False: {
            (
                "quay.io/openshift-release-dev/ocp-release:4.10.99-multi",
                True,
            ): TestPromotePipeline.FAKE_DEST_MANIFEST_LIST,
        }[pullspec, raise_if_not_found],
    )
    @patch(
        'pyartcd.pipelines.promote.PromotePipeline.get_multi_image_digest',
        return_value='fake:deadbeef-toplevel-manifest-list',
    )
    async def test_build_release_image_from_heterogeneous_image_stream(
        self,
        get_image_digest: AsyncMock,
        get_image_info: AsyncMock,
        get_image_stream: AsyncMock,
        build_release_image: AsyncMock,
        push_manifest_list: AsyncMock,
        get_image_stream_tag: AsyncMock,
        tag_release: AsyncMock,
        _,
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        pipeline = PromotePipeline(
            runtime, group="openshift-4.10", assembly="4.10.99", use_multi_hack=True, signing_env="prod"
        )
        previous_list = ["4.10.98", "4.10.97", "4.9.99"]
        metadata = {"description": "whatever", "url": "https://access.redhat.com/errata/RHBA-2099:2222"}

        # test: heterogeneous payload already exists
        await pipeline._promote_heterogeneous_payload(
            release_name="4.10.99",
            include_arches=["x86_64", "aarch64"],
            previous_list=previous_list,
            next_list=[],
            metadata=metadata,
            tag_stable=True,
            assembly_type=AssemblyTypes.CUSTOM,
        )
        get_image_digest.assert_awaited_once_with("quay.io/openshift-release-dev/ocp-release:4.10.99-multi")
        get_image_info.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", raise_if_not_found=True
        )
        get_image_stream_tag.assert_awaited_once_with("ocp-multi", "release-multi:4.10.99-multi")
        build_release_image.assert_not_called()
        tag_release.assert_not_called()

        # test: promote a GA heterogeneous payload
        get_image_digest.reset_mock()
        get_image_digest.side_effect = lambda pullspec, raise_if_not_found=False: {
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", False): None,
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", True): "fake:deadbeef-dest-multi",
        }[pullspec, raise_if_not_found]
        get_image_info.reset_mock()
        get_image_info.side_effect = lambda pullspec, raise_if_not_found=False: {
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", True): None
            if not push_manifest_list.called
            else TestPromotePipeline.FAKE_DEST_MANIFEST_LIST,
            (
                'example.com/ocp-release@fake:deadbeef-source-manifest-list',
                True,
            ): TestPromotePipeline.FAKE_SOURCE_MANIFEST_LIST,
        }[pullspec, raise_if_not_found]
        get_image_stream.reset_mock()
        get_image_stream_tag.reset_mock()
        get_image_stream_tag.return_value = None
        build_release_image.reset_mock()
        push_manifest_list.reset_mock()
        tag_release.reset_mock()
        actual = await pipeline._promote_heterogeneous_payload(
            release_name="4.10.99",
            include_arches=["x86_64", "aarch64"],
            previous_list=previous_list,
            next_list=[],
            metadata=metadata,
            tag_stable=True,
            assembly_type=AssemblyTypes.CUSTOM,
        )
        get_image_digest.assert_any_await("quay.io/openshift-release-dev/ocp-release:4.10.99-multi")
        get_image_digest.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", raise_if_not_found=True
        )
        get_image_info.assert_any_await(
            "example.com/ocp-release@fake:deadbeef-source-manifest-list", raise_if_not_found=True
        )
        get_image_stream.assert_awaited_once_with("ocp-multi", "4.10-art-assembly-4.10.99-multi")
        get_image_stream_tag.assert_awaited_once_with("ocp-multi", "release-multi:4.10.99-multi")
        dest_metadata = metadata.copy()
        dest_metadata["release.openshift.io/architecture"] = "multi"
        build_release_image.assert_any_await(
            "4.10.99-multi",
            "aarch64",
            [],
            [],
            dest_metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi-aarch64",
            'example.com/ocp-release@fake:deadbeef-source-multi-arm64',
            None,
            keep_manifest_list=True,
        )
        build_release_image.assert_any_await(
            "4.10.99-multi",
            "x86_64",
            [],
            [],
            dest_metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi-x86_64",
            'example.com/ocp-release@fake:deadbeef-source-multi-amd64',
            None,
            keep_manifest_list=True,
        )
        dest_manifest_list = {
            'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi',
            'manifests': [
                {
                    'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi-x86_64',
                    'platform': {'os': 'linux', 'architecture': 'amd64'},
                },
                {
                    'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi-aarch64',
                    'platform': {'os': 'linux', 'architecture': 'arm64'},
                },
            ],
        }
        push_manifest_list.assert_awaited_once_with("4.10.99-multi", dest_manifest_list)
        tag_release.assert_awaited_once_with(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", "ocp-multi/release-multi:4.10.99-multi"
        )
        self.assertEqual(actual["image"], "quay.io/openshift-release-dev/ocp-release:4.10.99-multi")
        self.assertEqual(actual["digest"], "fake:deadbeef-dest-multi")

        # test: promote GA heterogeneous payload
        get_image_digest.reset_mock()
        get_image_digest.side_effect = lambda pullspec, raise_if_not_found=False: {
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", False): None,
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", True): "fake:deadbeef-dest-multi",
        }[pullspec, raise_if_not_found]
        get_image_info.reset_mock()
        get_image_info.side_effect = lambda pullspec, raise_if_not_found=False: {
            ("quay.io/openshift-release-dev/ocp-release:4.10.99-multi", True): None
            if not push_manifest_list.called
            else TestPromotePipeline.FAKE_DEST_MANIFEST_LIST,
            (
                'example.com/ocp-release@fake:deadbeef-source-manifest-list',
                True,
            ): TestPromotePipeline.FAKE_SOURCE_MANIFEST_LIST,
        }[pullspec, raise_if_not_found]
        get_image_stream.reset_mock()
        get_image_stream_tag.reset_mock()
        get_image_stream_tag.return_value = None
        build_release_image.reset_mock()
        push_manifest_list.reset_mock()
        tag_release.reset_mock()
        actual = await pipeline._promote_heterogeneous_payload(
            release_name="4.10.99",
            include_arches=["x86_64", "aarch64"],
            previous_list=previous_list,
            next_list=[],
            metadata=metadata,
            tag_stable=True,
            assembly_type=AssemblyTypes.CUSTOM,
        )
        get_image_digest.assert_any_await("quay.io/openshift-release-dev/ocp-release:4.10.99-multi")
        get_image_digest.assert_any_await(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", raise_if_not_found=True
        )
        get_image_info.assert_any_await(
            "example.com/ocp-release@fake:deadbeef-source-manifest-list", raise_if_not_found=True
        )
        get_image_stream.assert_awaited_once_with("ocp-multi", "4.10-art-assembly-4.10.99-multi")
        get_image_stream_tag.assert_awaited_once_with("ocp-multi", "release-multi:4.10.99-multi")
        dest_metadata = metadata.copy()
        dest_metadata["release.openshift.io/architecture"] = "multi"
        build_release_image.assert_any_await(
            "4.10.99-multi",
            "aarch64",
            [],
            [],
            dest_metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi-aarch64",
            'example.com/ocp-release@fake:deadbeef-source-multi-arm64',
            None,
            keep_manifest_list=True,
        )
        build_release_image.assert_any_await(
            "4.10.99-multi",
            "x86_64",
            [],
            [],
            dest_metadata,
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi-x86_64",
            'example.com/ocp-release@fake:deadbeef-source-multi-amd64',
            None,
            keep_manifest_list=True,
        )
        dest_manifest_list = {
            'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi',
            'manifests': [
                {
                    'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi-x86_64',
                    'platform': {'os': 'linux', 'architecture': 'amd64'},
                },
                {
                    'image': 'quay.io/openshift-release-dev/ocp-release:4.10.99-multi-aarch64',
                    'platform': {'os': 'linux', 'architecture': 'arm64'},
                },
            ],
        }
        push_manifest_list.assert_awaited_once_with("4.10.99-multi", dest_manifest_list)
        tag_release.assert_awaited_once_with(
            "quay.io/openshift-release-dev/ocp-release:4.10.99-multi", "ocp-multi/release-multi:4.10.99-multi"
        )
        self.assertEqual(actual["image"], "quay.io/openshift-release-dev/ocp-release:4.10.99-multi")
        self.assertEqual(actual["digest"], "fake:deadbeef-dest-multi")

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.check_blocker_bugs")
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"4.10.99": {"assembly": {"type": "standard"}}},
        },
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_group_config",
        return_value=Model(
            {
                "upgrades": "4.10.98,4.9.99",
                "advisories": {"image": 2},
                "shipment": {"url": "https://gitlab.com/redhat/shipment-mr/123"},
                "arches": ["x86_64", "s390x"],
            }
        ),
    )
    async def test_run_with_shipment_config_and_image_advisory_conflict(
        self, load_group_config: AsyncMock, load_releases_config: AsyncMock, check_blocker_bugs: AsyncMock, _, __
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod", skip_sigstore=True
        )
        pipeline.change_advisory_state_qe = AsyncMock()

        with self.assertRaisesRegex(ValueError, "Shipment config is defined but image advisory is also defined"):
            await pipeline.run()
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.check_blocker_bugs")
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"4.10.99": {"assembly": {"type": "standard"}}},
        },
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_group_config",
        return_value=Model(
            {
                "upgrades": "4.10.98,4.9.99",
                "shipment": {"url": ""},  # Empty URL
                "arches": ["x86_64", "s390x"],
            }
        ),
    )
    async def test_run_with_shipment_config_missing_url(
        self, load_group_config: AsyncMock, load_releases_config: AsyncMock, check_blocker_bugs: AsyncMock, _, __
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod", skip_sigstore=True
        )

        with self.assertRaisesRegex(ValueError, "Shipment config is defined but url is not defined"):
            await pipeline.run()
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.check_blocker_bugs")
    @patch("pyartcd.pipelines.promote.get_shipment_config_from_mr", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"4.10.99": {"assembly": {"type": "standard"}}},
        },
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_group_config",
        return_value=Model(
            {
                "upgrades": "4.10.98,4.9.99",
                "shipment": {"url": "https://gitlab.com/redhat/shipment-mr/123"},
                "arches": ["x86_64", "s390x"],
            }
        ),
    )
    async def test_run_with_shipment_config_not_found(
        self,
        load_group_config: AsyncMock,
        load_releases_config: AsyncMock,
        get_shipment_config_mock: Mock,
        check_blocker_bugs: AsyncMock,
        _,
        __,
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod", skip_sigstore=True
        )

        with self.assertRaisesRegex(ValueError, "Could not find image shipment config in merge request"):
            await pipeline.run()
        get_shipment_config_mock.assert_called_once_with("https://gitlab.com/redhat/shipment-mr/123", "image")
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.check_blocker_bugs")
    @patch("pyartcd.pipelines.promote.get_shipment_config_from_mr")
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"4.10.99": {"assembly": {"type": "standard"}}},
        },
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_group_config",
        return_value=Model(
            {
                "upgrades": "4.10.98,4.9.99",
                "shipment": {"url": "https://gitlab.com/redhat/shipment-mr/123"},
                "arches": ["x86_64", "s390x"],
            }
        ),
    )
    async def test_run_with_shipment_config_missing_live_id(
        self,
        load_group_config: AsyncMock,
        load_releases_config: AsyncMock,
        get_shipment_config_mock: Mock,
        check_blocker_bugs: AsyncMock,
        _,
        __,
    ):
        # Mock shipment config without live_id
        mock_shipment = MagicMock()
        mock_shipment.shipment.data.releaseNotes.live_id = None
        get_shipment_config_mock.return_value = mock_shipment

        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod", skip_sigstore=True
        )

        with self.assertRaisesRegex(ValueError, "Could not find live ID in image shipment config"):
            await pipeline.run()
        get_shipment_config_mock.assert_called_once_with("https://gitlab.com/redhat/shipment-mr/123", "image")
        load_group_config.assert_awaited_once()
        load_releases_config.assert_awaited_once_with(
            group='openshift-4.10', data_path='https://example.com/ocp-build-data.git'
        )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.PromotePipeline.check_blocker_bugs")
    @patch("pyartcd.pipelines.promote.get_shipment_config_from_mr")
    @patch("elliottlib.shipment_utils.datetime")
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {"4.10.99": {"assembly": {"type": "standard"}}},
        },
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_group_config",
        return_value=Model(
            {
                "upgrades": "4.10.98,4.9.99",
                "shipment": {"url": "https://gitlab.com/redhat/shipment-mr/123"},
                "arches": ["x86_64", "s390x"],
                "description": "whatever",
                "advisories": {},  # No image advisory defined
            }
        ),
    )
    @patch("pyartcd.pipelines.promote.PromotePipeline.verify_payload")
    async def test_run_with_shipment_config_valid(
        self,
        verify_payload: AsyncMock,
        load_group_config: AsyncMock,
        load_releases_config: AsyncMock,
        datetime_mock: Mock,
        get_shipment_config_mock: Mock,
        check_blocker_bugs: AsyncMock,
        _,
        __,
    ):
        # Mock shipment config with valid data
        mock_shipment = MagicMock()
        mock_shipment.shipment.data.releaseNotes.live_id = "13660"
        mock_shipment.shipment.data.releaseNotes.type = "RHBA"
        get_shipment_config_mock.return_value = mock_shipment

        # Mock datetime.now() to return fixed year
        datetime_mock.now.return_value.strftime.return_value = "2025"

        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = await PromotePipeline.create(
            runtime,
            group="openshift-4.10",
            assembly="4.10.99",
            skip_mirror_binaries=True,
            signing_env="prod",
            skip_sigstore=True,
        )

        # Patch pipeline methods to avoid side-effects and assert metadata propagation into arch promotion
        pipeline.verify_attached_bugs = AsyncMock(return_value=None)
        pipeline.get_image_stream_tag = AsyncMock(return_value=None)
        pipeline.tag_release = AsyncMock(return_value=None)
        pipeline.wait_for_stable = AsyncMock(return_value=None)
        pipeline.send_image_list_email = AsyncMock(return_value=None)
        pipeline.is_accepted = AsyncMock(return_value=True)
        pipeline.ocp_doomsday_backup = AsyncMock(return_value=None)
        pipeline.create_cincinnati_prs = AsyncMock(return_value=None)
        pipeline.send_promote_complete_email = Mock()
        # Ensure legacy advisory-path is bypassed when shipment config is present
        pipeline.get_advisory_info = AsyncMock()
        # Disable heterogeneous path to avoid unrelated logic and ensure homogeneous path executes
        pipeline.no_multi = True
        # Avoid signing (uses redis lock) and client extraction
        pipeline.skip_signing = True
        pipeline.extract_and_publish_clients = AsyncMock(return_value=[])
        # Intercept arch promotion to assert metadata contents
        pipeline._promote_arch = AsyncMock(
            return_value={
                "image": "quay.io/openshift-release-dev/ocp-release:4.10.99-x86_64",
                "digest": "fake:digest",
                "metadata": {"version": "4.10.99"},
            }
        )

        try:
            await pipeline.run()
        except Exception:
            # The rest of the pipeline may raise for unrelated reasons; we only care
            # that shipment config was processed and metadata was propagated into arch promotion.
            pass

        # Verify that get_shipment_config_from_mr was called with correct parameters
        get_shipment_config_mock.assert_called_once_with("https://gitlab.com/redhat/shipment-mr/123", "image")

        # Verify that datetime.now() was called to get the year
        datetime_mock.now.assert_called_once()
        datetime_mock.now.return_value.strftime.assert_called_once_with("%Y")

        # Verify that arch promotion received metadata containing the constructed advisory URL
        expected_url = "https://access.redhat.com/errata/RHBA-2025:13660"
        self.assertGreaterEqual(pipeline._promote_arch.await_count, 1)
        metadata_args = [c.args[5] for c in pipeline._promote_arch.await_args_list]
        self.assertTrue(any(m and m.get("url") == expected_url for m in metadata_args))

        # Ensure the legacy advisory info path was not used
        pipeline.get_advisory_info.assert_not_called()

    @patch("elliottlib.shipment_utils.Erratum")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_update_et_advisories_with_payload_shas(self, _, mock_erratum_cls):
        """ET advisories get solution patched with arch SHA digests; IMAGE/RPM advisory IDs left to Phase 4."""
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        pipeline = PromotePipeline(runtime, group="openshift-4.22", assembly="4.22.1", signing_env="prod")
        pipeline._logger = MagicMock()

        rpm_advisory = MagicMock()
        rpm_advisory.description = "See https://access.redhat.com/errata/{IMAGE_ADVISORY}"
        rpm_advisory.solution = "The image digest is {x864_DIGEST}"
        mock_erratum_cls.return_value = rpm_advisory

        impetus_advisories = {"rpm": 999, "microshift": 111}
        payload_shas = {"x86_64": "sha256:aabbcc", "s390x": "sha256:ddeeff"}

        await pipeline.update_et_advisories_with_payload_shas(impetus_advisories, payload_shas)

        # Only rpm advisory patched; microshift skipped
        mock_erratum_cls.assert_called_once_with(errata_id=999)
        rpm_advisory.update.assert_called_once()
        call_kwargs = rpm_advisory.update.call_args[1]
        # SHA digest substituted in solution; IMAGE_ADVISORY left untouched (Phase 4's responsibility)
        self.assertIn("sha256:aabbcc", call_kwargs.get("solution", ""))
        self.assertNotIn("description", call_kwargs)
        rpm_advisory.commit.assert_called_once()

    @patch("elliottlib.shipment_utils.Erratum")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_update_et_advisories_dry_run_skips_commit(self, _, mock_erratum_cls):
        """In dry-run mode ET advisory is not committed."""
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            working_dir=Path("/path/to/working"),
            dry_run=True,
        )
        pipeline = PromotePipeline(runtime, group="openshift-4.22", assembly="4.22.1", signing_env="prod")
        pipeline._logger = MagicMock()

        rpm_advisory = MagicMock()
        rpm_advisory.description = "See {IMAGE_ADVISORY}"
        rpm_advisory.solution = "digest is {x864_DIGEST}"
        mock_erratum_cls.return_value = rpm_advisory

        await pipeline.update_et_advisories_with_payload_shas({"rpm": 999}, {"x86_64": "sha256:aabbcc"})

        rpm_advisory.update.assert_not_called()
        rpm_advisory.commit.assert_not_called()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    def test_build_create_symlink(self, _):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")
        with tempfile.TemporaryDirectory() as temp_dir:
            Path(temp_dir, "openshift-client-linux-4.3.0-0.nightly-2019-12-06-161135.tar.gz").open("w").close()
            Path(temp_dir, "openshift-client-mac-4.3.0-0.nightly-2019-12-06-161135.tar.gz").open("w").close()
            Path(temp_dir, "openshift-install-mac-4.3.0-0.nightly-2019-12-06-161135.tar.gz").open("w").close()
            pipeline.create_symlink(temp_dir, False, False)
            self.assertTrue(os.path.exists(os.path.join(temp_dir, 'openshift-client-linux.tar.gz')))
            self.assertTrue(os.path.exists(os.path.join(temp_dir, 'openshift-client-mac.tar.gz')))
            self.assertTrue(os.path.exists(os.path.join(temp_dir, 'openshift-install-mac.tar.gz')))

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("os.getenv")
    async def test_update_shipment_with_payload_shas_missing_gitlab_token(self, mock_getenv: Mock, _):
        """Test error when GITLAB_TOKEN is missing"""
        mock_getenv.return_value = None  # No GITLAB_TOKEN

        runtime = MagicMock()
        runtime.working_dir = Path("/tmp")
        runtime.dry_run = False

        pipeline = PromotePipeline(runtime, group="openshift-4.19", assembly="4.19.0", signing_env="prod")

        payload_shas = {"x86_64": "sha256:abc123"}
        shipment_url = "https://gitlab.example.com/project/-/merge_requests/123"

        with self.assertRaisesRegex(ValueError, "GITLAB_TOKEN environment variable is required"):
            await pipeline.update_shipment_with_payload_shas(shipment_url, payload_shas)

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.get_shipment_configs_from_mr")
    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    @patch("os.getenv")
    async def test_update_shipment_with_payload_shas_no_image_shipment(
        self, mock_getenv: Mock, mock_gitlab_class: Mock, mock_get_shipment_configs: Mock, _
    ):
        """Promote patches only arch SHA digests in shipment MR; IMAGE/RPM advisory IDs are Phase 4's concern."""
        mock_getenv.side_effect = lambda key: {"GITLAB_TOKEN": "fake-token"}.get(key)

        mock_gitlab = MagicMock()
        mock_gitlab_class.return_value = mock_gitlab

        # Only rpm shipment — no image shipment; promote should still proceed with SHA-only patching
        mock_get_shipment_configs.return_value = {"rpm": MagicMock()}

        runtime = MagicMock()
        runtime.working_dir = Path("/tmp")
        runtime.dry_run = False
        runtime.logger = MagicMock()

        pipeline = PromotePipeline(runtime, group="openshift-4.19", assembly="4.19.0", signing_env="prod")

        payload_shas = {"x86_64": "sha256:abc123"}
        shipment_url = "https://gitlab.example.com/project/-/merge_requests/123"

        await pipeline.update_shipment_with_payload_shas(shipment_url, payload_shas)

        # IMAGE_ADVISORY/RPM_ADVISORY warnings should NOT appear — promote no longer handles them
        for call in runtime.logger.warning.call_args_list:
            self.assertNotIn("IMAGE_ADVISORY", str(call))
            self.assertNotIn("RPM_ADVISORY", str(call))

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.Github", side_effect=AssertionError("Unexpected GitHub access"))
    @patch.dict(os.environ, {"GITHUB_TOKEN": ""})
    async def test_update_qe_repo_dry_run_skips_github(self, mock_github: Mock, _):
        runtime = MagicMock(working_dir=Path("/tmp"), dry_run=True)
        pipeline = PromotePipeline(runtime, group="openshift-4.21", assembly="4.21.0", signing_env="stage")

        pipeline._update_qe_repo(
            release_name="4.21.0", release_jira="ART-1234", advisories={"image": 12345, "rpm": 67890}
        )

        mock_github.assert_not_called()
        pipeline._logger.info.assert_called_once_with("[DRY RUN] Would update QE release tests repo for %s", "4.21.0")

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.Github")
    @patch.dict(os.environ, {"GITHUB_TOKEN": "fake-token"})
    async def test_update_qe_repo_releases_is_none(self, mock_github: Mock, _):
        """
        Test _update_qe_repo handles TypeError when YAML contains 'releases:' with no value.
        When yaml.load returns {'releases': None}, attempting file_content['releases'][release_name]
        raises TypeError: 'NoneType' object does not support item assignment.
        """
        # given
        runtime = MagicMock()
        runtime.working_dir = Path("/tmp")
        runtime.dry_run = False

        pipeline = PromotePipeline(runtime, group="openshift-4.21", assembly="4.21.0", signing_env="prod")

        mock_upstream_repo = MagicMock()
        mock_fork_repo = MagicMock()
        mock_github.return_value.get_repo.side_effect = [mock_upstream_repo, mock_fork_repo]

        mock_fork_repo.get_branches.return_value = []
        mock_upstream_branch = MagicMock()
        mock_upstream_branch.commit.sha = "fake-sha"
        mock_upstream_repo.get_branch.return_value = mock_upstream_branch
        mock_fork_branch = MagicMock()
        mock_fork_branch.ref = "refs/heads/4.21.0"
        mock_fork_repo.create_git_ref.return_value = mock_fork_branch

        mock_release_content = MagicMock()
        mock_release_content.decoded_content = b"releases:"
        mock_upstream_repo.get_contents.return_value = mock_release_content

        mock_fork_file = MagicMock()
        mock_fork_file.sha = "file-sha"
        mock_fork_repo.get_contents.return_value = mock_fork_file

        # when
        pipeline._update_qe_repo(
            release_name="4.21.0", release_jira="ART-1234", advisories={"image": 12345, "rpm": 67890}
        )

        # then
        mock_fork_repo.create_git_ref.assert_called_once_with("refs/heads/4.21.0", "fake-sha")
        mock_fork_repo.update_file.assert_called_once()
        mock_upstream_repo.create_pull.assert_called_once_with(
            title="Add release 4.21.0", body="Add release 4.21.0", base="z-stream", head="openshift-bot:4.21.0"
        )
        mock_upstream_repo.create_pull.return_value.merge.assert_called_once_with()
        pipeline._logger.warning.assert_called_with("release file not in valid yaml format, overwrite with new value")

        call_args = mock_fork_repo.update_file.call_args
        written_content = call_args[0][2]  # Third positional argument is the content

        parsed_content = YAML(typ="safe").load(written_content)

        self.assertEqual(
            parsed_content,
            {
                "releases": {
                    "4.21.0": {
                        "advisories": {"image": 12345, "rpm": 67890},
                        "release_jira": "ART-1234",
                    },
                }
            },
        )

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.Github")
    @patch.dict(os.environ, {"GITHUB_TOKEN": "fake-token", "GITHUB_APP_ID": "12345"})
    async def test_update_qe_repo_uses_pat_with_app_credentials(self, mock_github: Mock, _):
        runtime = MagicMock(working_dir=Path("/tmp"), dry_run=False)
        pipeline = PromotePipeline(runtime, group="openshift-4.21", assembly="4.21.0", signing_env="prod")
        upstream_repo = MagicMock()
        fork_repo = MagicMock()
        mock_github.return_value.get_repo.side_effect = [upstream_repo, fork_repo]
        fork_repo.get_branches.return_value = []
        upstream_repo.get_branch.return_value.commit.sha = "fake-sha"
        upstream_repo.get_contents.return_value.decoded_content = b"releases: {}"
        fork_repo.get_contents.return_value.sha = "file-sha"

        pipeline._update_qe_repo("4.21.0", "ART-1234", {"rpm": 67890})

        mock_github.assert_called_once()
        self.assertEqual(mock_github.call_args.kwargs["auth"].token, "fake-token")
        self.assertEqual(mock_github.return_value.get_repo.call_count, 2)
        mock_github.return_value.get_repo.assert_any_call("openshift/release-tests")
        mock_github.return_value.get_repo.assert_any_call("openshift-bot/release-tests")
        fork_repo.create_git_ref.assert_called_once_with("refs/heads/4.21.0", "fake-sha")
        fork_repo.update_file.assert_called_once()
        upstream_repo.create_pull.assert_called_once_with(
            title="Add release 4.21.0", body="Add release 4.21.0", base="z-stream", head="openshift-bot:4.21.0"
        )
        upstream_repo.create_pull.return_value.add_to_labels.assert_called_once_with("lgtm", "approved")
        upstream_repo.create_pull.return_value.merge.assert_called_once_with()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.Github")
    @patch.dict(os.environ, {"GITHUB_APP_ID": "12345"})
    async def test_update_qe_repo_requires_pat(self, mock_github: Mock, _):
        runtime = MagicMock(working_dir=Path("/tmp"), dry_run=False)
        pipeline = PromotePipeline(runtime, group="openshift-4.21", assembly="4.21.0", signing_env="prod")

        for token in (None, ""):
            with self.subTest(token=token), patch.dict(os.environ):
                if token is None:
                    os.environ.pop("GITHUB_TOKEN", None)
                else:
                    os.environ["GITHUB_TOKEN"] = token
                with self.assertRaisesRegex(EnvironmentError, "GITHUB_TOKEN must be set"):
                    pipeline._update_qe_repo.__wrapped__(pipeline, "4.21.0", "ART-1234", {"rpm": 67890})

        mock_github.assert_not_called()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.exectools.cmd_assert_async")
    @patch("pyartcd.pipelines.promote.manifest_tool")
    async def test_push_manifest_list_uses_registry_config(
        self, manifest_tool: AsyncMock, cmd_assert_async: AsyncMock, _
    ):
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            dry_run=False,
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
            new_mail_client=MagicMock(),
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            runtime.working_dir = Path(temp_dir)
            pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")
            pipeline._registry_config = "/tmp/quay-auth.json"
            await pipeline.push_manifest_list("4.10.99", {"schemaVersion": 2})

            manifest_tool.assert_awaited_once_with(
                ["push", "from-spec", "--", str(Path(temp_dir) / "4.10.99.manifest-list.yaml")],
                False,
                auth_file="/tmp/quay-auth.json",
            )
            cmd_assert_async.assert_awaited_once()
            self.assertEqual(
                cmd_assert_async.await_args.args[0],
                [
                    "manifest-tool",
                    "--docker-cfg=/tmp/quay-auth.json",
                    "push",
                    "from-spec",
                    "--",
                    str(Path(temp_dir) / "4.10.99.manifest-list.yaml"),
                ],
            )

    @patch("pyartcd.pipelines.promote.RegistryConfig")
    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch(
        "pyartcd.pipelines.promote.util.load_releases_config",
        return_value={
            "releases": {
                "4.10.99": {
                    "assembly": {
                        "type": "standard",
                        "basis": {"assembly": "4.10.98"},
                        "issues": {
                            "targeted_fixes_only": True,
                            "include": [{"id": "OCPBUGS-85292"}, {"id": "OCPBUGS-99999"}],
                        },
                    }
                }
            }
        },
    )
    @patch(
        "pyartcd.pipelines.promote.util.load_group_config",
        return_value=Model(dict(arches=["x86_64", "s390x"], upgrades="4.10.98,4.9.99", advisories={"image": 2})),
    )
    async def test_run_skips_blocker_check_when_targeted_fixes_only_set(
        self, load_group_config: AsyncMock, load_releases_config: AsyncMock, _, __
    ):
        """Blocker bug check skipped when assembly has issues.targeted_fixes_only=true."""
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {
                    "url": JIRA_SERVER_URL,
                },
            },
            working_dir=Path("/path/to/working"),
            dry_run=False,
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = await PromotePipeline.create(
            runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod", skip_sigstore=True
        )
        pipeline.check_blocker_bugs = AsyncMock()
        pipeline._drop_empty_advisories = AsyncMock()
        pipeline.change_advisory_state_qe = AsyncMock()
        pipeline.get_advisory_info = AsyncMock(return_value={"id": 2, "errata_id": 2, "status": "QE"})

        # Pipeline will fail later (no live ID), but blocker check should already have been skipped
        with self.assertRaisesRegex(VerificationError, "Could not find live ID from image advisory"):
            await pipeline.run()

        pipeline.check_blocker_bugs.assert_not_called()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.exectools.cmd_gather_async")
    async def test_check_blocker_bugs_no_excluded_bugs(self, cmd_gather_async: AsyncMock, _):
        """Test that check_blocker_bugs works without excluded bugs."""
        runtime = MagicMock(
            config={
                "build_config": {
                    "ocp_build_data_url": "https://example.com/ocp-build-data.git",
                },
                "jira": {"url": JIRA_SERVER_URL},
            },
            dry_run=False,
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            runtime.working_dir = Path(temp_dir)
            pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")

            # Mock exectools.cmd_gather_async to return "Found 0 bugs"
            cmd_gather_async.return_value = ("", "Found 0 bugs: ", "")

            # Call check_blocker_bugs without excluded bug IDs
            await pipeline.check_blocker_bugs()

            # Verify the command does not include --exclude-bugs
            call_args = cmd_gather_async.call_args[0][0]
            self.assertIn("find-bugs:blocker", call_args)
            self.assertNotIn("--exclude-bugs", call_args)


class TestDoomsdayBackup(IsolatedAsyncioTestCase):
    def _make_pipeline(self, dry_run):
        runtime = MagicMock(
            config={},
            dry_run=dry_run,
            working_dir=Path("/tmp/promote-test"),
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
        )
        with patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None):
            return PromotePipeline(runtime, group="openshift-4.22", assembly="4.22.1", signing_env="prod")

    @patch("pyartcd.pipelines.promote.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_dry_run_does_not_start_backup_or_require_kubeconfig(self, cmd_gather_async):
        pipeline = self._make_pipeline(dry_run=True)
        with patch.dict(os.environ):
            os.environ.pop("ART_CLUSTER_ART_CD_PIPELINE_KUBECONFIG", None)
            await pipeline.ocp_doomsday_backup()

        cmd_gather_async.assert_not_awaited()

    @patch("pyartcd.pipelines.promote.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_production_starts_backup_with_art_cluster_kubeconfig(self, cmd_gather_async):
        pipeline = self._make_pipeline(dry_run=False)
        cmd_gather_async.return_value = (0, "", "")
        with patch.dict(os.environ, {"ART_CLUSTER_ART_CD_PIPELINE_KUBECONFIG": "/tmp/art-cd-kubeconfig"}):
            await pipeline.ocp_doomsday_backup()

        cmd_gather_async.assert_awaited_once()
        self.assertEqual(
            cmd_gather_async.call_args.args[0],
            "tkn pipeline start doomsday-pipeline --kubeconfig /tmp/art-cd-kubeconfig "
            "--param major=4.22 --param version=4.22.1 --pipeline-timeout 4h",
        )


class TestPromoteSigningTransport(IsolatedAsyncioTestCase):
    def _make_pipeline(self, signing_transport="umb", **kwargs):
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            dry_run=False,
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
            new_mail_client=MagicMock(return_value=AsyncMock()),
            working_dir=Path(tempfile.mkdtemp()),
        )
        return PromotePipeline(
            runtime,
            group="openshift-4.10",
            assembly="4.10.99",
            signing_env="prod",
            signing_transport=signing_transport,
            **kwargs,
        )

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    def test_direct_transport_is_stored(self, _):
        pipeline = self._make_pipeline(signing_transport="direct")

        self.assertEqual(pipeline.signing_transport, "direct")

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    def test_direct_transport_requires_direct_credentials_not_umb_credentials(self, _):
        pipeline = self._make_pipeline(
            signing_transport="direct",
            skip_sigstore=True,
            skip_build_microshift=True,
            skip_mirror_binaries=True,
        )

        with patch.dict(
            os.environ,
            {
                "JIRA_TOKEN": "jira-token",
                "QUAY_PASSWORD": "quay-password",
                "REDIS_SERVER_PASSWORD": "redis-password",
                "DIRECT_SIGNING_KEYTAB": "/path/to/signing-keytab",
                "DIRECT_SIGNING_PRINCIPAL": "ocp-art-signing-prod@IPA.REDHAT.COM",
            },
            clear=True,
        ):
            pipeline.check_environment_variables()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.create_signatory")
    async def test_sign_artifacts_uses_direct_transport(self, create_signatory, _):
        pipeline = self._make_pipeline(signing_transport="direct")
        signatory = AsyncMock()
        create_signatory.return_value = signatory

        await pipeline.sign_artifacts("4.10.99", "ocp", {}, [])

        create_signatory.assert_called_once_with(
            "direct",
            signing_env="prod",
            sig_keyname="redhatrelease2",
            cert_file=None,
            key_file=None,
        )


class TestDropAdvisory(IsolatedAsyncioTestCase):
    """Tests for the reusable drop_advisory function."""

    @patch("pyartcd.pipelines.advisory_drop.exectools.cmd_assert_async", new_callable=AsyncMock)
    async def test_drop_advisory_runs_repair_and_drop(self, cmd_assert_async: AsyncMock):
        await drop_advisory(group="openshift-4.10", advisory=12345, env={"FOO": "bar"})

        self.assertEqual(cmd_assert_async.await_count, 2)
        repair_cmd = cmd_assert_async.call_args_list[0][0][0]
        self.assertIn("repair-bugs", repair_cmd)
        self.assertIn("--advisory", repair_cmd)
        self.assertIn("12345", repair_cmd)
        self.assertIn("--group", repair_cmd)
        self.assertIn("openshift-4.10", repair_cmd)

        drop_cmd = cmd_assert_async.call_args_list[1][0][0]
        self.assertIn("advisory-drop", drop_cmd)
        self.assertIn("12345", drop_cmd)

        # Verify env is propagated to both calls
        expected_env = {"FOO": "bar"}
        for call in cmd_assert_async.call_args_list:
            self.assertEqual(call[1]["env"], expected_env)

    @patch("pyartcd.pipelines.advisory_drop.exectools.cmd_assert_async", new_callable=AsyncMock)
    async def test_drop_advisory_dry_run(self, cmd_assert_async: AsyncMock):
        await drop_advisory(group="openshift-4.10", advisory=12345, dry_run=True)
        cmd_assert_async.assert_not_called()


class TestCheckAndDropEmptyAdvisory(IsolatedAsyncioTestCase):
    """Tests for PromotePipeline._check_and_drop_empty_advisory."""

    def _make_pipeline(self, dry_run=False):
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            dry_run=dry_run,
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            runtime.working_dir = Path(temp_dir)
        return PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.get_builds")
    @patch("pyartcd.pipelines.promote.drop_advisory", new_callable=AsyncMock)
    async def test_advisory_with_builds_is_not_dropped(self, mock_drop: AsyncMock, mock_get_builds: Mock, _):
        pipeline = self._make_pipeline()
        mock_get_builds.return_value = {"RHEL-8-OSE-4.10": {"builds": [{"nvr-1.0-1.el8": {}}]}}

        result = await pipeline._check_and_drop_empty_advisory("rpm", 12345)

        self.assertFalse(result)
        mock_drop.assert_not_called()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.get_builds")
    @patch("pyartcd.pipelines.promote.drop_advisory", new_callable=AsyncMock)
    async def test_empty_advisory_is_dropped(self, mock_drop: AsyncMock, mock_get_builds: Mock, _):
        pipeline = self._make_pipeline()
        mock_get_builds.return_value = {}

        result = await pipeline._check_and_drop_empty_advisory("rpm", 12345)

        self.assertTrue(result)
        mock_drop.assert_awaited_once_with(
            group="openshift-4.10",
            advisory=12345,
            env=pipeline._elliott_env_vars,
            dry_run=False,
        )

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.get_builds")
    @patch("pyartcd.pipelines.promote.drop_advisory", new_callable=AsyncMock)
    async def test_empty_pv_builds_is_dropped(self, mock_drop: AsyncMock, mock_get_builds: Mock, _):
        """Product versions present but with empty build lists should be treated as empty."""
        pipeline = self._make_pipeline()
        mock_get_builds.return_value = {"RHEL-8-OSE-4.10": {"builds": []}}

        result = await pipeline._check_and_drop_empty_advisory("rhcos", 67890)

        self.assertTrue(result)
        mock_drop.assert_awaited_once()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.get_builds")
    @patch("pyartcd.pipelines.promote.drop_advisory", new_callable=AsyncMock)
    async def test_dry_run_passes_through(self, mock_drop: AsyncMock, mock_get_builds: Mock, _):
        pipeline = self._make_pipeline(dry_run=True)
        mock_get_builds.return_value = {}

        result = await pipeline._check_and_drop_empty_advisory("rpm", 12345)

        self.assertTrue(result)
        mock_drop.assert_awaited_once_with(
            group="openshift-4.10",
            advisory=12345,
            env=pipeline._elliott_env_vars,
            dry_run=True,
        )


class TestDropEmptyAdvisories(IsolatedAsyncioTestCase):
    """Tests for PromotePipeline._drop_empty_advisories."""

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_drops_rpm_and_rhcos_when_empty(self, _):
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            dry_run=False,
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            runtime.working_dir = Path(temp_dir)
        pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")
        pipeline._check_and_drop_empty_advisory = AsyncMock(return_value=True)
        # Cross-reference cleanup (including a real Errata Tool lookup via get_errata_live_id)
        # is exercised separately in TestFixDocsAfterAdvisoryDrop; stub it out here so this test
        # stays focused on _drop_empty_advisories's own bookkeeping and doesn't make a real,
        # slow (and here, doomed-to-fail) network call to the Errata Tool.
        pipeline._fix_docs_after_advisory_drop = AsyncMock()

        advisories = {"rpm": 100, "image": 200, "extras": 300, "rhcos": 400}
        await pipeline._drop_empty_advisories(advisories)

        # Only rpm and rhcos should be checked
        pipeline._check_and_drop_empty_advisory.assert_any_await("rpm", 100)
        pipeline._check_and_drop_empty_advisory.assert_any_await("rhcos", 400)
        self.assertEqual(pipeline._check_and_drop_empty_advisory.await_count, 2)

        # Dropped advisories removed from dict
        self.assertNotIn("rpm", advisories)
        self.assertNotIn("rhcos", advisories)
        # Others untouched
        self.assertEqual(advisories["image"], 200)
        self.assertEqual(advisories["extras"], 300)

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_skips_missing_or_invalid_advisories(self, _):
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            dry_run=False,
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            runtime.working_dir = Path(temp_dir)
        pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")
        pipeline._check_and_drop_empty_advisory = AsyncMock()

        advisories = {"image": 200, "extras": 300}
        await pipeline._drop_empty_advisories(advisories)

        pipeline._check_and_drop_empty_advisory.assert_not_called()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_error_does_not_prevent_qe_attempt(self, _):
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            dry_run=False,
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            runtime.working_dir = Path(temp_dir)
        pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")
        pipeline._check_and_drop_empty_advisory = AsyncMock(side_effect=RuntimeError("API error"))

        advisories = {"rpm": 100, "image": 200}
        await pipeline._drop_empty_advisories(advisories)

        # Advisory should NOT be removed since the check failed
        self.assertEqual(advisories["rpm"], 100)
        # Slack notification should have been sent
        pipeline._slack_client.say_in_thread.assert_called()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_slack_failure_does_not_abort_processing(self, _):
        """Slack notification failure in error handler must not abort advisory processing."""
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            dry_run=False,
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            runtime.working_dir = Path(temp_dir)
        pipeline = PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")
        pipeline._check_and_drop_empty_advisory = AsyncMock(side_effect=RuntimeError("API error"))
        pipeline._slack_client.say_in_thread = AsyncMock(side_effect=RuntimeError("Slack down"))

        advisories = {"rpm": 100, "rhcos": 200, "image": 300}
        await pipeline._drop_empty_advisories(advisories)

        # Both rpm and rhcos should still be present (not dropped, check failed)
        self.assertEqual(advisories["rpm"], 100)
        self.assertEqual(advisories["rhcos"], 200)
        self.assertEqual(advisories["image"], 300)


class TestFixDocsAfterAdvisoryDrop(IsolatedAsyncioTestCase):
    """Tests for PromotePipeline._fix_docs_after_advisory_drop and _fix_docs_after_rpm_drop."""

    def _make_pipeline(self, dry_run=False):
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            dry_run=dry_run,
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
        )
        runtime.working_dir = Path(tempfile.mkdtemp())
        return PromotePipeline(runtime, group="openshift-4.10", assembly="4.10.99", signing_env="prod")

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_rhcos_drop_is_noop(self, _):
        pipeline = self._make_pipeline()
        pipeline._fix_docs_after_rpm_drop = AsyncMock()

        await pipeline._fix_docs_after_advisory_drop(
            dropped_impetus="rhcos",
            dropped_advisory=67890,
            sibling_advisory_ids={"image": 100},
            shipment_url=None,
        )

        pipeline._fix_docs_after_rpm_drop.assert_not_called()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_rpm_drop_delegates_to_rpm_helper(self, _):
        pipeline = self._make_pipeline()
        pipeline._fix_docs_after_rpm_drop = AsyncMock()

        await pipeline._fix_docs_after_advisory_drop(
            dropped_impetus="rpm",
            dropped_advisory=12345,
            sibling_advisory_ids={"image": 200, "rhcos": 400},
            shipment_url="https://gitlab.example.com/group/project/-/merge_requests/42",
        )

        pipeline._fix_docs_after_rpm_drop.assert_awaited_once_with(
            12345,
            {"image": 200, "rhcos": 400},
            "https://gitlab.example.com/group/project/-/merge_requests/42",
        )

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.strip_et_advisory_rpm_reference", return_value=True)
    @patch("pyartcd.pipelines.promote.get_errata_live_id", return_value="RHBA-2026:44227")
    async def test_rpm_drop_strips_et_advisories(self, mock_live_id, mock_strip, _):
        pipeline = self._make_pipeline()

        await pipeline._fix_docs_after_rpm_drop(
            rpm_advisory=12345,
            sibling_advisory_ids={"image": 200, "rhcos": 400},
            shipment_url=None,
        )

        mock_live_id.assert_called_once_with(12345)
        # Should strip from image and rhcos
        self.assertEqual(mock_strip.call_count, 2)
        calls = {c.args[0] for c in mock_strip.call_args_list}
        self.assertEqual(calls, {200, 400})

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.strip_et_advisory_rpm_reference", return_value=False)
    @patch("pyartcd.pipelines.promote.get_errata_live_id", return_value="RHBA-2026:44227")
    async def test_rpm_drop_skips_absent_sibling(self, mock_live_id, mock_strip, _):
        """If rhcos advisory is absent (0 or missing), don't attempt to strip it."""
        pipeline = self._make_pipeline()

        await pipeline._fix_docs_after_rpm_drop(
            rpm_advisory=12345,
            sibling_advisory_ids={"image": 200},
            shipment_url=None,
        )

        # Only image should be stripped (rhcos absent)
        self.assertEqual(mock_strip.call_count, 1)
        self.assertEqual(mock_strip.call_args.args[0], 200)

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.get_errata_live_id", side_effect=Exception("ET unreachable"))
    async def test_rpm_drop_aborts_on_name_resolution_failure(self, mock_live_id, _):
        """If we can't resolve the RPM advisory name, log and return (no strip attempts)."""
        pipeline = self._make_pipeline()

        # Should not raise
        await pipeline._fix_docs_after_rpm_drop(
            rpm_advisory=12345,
            sibling_advisory_ids={"image": 200},
            shipment_url=None,
        )

        mock_live_id.assert_called_once_with(12345)

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.strip_advisory_cross_reference", return_value="stripped content")
    @patch("pyartcd.pipelines.promote.strip_et_advisory_rpm_reference", return_value=False)
    @patch("pyartcd.pipelines.promote.get_errata_live_id", return_value="RHBA-2026:44227")
    async def test_rpm_drop_updates_shipment_mr_yaml(self, mock_live_id, mock_strip_et, mock_strip_ref, _):
        pipeline = self._make_pipeline()

        # Minimal valid shipment YAML with a releaseNotes.description containing the RPM URL.
        # strip_advisory_cross_reference is mocked, so the description content just needs to be non-empty.
        shipment_yaml_bytes = (
            b"shipment:\n"
            b"  data:\n"
            b"    releaseNotes:\n"
            b"      description: |\n"
            b"        Advisory text. See the following advisory for the RPM packages:\n"
            b"\n"
            b"        https://access.redhat.com/errata/RHBA-2026:44227\n"
        )

        mock_file = MagicMock()
        mock_file.decode.return_value = shipment_yaml_bytes
        mock_file.save = MagicMock()

        mock_source_project = MagicMock()
        mock_source_project.files.get.return_value = mock_file

        mock_mr = MagicMock()
        mock_mr.source_branch = "shipment-branch"
        mock_mr.source_project_id = 99

        mock_diff_entry = MagicMock()
        mock_diff_entry.diffs = [
            {"new_path": "shipment/openshift/openshift-4.10/image.yaml"},
            {"new_path": "shipment/openshift/openshift-4.10/extras.yaml"},
        ]
        mock_diff_info = MagicMock()
        mock_mr.diffs.list.return_value = [mock_diff_info]
        mock_mr.diffs.get.return_value = mock_diff_entry

        mock_project = MagicMock()
        mock_project.mergerequests.get.return_value = mock_mr

        mock_gl = MagicMock()
        mock_gl.get_project.side_effect = [mock_project, mock_source_project]

        with patch("pyartcd.pipelines.promote.GitLabClient") as mock_gl_cls:
            mock_gl_cls.from_url.return_value = mock_gl

            await pipeline._fix_docs_after_rpm_drop(
                rpm_advisory=12345,
                sibling_advisory_ids={"image": 200},
                shipment_url="https://gitlab.example.com/group/project/-/merge_requests/42",
            )

        # strip_advisory_cross_reference called once per file (for the description field)
        self.assertEqual(mock_strip_ref.call_count, 2)
        # Both files saved to MR branch
        self.assertEqual(mock_file.save.call_count, 2)

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.strip_advisory_cross_reference", return_value="stripped content")
    @patch("pyartcd.pipelines.promote.strip_et_advisory_rpm_reference", return_value=False)
    @patch("pyartcd.pipelines.promote.get_errata_live_id", return_value="RHBA-2026:44227")
    async def test_rpm_drop_dry_run_does_not_save_shipment_mr(self, mock_live_id, mock_strip_et, mock_strip_ref, _):
        pipeline = self._make_pipeline(dry_run=True)

        shipment_yaml_bytes = (
            b"shipment:\n"
            b"  data:\n"
            b"    releaseNotes:\n"
            b"      description: |\n"
            b"        Advisory text. See the following advisory for the RPM packages:\n"
            b"\n"
            b"        https://access.redhat.com/errata/RHBA-2026:44227\n"
        )

        mock_file = MagicMock()
        mock_file.decode.return_value = shipment_yaml_bytes
        mock_file.save = MagicMock()

        mock_source_project = MagicMock()
        mock_source_project.files.get.return_value = mock_file

        mock_mr = MagicMock()
        mock_mr.source_branch = "shipment-branch"
        mock_mr.source_project_id = 99

        mock_diff_entry = MagicMock()
        mock_diff_entry.diffs = [
            {"new_path": "shipment/openshift/openshift-4.10/image.yaml"},
        ]
        mock_diff_info = MagicMock()
        mock_mr.diffs.list.return_value = [mock_diff_info]
        mock_mr.diffs.get.return_value = mock_diff_entry

        mock_project = MagicMock()
        mock_project.mergerequests.get.return_value = mock_mr

        mock_gl = MagicMock()
        mock_gl.get_project.side_effect = [mock_project, mock_source_project]

        with patch("pyartcd.pipelines.promote.GitLabClient") as mock_gl_cls:
            mock_gl_cls.from_url.return_value = mock_gl

            await pipeline._fix_docs_after_rpm_drop(
                rpm_advisory=12345,
                sibling_advisory_ids={"image": 200},
                shipment_url="https://gitlab.example.com/group/project/-/merge_requests/42",
            )

        mock_file.save.assert_not_called()


class TestCreateCincinnatiPrs(IsolatedAsyncioTestCase):
    def _make_pipeline(self):
        runtime = MagicMock(
            config={
                "build_config": {"ocp_build_data_url": "https://example.com/ocp-build-data.git"},
                "jira": {"url": JIRA_SERVER_URL},
            },
            dry_run=False,
            logger=MagicMock(),
            new_slack_client=MagicMock(return_value=AsyncMock()),
        )
        runtime.working_dir = Path(tempfile.mkdtemp())
        pipeline = PromotePipeline(runtime, group="openshift-4.14", assembly="4.14.76", signing_env="prod")
        pipeline.skip_ota_notification = True
        return pipeline

    async def _run(self, assembly_type, release_info):
        """Run create_cincinnati_prs with a mocked GitHub repo and return the PR body.

        :param assembly_type: AssemblyTypes value of the release
        :param release_info: release data dict as built by the promote pipeline
        """
        pipeline = self._make_pipeline()
        repo = MagicMock()
        repo.get_branches.return_value = []
        repo.get_contents.return_value.decoded_content = b"name: candidate"
        repo.get_branch.return_value.commit.sha = "fake-sha"
        with (
            patch("pyartcd.pipelines.promote.Github") as mock_github,
            patch.dict(os.environ, {"GITHUB_APP_ID": "12345", "GITHUB_TOKEN": "fake-token"}),
        ):
            mock_github.return_value.get_repo.return_value = repo
            await pipeline.create_cincinnati_prs(assembly_type, release_info)

        mock_github.assert_called_once()
        self.assertEqual(mock_github.call_args.kwargs["auth"].token, "fake-token")
        mock_github.return_value.get_repo.assert_called_once_with("openshift/cincinnati-graph-data")
        repo.create_git_ref.assert_called_once_with(f"refs/heads/pr_candidate_{release_info['name']}", "fake-sha")
        return repo.create_pull.call_args.kwargs["body"]

    @staticmethod
    def _release_info(**extra):
        info = {"name": "4.14.76", "content": {"x86_64": {}}, "justifications": []}
        info.update(extra)
        return info

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    @patch("pyartcd.pipelines.promote.Github")
    @patch.dict(os.environ, {"GITHUB_APP_ID": "12345", "GITHUB_TOKEN": ""})
    async def test_requires_pat_with_app_credentials(self, mock_github: Mock, _):
        pipeline = self._make_pipeline()

        with self.assertRaisesRegex(EnvironmentError, "GITHUB_TOKEN must be set"):
            await pipeline.create_cincinnati_prs(AssemblyTypes.STANDARD, self._release_info())

        mock_github.assert_not_called()

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_errata_advisory(self, _):
        body = await self._run(AssemblyTypes.STANDARD, self._release_info(advisory=12345))
        self.assertIn("https://errata.devel.redhat.com/advisory/12345", body)
        self.assertNotIn("hotfix", body)

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_shipment_live_url_without_advisory(self, _):
        live_url = "https://access.redhat.com/errata/RHSA-2026:82785"
        body = await self._run(AssemblyTypes.STANDARD, self._release_info(live_url=live_url))
        self.assertIn(f"the associated advisory is {live_url} .", body)
        self.assertNotIn("hotfix", body)

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_candidate_without_advisory(self, _):
        body = await self._run(AssemblyTypes.CANDIDATE, self._release_info())
        self.assertIn("This is a release candidate", body)

    @patch("pyartcd.jira_client.JIRAClient.from_url", return_value=None)
    async def test_no_advisory_falls_back_to_hotfix(self, _):
        body = await self._run(AssemblyTypes.STANDARD, self._release_info())
        self.assertIn("Promoting a hotfix release", body)


class TestPromoteInstallerTrigger(IsolatedAsyncioTestCase):
    def setUp(self):
        """Set up deterministic promotion state and isolate external services."""
        self.pipeline = PromotePipeline.__new__(PromotePipeline)
        self.pipeline.runtime = Mock(dry_run=False)
        self.pipeline.group = "openshift-4.22"
        self.pipeline._logger = Mock()
        self.pipeline._slack_client = AsyncMock()

    @patch('pyartcd.pipelines.promote.trigger_installer_build', new_callable=AsyncMock)
    async def test_selects_amd64_digest_from_multi_only_promotion(self, trigger):
        """Verify selects amd64 digest from multi only promotion."""
        await self.pipeline._trigger_installer_build(
            {
                'multi': {
                    'image': 'quay.io/example/release:4.22.1-multi',
                    'manifests': [
                        {'platform': {'os': 'linux', 'architecture': 'arm64'}, 'digest': 'sha256:' + 'b' * 64},
                        {'platform': {'os': 'linux', 'architecture': 'amd64'}, 'digest': 'sha256:' + 'a' * 64},
                    ],
                },
            }
        )
        trigger.assert_awaited_once_with('quay.io/example/release@sha256:' + 'a' * 64, dry_run=False)

    @patch('pyartcd.pipelines.promote.trigger_installer_build', new_callable=AsyncMock)
    async def test_prefers_homogeneous_payload(self, trigger):
        """Verify prefers homogeneous payload."""
        await self.pipeline._trigger_installer_build(
            {
                'x86_64': {'image': 'quay.io/example/release:4.22.1-x86_64', 'digest': 'sha256:' + 'a' * 64},
                'multi': {'image': 'quay.io/example/release:4.22.1-multi'},
            }
        )
        trigger.assert_awaited_once_with('quay.io/example/release@sha256:' + 'a' * 64, dry_run=False)

    @patch('pyartcd.pipelines.promote.trigger_installer_build', new_callable=AsyncMock)
    async def test_no_amd64_payload_does_not_submit(self, trigger):
        """Verify no amd64 payload does not submit."""
        await self.pipeline._trigger_installer_build({'aarch64': {'image': 'quay.io/example/release:arm64'}})
        trigger.assert_not_awaited()

    @patch('pyartcd.pipelines.promote.trigger_installer_build', new_callable=AsyncMock)
    async def test_submission_failure_reports_manual_recovery_without_retry(self, trigger):
        """Verify submission failure reports manual recovery without retry."""
        trigger.side_effect = RuntimeError('Forbidden')
        await self.pipeline._trigger_installer_build(
            {
                'x86_64': {'image': 'quay.io/example/release:4.22.1-x86_64', 'digest': 'sha256:' + 'a' * 64},
            }
        )
        trigger.assert_awaited_once()
        self.pipeline._slack_client.say_in_thread.assert_awaited_once()
        self.assertIn('manual', self.pipeline._slack_client.say_in_thread.await_args.args[0].lower())

    @patch('pyartcd.pipelines.promote.trigger_installer_build', new_callable=AsyncMock)
    async def test_notification_failure_does_not_retry_or_fail_completed_promotion(self, trigger):
        """Verify notification failure does not retry or fail completed promotion."""
        trigger.return_value = 'installer-run'
        self.pipeline._slack_client.say_in_thread.side_effect = RuntimeError('Slack unavailable')
        await self.pipeline._trigger_installer_build(
            {
                'x86_64': {'image': 'quay.io/example/release:4.22.1-x86_64', 'digest': 'sha256:' + 'a' * 64},
            }
        )
        trigger.assert_awaited_once()
        self.pipeline._slack_client.say_in_thread.assert_awaited_once()

    @patch('pyartcd.pipelines.promote.trigger_installer_build', new_callable=AsyncMock)
    async def test_dry_run_does_not_inspect_unpublished_placeholder_payload(self, trigger):
        """Verify dry run does not inspect unpublished placeholder payload."""
        self.pipeline.runtime.dry_run = True
        await self.pipeline._trigger_installer_build(
            {
                'multi': {
                    'image': 'quay.io/example/release:4.22.1-multi',
                    'digest': 'fake:deadbeef-multi',
                    'manifests': [{'platform': {'os': 'linux', 'architecture': 'amd64'}, 'digest': 'fake:deadbeef'}],
                },
            }
        )
        trigger.assert_not_awaited()
        self.pipeline._slack_client.say_in_thread.assert_not_awaited()


class TestPromoteBinariesCdnTrigger(IsolatedAsyncioTestCase):
    def _pipeline(self):
        runtime = MagicMock(dry_run=True)
        pipeline = PromotePipeline.__new__(PromotePipeline)
        pipeline.runtime = runtime
        pipeline.group = "openshift-4.22"
        pipeline.assembly = "4.22.18"
        pipeline._logger = MagicMock()
        pipeline._binaries_cdn_enabled = True
        return pipeline

    @patch("pyartcd.pipelines.promote.jenkins.start_binaries_cdn_release")
    def test_trigger_skipped_when_binaries_cdn_disabled(self, start_binaries_cdn_release):
        pipeline = self._pipeline()
        pipeline._binaries_cdn_enabled = False
        pipeline._trigger_binaries_cdn_release("4.22.18", "ocp")
        start_binaries_cdn_release.assert_not_called()
        pipeline._logger.error.assert_not_called()

    @patch("pyartcd.pipelines.promote.jenkins.start_binaries_cdn_release")
    def test_trigger_queues_job_without_blocking(self, start_binaries_cdn_release):
        pipeline = self._pipeline()
        pipeline._trigger_binaries_cdn_release("4.22.18", "ocp")
        self.assertEqual(
            start_binaries_cdn_release.call_args_list,
            [
                mock_call(
                    binary=binary,
                    build_version="4.22",
                    assembly="4.22.18",
                    release_name="4.22.18",
                    client_type="ocp",
                    dry_run=True,
                    block_until_building=False,
                )
                for binary in constants.CDN_BINARIES
            ],
        )

    @patch("pyartcd.pipelines.promote.jenkins.start_binaries_cdn_release", side_effect=RuntimeError("jenkins down"))
    def test_trigger_failure_only_logs_error(self, _):
        pipeline = self._pipeline()
        pipeline._trigger_binaries_cdn_release("4.23.0-ec.1", "ocp-dev-preview")
        self.assertEqual(pipeline._logger.error.call_count, len(constants.CDN_BINARIES))

    @patch("pyartcd.pipelines.promote.jenkins.start_binaries_cdn_release")
    def test_trigger_skips_unparsable_group(self, start_binaries_cdn_release):
        pipeline = self._pipeline()
        pipeline.group = "not-a-version"
        pipeline._trigger_binaries_cdn_release("4.22.18", "ocp")
        start_binaries_cdn_release.assert_not_called()
        pipeline._logger.error.assert_called_once()
