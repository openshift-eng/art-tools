import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from threading import Event
from unittest.mock import AsyncMock, MagicMock, call, create_autospec, patch

from artcommonlib.assembly import AssemblyTypes
from artcommonlib.conforma import resolve_stage_policy
from artcommonlib.constants import RHCOS_IMAGE_REPO
from artcommonlib.konflux.konflux_build_record import (
    ArtifactType,
    Engine,
    KonfluxBuildOutcome,
    KonfluxBuildRecord,
)
from artcommonlib.pipeline_report import ComponentReport
from artcommonlib.variants import BuildVariant
from doozerlib.backend.konflux_image_builder import (
    KonfluxImageBuilder,
    KonfluxImageBuilderConfig,
    KonfluxImageBuildError,
    _normalize_version,
)
from doozerlib.backend.konflux_post_build import KonfluxPostBuildError, RhcosNodeImagePostBuild
from doozerlib.backend.pipelinerun_utils import PipelineRunInfo
from doozerlib.util import GolangBuilderComponentNameError, konflux_golang_builder_component_name
from parameterized import parameterized


class TestKonfluxImageBuilder(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        environment = patch.dict(os.environ, {'ART_FIRESTORE_ENABLED': 'true'})
        environment.start()
        self.addCleanup(environment.stop)

        firestore_patcher = patch('artcommonlib.firestore._get_client')
        self.firestore_client = firestore_patcher.start().return_value
        self.addCleanup(firestore_patcher.stop)

        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.konflux_client_patcher = patch("doozerlib.backend.konflux_image_builder.KonfluxClient.from_kubeconfig")
        self.mock_konflux_client_factory = self.konflux_client_patcher.start()
        self.addCleanup(self.konflux_client_patcher.stop)

        self.mock_konflux_client = MagicMock()
        self.mock_konflux_client_factory.return_value = self.mock_konflux_client
        self.mock_konflux_client.resource_url.return_value = "https://example.com/pipelinerun"

        self.builder = KonfluxImageBuilder(
            KonfluxImageBuilderConfig(
                base_dir=Path(self.temp_dir.name),
                group_name="openshift-4.17",
                namespace="test-namespace",
                plr_template="test-template",
                build_priority="5",
                ec_policy_configuration=resolve_stage_policy("ocp"),
            )
        )

    def _metadata(self):
        metadata = MagicMock()
        metadata.distgit_key = "test-image"
        metadata.qualified_key = "containers/test-image"
        metadata.image_name_short = "test-image"
        metadata.is_olm_operator = False
        metadata.build_status = False
        metadata.build_event = MagicMock()
        metadata.runtime = MagicMock()
        metadata.runtime.assembly = "test-assembly"
        metadata.runtime.assembly_type = AssemblyTypes.STANDARD
        metadata.runtime.variant = BuildVariant.OCP
        metadata.runtime.konflux_db = MagicMock()

        metadata.runtime.konflux_db.get_latest_build = AsyncMock(return_value=None)
        metadata.runtime.group_config.get.side_effect = lambda key, default=None: default
        metadata.runtime.group_config.software_lifecycle.phase = "release"
        metadata.config.konflux.get.return_value = False
        metadata.for_release = True
        metadata.get_latest_build = AsyncMock(return_value=None)
        metadata.get_konflux_build_attempts.return_value = 1
        metadata.get_arches.return_value = ["x86_64"]
        metadata.get_konflux_network_mode.return_value = "open"
        metadata.is_base_image.return_value = False
        metadata.should_trigger_base_image_release.return_value = False
        metadata.should_create_golang_builder_shipment.return_value = False
        metadata.is_golang_builder = MagicMock(return_value=False)
        return metadata

    async def test_build_signals_dependents_when_report_cleanup_is_cancelled(self):
        metadata = self._metadata()
        metadata.build_event = asyncio.Event()
        report = create_autospec(ComponentReport, instance=True)
        report.configure_checks.side_effect = ValueError('Preparation failed')
        report.finish_checks.side_effect = asyncio.CancelledError('Cleanup cancelled')
        reporter = MagicMock()
        reporter.component.return_value = report

        with patch('doozerlib.backend.konflux_image_builder.get_reporter', return_value=reporter):
            with self.assertRaises(asyncio.CancelledError):
                await self.builder.build(metadata)

        report.finish_checks.assert_awaited_once()
        self.assertTrue(metadata.build_event.is_set())

    @parameterized.expand(
        [
            ('base', True, False, False),
            ('embargoed_base', True, True, False),
            ('ordinary', False, False, False),
            ('overlay_base', True, True, True),
            ('overlay_ordinary', False, True, True),
        ]
    )
    async def test_declares_required_release_before_building(self, _name, base, embargoed, overlay):
        metadata = self._metadata()
        metadata.runtime.assembly_type = AssemblyTypes.OVERLAY if overlay else AssemblyTypes.STANDARD
        metadata.should_trigger_base_image_release.return_value = base
        dest_dir = self.builder._config.base_dir / metadata.qualified_key
        dest_dir.mkdir(parents=True)
        report = create_autospec(ComponentReport, instance=True)
        reporter = MagicMock()
        reporter.component.return_value = report
        with (
            patch('doozerlib.backend.konflux_image_builder.get_reporter', return_value=reporter),
            patch('doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir', new=AsyncMock()),
            patch.object(self.builder, '_parse_dockerfile', return_value=('uuid', 'image', '1.0', 'release')),
            patch('doozerlib.backend.konflux_image_builder.is_release_embargoed', return_value=embargoed),
            patch.object(
                self.builder, '_get_successful_image_build_by_nvr', side_effect=ValueError('stop preparation')
            ),
        ):
            with self.assertRaisesRegex(ValueError, 'stop preparation'):
                await self.builder.build(metadata)
        effective = report.configure_checks.await_args.args[0]
        self.assertEqual(report.configure_checks.await_args_list[0].kwargs['release_required'], None if base else False)
        required = base and (overlay or not embargoed)
        self.assertEqual(any(check['kind'] == 'release' for check in effective), required)
        self.assertEqual(report.configure_checks.await_args.kwargs['release_required'], required)
        report.observe.assert_not_awaited()

    @parameterized.expand(
        [('public', '1.p2', False, True), ('embargoed', '1.p3', False, False), ('overlay', '1.p3', True, True)]
    )
    async def test_release_applicability_survives_missing_uuid_tag(self, _name, release, overlay, required):
        metadata = self._metadata()
        metadata.runtime.assembly_type = AssemblyTypes.OVERLAY if overlay else AssemblyTypes.STANDARD
        metadata.should_trigger_base_image_release.return_value = True
        dest_dir = self.builder._config.base_dir / metadata.qualified_key
        dest_dir.mkdir(parents=True)
        (dest_dir / 'Dockerfile').write_text(f'FROM scratch\nLABEL release="{release}"\n')
        report = create_autospec(ComponentReport, instance=True)
        reporter = MagicMock()
        reporter.component.return_value = report
        with (
            patch('doozerlib.backend.konflux_image_builder.get_reporter', return_value=reporter),
            patch('doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir', new=AsyncMock()),
        ):
            with self.assertRaisesRegex(ValueError, '__doozer_uuid_tag'):
                await self.builder.build(metadata)
        self.assertEqual(report.configure_checks.await_args.kwargs['release_required'], required)
        self.assertEqual(
            any(check['kind'] == 'release' for check in report.configure_checks.await_args.args[0]), required
        )

    async def test_source_failure_leaves_release_requirement_unknown(self):
        metadata = self._metadata()
        metadata.should_trigger_base_image_release.return_value = True
        dest_dir = self.builder._config.base_dir / metadata.qualified_key
        dest_dir.mkdir(parents=True)
        report = create_autospec(ComponentReport, instance=True)
        reporter = MagicMock()
        reporter.component.return_value = report
        with (
            patch('doozerlib.backend.konflux_image_builder.get_reporter', return_value=reporter),
            patch(
                'doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir',
                new=AsyncMock(side_effect=IOError('source unavailable')),
            ),
        ):
            with self.assertRaisesRegex(IOError, 'source unavailable'):
                await self.builder.build(metadata)
        self.assertIsNone(report.configure_checks.await_args.kwargs['release_required'])
        self.assertFalse(any(check['kind'] == 'release' for check in report.configure_checks.await_args.args[0]))

    @patch.dict("os.environ", {"RHCOS_QUAY_AUTH_FILE": "/tmp/rhcos-auth.json"}, clear=False)
    def test_registry_auth_file_for_image_uses_rhcos_credentials_only_for_rhcos_repo(self):
        self.builder._config.registry_auth_file = "/tmp/merged-auth.json"

        with patch("pathlib.Path.is_file", return_value=True):
            self.assertEqual(
                self.builder._registry_auth_file_for_image(
                    "quay.io/redhat-user-workloads/ocp-art-tenant/art-rhcos-images@sha256:digest"
                ),
                "/tmp/rhcos-auth.json",
            )
        self.assertEqual(
            self.builder._registry_auth_file_for_image(
                "quay.io/redhat-user-workloads/ocp-art-tenant/art-images@sha256:digest"
            ),
            "/tmp/merged-auth.json",
        )

    @patch.dict("os.environ", {"RHCOS_QUAY_AUTH_FILE": "/tmp/rhcos-auth.json"}, clear=False)
    async def test_source_image_signature_uses_image_specific_registry_auth(self):
        self.builder._config.registry_auth_file = "/tmp/merged-auth.json"
        source_images = (
            (
                "quay.io/redhat-user-workloads/ocp-art-tenant/art-rhcos-images@sha256:digest",
                "/tmp/rhcos-auth.json",
            ),
            ("quay.io/redhat-user-workloads/ocp-art-tenant/art-images@sha256:digest", "/tmp/merged-auth.json"),
        )

        with (
            patch("pathlib.Path.is_file", return_value=True),
            patch("doozerlib.backend.konflux_image_builder.fetch_slsa_attestation", new_callable=AsyncMock) as fetch,
            patch("doozerlib.backend.konflux_image_builder.get_konflux_data", new_callable=AsyncMock) as signature,
        ):
            for source_image, expected_auth_file in source_images:
                with self.subTest(source_image=source_image):
                    fetch.return_value = {
                        "predicate": {
                            "buildConfig": {
                                "tasks": [
                                    {
                                        "name": "build-source-image",
                                        "results": [{"name": "IMAGE_REF", "value": source_image}],
                                    }
                                ]
                            }
                        }
                    }
                    await self.builder._validate_build_attestation_and_signature(
                        "quay.io/example/built-image@sha256:digest", "test-image"
                    )
                    signature.assert_awaited_with(
                        pullspec=source_image,
                        mode="signature",
                        registry_auth_file=expected_auth_file,
                    )

        self.assertEqual(signature.await_count, 2)

    async def test_get_successful_image_build_by_nvr_delegates_to_get_latest_build(self):
        metadata = self._metadata()
        existing_build = MagicMock(spec=KonfluxBuildRecord)

        metadata.runtime.konflux_db.get_latest_build = AsyncMock(return_value=existing_build)

        result = await self.builder._get_successful_image_build_by_nvr(metadata, "test-component-1.0-1.assembly.test")

        self.assertIs(result, existing_build)
        metadata.runtime.konflux_db.get_latest_build.assert_called_once_with(
            nvr="test-component-1.0-1.assembly.test",
            outcome=KonfluxBuildOutcome.SUCCESS,
            artifact_type=ArtifactType.IMAGE,
            engine=Engine.KONFLUX,
            exclude_large_columns=True,
        )

    @parameterized.expand(
        [
            ("test-image", "test-component"),
            ("rhcos-node-image-rhel10", "rhcos-node-image-rhel10-container"),
            ("rhcos-node-extensions-rhel10", "rhcos-node-extensions-rhel10-container"),
        ]
    )
    async def test_build_rejects_exact_nvr_before_assembly_scoped_latest_check(self, image, component):
        metadata = self._metadata()
        metadata.distgit_key = image
        metadata.runtime.assembly = "4.17.1"
        metadata.runtime.assembly_basis_event = "2026-07-01T00:00:00Z"
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        existing_build = MagicMock(spec=KonfluxBuildRecord)
        existing_build.assembly = "4.17.1"
        existing_build.image_pullspec = "quay.io/example/image@sha256:existing"
        build_repo = MagicMock()
        start_build = AsyncMock()

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(
                self.builder,
                "_parse_dockerfile",
                return_value=("test-uuid", component, "1.0", "1.assembly.4.17.1"),
            ),
            patch.object(
                self.builder,
                "_get_successful_image_build_by_nvr",
                new=AsyncMock(return_value=existing_build),
            ) as exact_nvr_lookup,
            patch.object(self.builder, "_start_build", new=start_build),
        ):
            with self.assertRaisesRegex(
                ValueError,
                f"Successful image NVR {component}-1.0-1.assembly.4.17.1 already exists in DB",
            ):
                await self.builder.build(metadata)

        exact_nvr_lookup.assert_awaited_once_with(metadata, f"{component}-1.0-1.assembly.4.17.1")
        metadata.get_latest_build.assert_not_awaited()
        start_build.assert_not_awaited()

    @parameterized.expand([("rhcos-node-image",), ("rhcos-node-extensions",)])
    async def test_build_validates_rhcos_rhel10_component_rename(self, image):
        metadata = self._metadata()
        metadata.runtime.assembly = "stream"
        metadata.distgit_key = f"{image}-rhel10"
        metadata.config.ignore_incorrect_nvr = False
        metadata.runtime.group_config.ignore_incorrect_nvr = False
        dest_dir = self.builder._config.base_dir / metadata.qualified_key
        dest_dir.mkdir(parents=True)
        incoming_component = f"{image}-rhel10-container"
        previous_component = f"{image}-container"

        class NvrCheckComplete(Exception):
            pass

        cases = [
            ("newer", metadata.distgit_key, incoming_component, previous_component, "1", NvrCheckComplete),
            ("older", metadata.distgit_key, incoming_component, previous_component, "3", ValueError),
            ("equal", metadata.distgit_key, incoming_component, previous_component, "2", ValueError),
            ("unrelated_previous", metadata.distgit_key, incoming_component, "other-container", "1", ValueError),
            ("unrelated_incoming", metadata.distgit_key, "other-container", previous_component, "1", ValueError),
            ("reverse", metadata.distgit_key, previous_component, incoming_component, "1", ValueError),
            ("other_image", "other-image", incoming_component, previous_component, "1", ValueError),
        ]
        for scenario, image_key, incoming, previous, previous_release, expected_error in cases:
            with self.subTest(scenario=scenario):
                metadata.distgit_key = image_key
                metadata.get_latest_build.return_value = MagicMock(nvr=f"{previous}-v5.1.0-{previous_release}")
                with (
                    patch(
                        "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                        new=AsyncMock(return_value=MagicMock()),
                    ),
                    patch.object(self.builder, "_parse_dockerfile", return_value=("uuid", incoming, "v5.1.0", "2")),
                    patch.object(self.builder, "_get_successful_image_build_by_nvr", new=AsyncMock(return_value=None)),
                    patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(side_effect=NvrCheckComplete)),
                    patch.object(self.builder, "_start_build", new_callable=AsyncMock) as start_build,
                ):
                    expected_message = ""
                    if expected_error is ValueError:
                        expected_message = "not greater than" if scenario in ("older", "equal") else "Package names"
                    with self.assertRaisesRegex(expected_error, expected_message):
                        await self.builder.build(metadata)
                    start_build.assert_not_awaited()

    async def test_build_ignores_component_name_for_stream_golang_builder(self):
        metadata = self._metadata()
        metadata.runtime.assembly = "stream"
        metadata.is_golang_builder.return_value = True
        metadata.get_latest_build.return_value = MagicMock(
            nvr=("openshift-golang-builder-1-26-container-v1.26.5-202608101200.p0.assembly.stream.el8")
        )
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        class NvrCheckComplete(Exception):
            pass

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=MagicMock()),
            ),
            patch.object(
                self.builder,
                "_parse_dockerfile",
                return_value=(
                    "test-uuid",
                    "openshift-golang-builder-container",
                    "v1.26.5",
                    "202608111200.p0.assembly.stream.el8",
                ),
            ),
            patch.object(
                self.builder,
                "_get_successful_image_build_by_nvr",
                new=AsyncMock(return_value=None),
            ),
            patch.object(
                self.builder,
                "_wait_for_parent_members",
                new=AsyncMock(side_effect=NvrCheckComplete),
            ),
        ):
            with self.assertRaises(NvrCheckComplete):
                await self.builder.build(metadata)

        metadata.is_golang_builder.assert_called_once_with()

    async def _assert_build_validates_slsa(self, group_name, variant, expected_priority="5", kind="image"):
        self.builder._config.group_name = group_name
        metadata = self._metadata()
        metadata.kind = kind
        metadata.runtime.variant = variant
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True, exist_ok=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "test-commit"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        # Mock EC verification result
        ec_result_mock = MagicMock()
        ec_result_mock.ec_pipeline_url = "https://example.com/ec-pipeline"
        ec_result_mock.ec_failed = False
        ec_result_mock.pipeline_runs = [PipelineRunInfo({"metadata": {"name": "its-run"}}, {})]
        final_record = MagicMock(record_id="final-record", build_id="image-build")

        with (
            patch("doozerlib.backend.konflux_image_builder.record_its_taskruns", new_callable=AsyncMock) as store_its,
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", "1")),
            patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(self.builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)) as mock_start,
            patch.object(self.builder, "update_konflux_db", new=AsyncMock(return_value=final_record)),
            patch.object(self.builder, "_validate_build_attestation_and_signature", new=AsyncMock()) as mock_validate,
            patch.object(
                self.builder._konflux_client, "verify_enterprise_contract", new=AsyncMock(return_value=ec_result_mock)
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
        ):
            await self.builder.build(metadata)

        store_its.assert_awaited_once_with(
            ec_result_mock.pipeline_runs, final_record, self.builder._logger.getChild(f"[{metadata.distgit_key}]")
        )
        mock_validate.assert_awaited_once_with("quay.io/test/image@sha256:testdigest", "test-image")
        self.assertEqual(mock_start.await_args.kwargs["build_priority"], expected_priority)

    async def test_build_bounds_explicit_priority_except_emergencies(self):
        for requested, expected in (("1", "1"), ("2", "3"), ("02", "3"), ("10", "6")):
            with self.subTest(requested=requested):
                self.builder._config.build_priority = requested
                await self._assert_build_validates_slsa("openshift-4.20", BuildVariant.OCP, expected)

    @parameterized.expand([("2",), ("02",)])
    async def test_binary_release_priority_is_not_clamped_into_the_image_tier(self, priority):
        self.builder._config.build_priority = priority
        await self._assert_build_validates_slsa("oc-mirror-2.0", BuildVariant.OCP, expected_priority="2", kind="binary")

    async def test_build_uses_definitive_pullspec_for_attestation_validation(self):
        await self._assert_build_validates_slsa("openshift-4.17", BuildVariant.OCP)

    async def test_build_validates_slsa_for_layered_product_variant(self):
        await self._assert_build_validates_slsa("oadp-1.4", BuildVariant.OADP)

    async def test_build_skips_slsa_validation_when_configured(self):
        metadata = self._metadata()
        metadata.config.get.return_value = {"skip_validate_slsa": True}
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "test-commit"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", "1")),
            patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(self.builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)),
            patch.object(self.builder, "update_konflux_db", new=AsyncMock(return_value=MagicMock(record_id="1"))),
            patch.object(self.builder, "_validate_build_attestation_and_signature", new=AsyncMock()) as mock_validate,
            patch.object(
                self.builder._konflux_client,
                "verify_enterprise_contract",
                new=AsyncMock(return_value=MagicMock(ec_pipeline_url="", ec_failed=False)),
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
        ):
            await self.builder.build(metadata)

        mock_validate.assert_not_awaited()

    async def test_build_skips_slsa_validation_for_okd_variant(self):
        """Test that SLSA attestation validation is skipped for OKD variant."""
        okd_builder = KonfluxImageBuilder(
            KonfluxImageBuilderConfig(
                base_dir=Path(self.temp_dir.name),
                group_name="okd-4.17",
                namespace="test-namespace",
                plr_template="test-template",
                build_priority="5",
            )
        )

        metadata = self._metadata()
        metadata.runtime.variant = BuildVariant.OKD
        dest_dir = okd_builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/okd-repo.git"
        build_repo.commit_hash = "test-okd-commit"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/okd-image:test-tag"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:okddigest"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(okd_builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", "1")),
            patch.object(okd_builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(okd_builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)),
            patch.object(okd_builder, "update_konflux_db", new=AsyncMock(return_value=MagicMock(record_id="1"))),
            patch.object(okd_builder, "_validate_build_attestation_and_signature", new=AsyncMock()) as mock_validate,
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
        ):
            await okd_builder.build(metadata)

        # Validation should NOT be called for OKD groups
        mock_validate.assert_not_awaited()

    async def test_bigquery_write_keeps_slot_until_worker_finishes_after_cancellation(self):
        self.builder._bigquery_write_semaphore = asyncio.Semaphore(1)
        started, release, next_started = Event(), Event(), Event()

        def block_write():
            started.set()
            assert release.wait(timeout=5)

        write_task = asyncio.create_task(self.builder._run_bigquery_write(block_write))
        next_task = None
        try:
            self.assertTrue(await asyncio.wait_for(asyncio.to_thread(started.wait, 2), timeout=2))
            write_task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await write_task
            self.assertTrue(self.builder._bigquery_write_semaphore.locked())

            next_task = asyncio.create_task(self.builder._run_bigquery_write(next_started.set))
            await asyncio.sleep(0.01)
            self.assertFalse(next_started.is_set())
        finally:
            release.set()

        self.assertTrue(await asyncio.wait_for(asyncio.to_thread(next_started.wait, 2), timeout=2))
        await asyncio.wait_for(next_task, timeout=2)
        self.assertFalse(self.builder._bigquery_write_semaphore.locked())

    async def test_dry_run_skips_all_database_outcomes_and_taskrun_writes(self):
        self.builder._config.dry_run = True
        metadata = self._metadata()
        build_repo = MagicMock(local_dir=Path(self.temp_dir.name))
        pipelinerun = PipelineRunInfo(
            {
                'metadata': {
                    'name': 'test-dry-run',
                    'uid': 'test-uid',
                    'labels': {'appstudio.openshift.io/component': 'test-component'},
                }
            },
            {},
        )
        with (
            patch('doozerlib.backend.konflux_image_builder.DockerfileParser') as parser,
            patch.object(self.builder, 'extract_parent_image_nvrs', new=AsyncMock(return_value=[])) as parents,
            patch.object(self.builder, '_run_bigquery_write', new=AsyncMock()) as write,
            patch('doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient') as taskrun_client,
        ):
            for outcome in (KonfluxBuildOutcome.PENDING, KonfluxBuildOutcome.SUCCESS, KonfluxBuildOutcome.FAILURE):
                with self.subTest(outcome=outcome):
                    result = await self.builder.update_konflux_db(
                        metadata, build_repo, pipelinerun, outcome, ['x86_64'], '5'
                    )
                    self.assertIsNone(result)

            metadata.runtime.konflux_db.add_build.assert_not_called()
            write.assert_not_awaited()
            taskrun_client.assert_not_called()
            parser.assert_not_called()
            parents.assert_not_awaited()

    async def test_update_konflux_db_keeps_event_loop_responsive_during_bigquery_writes(self):
        metadata = self._metadata()
        build_repo = MagicMock(
            https_url="https://example.com/repo.git",
            commit_hash="test-commit",
            local_dir=Path(self.temp_dir.name),
        )
        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                }
            },
            {},
        )
        build_started, build_release = Event(), Event()
        taskrun_started, taskrun_release = Event(), Event()

        def block_write(started, release):
            started.set()
            release.wait(timeout=5)

        metadata.runtime.konflux_db.add_build.side_effect = lambda _: block_write(build_started, build_release)

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(self.builder, "build_taskrun_records", return_value=[{"name": "test-taskrun"}]),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
            patch("doozerlib.backend.konflux_taskruns.DEFAULT_RETRY") as mock_retry,
        ):
            mock_dockerfile_parser.return_value.labels = {
                "io.openshift.build.source-location": "https://example.com/source.git",
                "io.openshift.build.commit.id": "source-commit",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.el9",
            }
            mock_dockerfile_parser.return_value.parent_images = []
            mock_dockerfile_parser.return_value.json = "[]"
            mock_bigquery_client.return_value.client.insert_rows_json.side_effect = lambda *args, **kwargs: block_write(
                taskrun_started, taskrun_release
            )

            update_task = asyncio.create_task(
                self.builder.update_konflux_db(
                    metadata, build_repo, pipelinerun, KonfluxBuildOutcome.PENDING, ["x86_64"], "5"
                )
            )
            try:
                self.assertTrue(await asyncio.wait_for(asyncio.to_thread(build_started.wait, 2), timeout=2))
                self.assertFalse(update_task.done())
                build_release.set()
                self.assertTrue(await asyncio.wait_for(asyncio.to_thread(taskrun_started.wait, 2), timeout=2))
                self.assertFalse(update_task.done())
            finally:
                build_release.set()
                taskrun_release.set()

            await asyncio.wait_for(update_task, timeout=5)
            mock_retry.with_timeout.assert_called_once_with(60)
            self.assertEqual(mock_bigquery_client.return_value.client.insert_rows_json.call_args.kwargs["timeout"], 60)

            with patch.object(
                self.builder, "_run_bigquery_write", new=AsyncMock(side_effect=[None, asyncio.CancelledError()])
            ):
                with self.assertRaises(asyncio.CancelledError):
                    await self.builder.update_konflux_db(
                        metadata, build_repo, pipelinerun, KonfluxBuildOutcome.PENDING, ["x86_64"], "5"
                    )

    async def test_update_konflux_db_uses_definitive_pullspec_for_installed_packages(self):
        metadata = self._metadata()
        metadata.runtime.variant = BuildVariant.OKD
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)

        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                    ],
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder,
                "get_installed_packages",
                new=AsyncMock(return_value=({"pkg-1.0-1"}, {"srcpkg-1.0-1"})),
            ) as mock_get_installed_packages,
            patch.object(
                self.builder,
                "_resolve_source_package_nvrs",
                return_value={"srcpkg-1.0-1"},
            ),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_dockerfile = MagicMock()
            mock_dockerfile.labels = {
                "io.openshift.build.source-location": "https://example.com/source-repo.git",
                "io.openshift.build.commit.id": "source-commit-id",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.el9",
            }
            mock_dockerfile.parent_images = []
            mock_dockerfile.json = "[]"
            mock_dockerfile_parser.return_value = mock_dockerfile
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None

            await self.builder.update_konflux_db(
                metadata,
                build_repo,
                pipelinerun,
                KonfluxBuildOutcome.SUCCESS,
                ["x86_64"],
                "5",
            )

        mock_get_installed_packages.assert_awaited_once_with("quay.io/test/image@sha256:testdigest", ["x86_64"], None)
        build_record = metadata.runtime.konflux_db.add_build.call_args[0][0]
        self.assertEqual(build_record.build_variant, BuildVariant.OKD)

    async def test_update_konflux_db_success_sets_pullspec_and_extracts_packages(self):
        """SUCCESS path records the digest pullspec/tag and performs RPM/package extraction."""
        metadata = self._metadata()
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)

        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                    ],
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder,
                "get_installed_packages",
                new=AsyncMock(return_value=({"pkg-1.0-1"}, {"srcpkg-1.0-1"})),
            ) as mock_get_installed_packages,
            patch.object(self.builder, "_resolve_source_package_nvrs", return_value={"srcpkg-1.0-1"}),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_dockerfile = MagicMock()
            mock_dockerfile.labels = {
                "io.openshift.build.source-location": "https://example.com/source-repo.git",
                "io.openshift.build.commit.id": "source-commit-id",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.el9",
            }
            mock_dockerfile.parent_images = []
            mock_dockerfile.json = "[]"
            mock_dockerfile_parser.return_value = mock_dockerfile
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None

            await self.builder.update_konflux_db(
                metadata,
                build_repo,
                pipelinerun,
                KonfluxBuildOutcome.SUCCESS,
                ["x86_64"],
                "5",
            )

        mock_get_installed_packages.assert_awaited_once_with("quay.io/test/image@sha256:testdigest", ["x86_64"], None)
        build_record = metadata.runtime.konflux_db.add_build.call_args[0][0]
        self.assertEqual(build_record.image_pullspec, "quay.io/test/image@sha256:testdigest")
        self.assertEqual(build_record.image_tag, "test-tag")
        self.assertEqual(build_record.installed_rpms, ["pkg-1.0-1"])
        self.assertEqual(build_record.installed_packages, ["srcpkg-1.0-1"])

    async def test_update_konflux_db_does_not_inspect_build_stage_names_as_parents(self):
        metadata = self._metadata()
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)
        Path(self.temp_dir.name, "Dockerfile").write_text(
            "FROM --platform=linux/amd64 quay.io/test/art-images@sha256:aaa AS art_amd64\n"
            "FROM --platform=linux/arm64 quay.io/test/art-images@sha256:bbb AS art_arm64\n"
            "FROM art_amd64 AS packer\n"
            "RUN true\n"
            "FROM registry.redhat.io/rhel9/rhel-minimal:latest\n"
            'LABEL io.openshift.build.source-location="https://example.com/source-repo.git" '
            'io.openshift.build.commit.id="source-commit-id" com.redhat.component="test-component" '
            'version="1.0" release="1.el9"\n'
        )
        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {"startTime": "2023-10-01T12:00:00Z", "completionTime": "2023-10-01T12:30:00Z"},
            },
            {},
        )

        with (
            patch.object(
                self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=["a-1-1", "b-1-1", "c-1-1"])
            ) as mock_extract,
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None
            await self.builder.update_konflux_db(
                metadata, build_repo, pipelinerun, KonfluxBuildOutcome.FAILURE, ["x86_64"], "5"
            )

        self.assertEqual(
            mock_extract.await_args.args[0],
            [
                "quay.io/test/art-images@sha256:aaa",
                "quay.io/test/art-images@sha256:bbb",
                "registry.redhat.io/rhel9/rhel-minimal:latest",
            ],
        )
        build_record = metadata.runtime.konflux_db.add_build.call_args[0][0]
        self.assertEqual(build_record.parent_images, ["a-1-1", "b-1-1", "c-1-1"])

    async def test_update_konflux_db_its_error_records_pullspec_without_extraction(self):
        """A non-SUCCESS build with IMAGE_URL/IMAGE_DIGEST present (e.g. its_error) still records
        the digest pullspec/tag, but skips installed-RPM/package extraction and does not raise."""
        metadata = self._metadata()
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)

        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                    ],
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder,
                "get_installed_packages",
                new=AsyncMock(return_value=({"pkg-1.0-1"}, {"srcpkg-1.0-1"})),
            ) as mock_get_installed_packages,
            patch.object(self.builder, "_resolve_source_package_nvrs", return_value={"srcpkg-1.0-1"}),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_dockerfile = MagicMock()
            mock_dockerfile.labels = {
                "io.openshift.build.source-location": "https://example.com/source-repo.git",
                "io.openshift.build.commit.id": "source-commit-id",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.el9",
            }
            mock_dockerfile.parent_images = []
            mock_dockerfile.json = "[]"
            mock_dockerfile_parser.return_value = mock_dockerfile
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None

            await self.builder.update_konflux_db(
                metadata,
                build_repo,
                pipelinerun,
                KonfluxBuildOutcome.ITS_ERROR,
                ["x86_64"],
                "5",
            )

        # Image was built and pushed: pullspec/tag recorded, but no package extraction.
        mock_get_installed_packages.assert_not_awaited()
        add_build_call = metadata.runtime.konflux_db.add_build
        add_build_call.assert_called_once()
        build_record = add_build_call.call_args[0][0]
        self.assertEqual(build_record.image_pullspec, "quay.io/test/image@sha256:testdigest")
        self.assertEqual(build_record.image_tag, "test-tag")
        self.assertEqual(build_record.installed_packages, [])
        self.assertEqual(build_record.installed_rpms, [])

    async def test_update_konflux_db_build_error_without_results_leaves_pullspec_empty(self):
        """A genuine build error (no IMAGE_URL/IMAGE_DIGEST results) leaves image_pullspec empty
        and does not raise."""
        metadata = self._metadata()
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)

        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "results": [],
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder,
                "get_installed_packages",
                new=AsyncMock(return_value=({"pkg-1.0-1"}, {"srcpkg-1.0-1"})),
            ) as mock_get_installed_packages,
            patch.object(self.builder, "_resolve_source_package_nvrs", return_value={"srcpkg-1.0-1"}),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_dockerfile = MagicMock()
            mock_dockerfile.labels = {
                "io.openshift.build.source-location": "https://example.com/source-repo.git",
                "io.openshift.build.commit.id": "source-commit-id",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.el9",
            }
            mock_dockerfile.parent_images = []
            mock_dockerfile.json = "[]"
            mock_dockerfile_parser.return_value = mock_dockerfile
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None

            # Should not raise despite missing results.
            await self.builder.update_konflux_db(
                metadata,
                build_repo,
                pipelinerun,
                KonfluxBuildOutcome.BUILD_ERROR,
                ["x86_64"],
                "5",
            )

        mock_get_installed_packages.assert_not_awaited()
        add_build_call = metadata.runtime.konflux_db.add_build
        add_build_call.assert_called_once()
        build_record = add_build_call.call_args[0][0]
        self.assertFalse(build_record.image_pullspec)

    async def test_update_konflux_db_skips_rpm_extraction_when_no_shell(self):
        """RPM extraction is skipped for no_shell images (e.g. FROM scratch ISO builds)."""
        metadata = self._metadata()
        metadata.config.konflux.get.return_value = True  # no_shell=True
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)

        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                    ],
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder,
                "get_installed_packages",
                new=AsyncMock(return_value=({"pkg-1.0-1"}, {"srcpkg-1.0-1"})),
            ) as mock_get_installed_packages,
            patch.object(
                self.builder,
                "_resolve_source_package_nvrs",
                return_value={"srcpkg-1.0-1"},
            ),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_dockerfile = MagicMock()
            mock_dockerfile.labels = {
                "io.openshift.build.source-location": "https://example.com/source-repo.git",
                "io.openshift.build.commit.id": "source-commit-id",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.el9",
            }
            mock_dockerfile.parent_images = []
            mock_dockerfile.json = "[]"
            mock_dockerfile_parser.return_value = mock_dockerfile
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None

            await self.builder.update_konflux_db(
                metadata,
                build_repo,
                pipelinerun,
                KonfluxBuildOutcome.SUCCESS,
                ["x86_64"],
                "5",
            )

        mock_get_installed_packages.assert_not_awaited()
        # DB record should have empty package lists
        add_build_call = metadata.runtime.konflux_db.add_build
        add_build_call.assert_called_once()
        build_record = add_build_call.call_args[0][0]
        self.assertEqual(build_record.installed_packages, [])
        self.assertEqual(build_record.installed_rpms, [])
        self.assertEqual(build_record.image_pullspec, "quay.io/test/image@sha256:testdigest")

    async def test_update_konflux_db_skips_rpm_extraction_for_scratch_image(self):
        """RPM extraction is auto-skipped when from.stream is 'scratch', even without explicit no_shell."""
        metadata = self._metadata()
        metadata.config.konflux.get.return_value = False  # no_shell not explicitly set
        metadata.config.get.return_value = {'stream': 'scratch'}  # from.stream == 'scratch'
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)

        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                    ],
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder,
                "get_installed_packages",
                new=AsyncMock(return_value=({"pkg-1.0-1"}, {"srcpkg-1.0-1"})),
            ) as mock_get_installed_packages,
            patch.object(
                self.builder,
                "_resolve_source_package_nvrs",
                return_value={"srcpkg-1.0-1"},
            ),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_dockerfile = MagicMock()
            mock_dockerfile.labels = {
                "io.openshift.build.source-location": "https://example.com/source-repo.git",
                "io.openshift.build.commit.id": "source-commit-id",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.el9",
            }
            mock_dockerfile.parent_images = []
            mock_dockerfile.json = "[]"
            mock_dockerfile_parser.return_value = mock_dockerfile
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None

            await self.builder.update_konflux_db(
                metadata,
                build_repo,
                pipelinerun,
                KonfluxBuildOutcome.SUCCESS,
                ["x86_64"],
                "5",
            )

        mock_get_installed_packages.assert_not_awaited()
        add_build_call = metadata.runtime.konflux_db.add_build
        add_build_call.assert_called_once()
        build_record = add_build_call.call_args[0][0]
        self.assertEqual(build_record.installed_packages, [])
        self.assertEqual(build_record.installed_rpms, [])

    async def test_update_konflux_db_strips_rhel_minor_version_from_el_target(self):
        """el_target should be 'el9' even when the release contains a minor version suffix like 'el9_6'."""
        metadata = self._metadata()
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)

        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                    ],
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder,
                "get_installed_packages",
                new=AsyncMock(return_value=({"pkg-1.0-1"}, {"srcpkg-1.0-1"})),
            ),
            patch.object(
                self.builder,
                "_resolve_source_package_nvrs",
                return_value={"srcpkg-1.0-1"},
            ),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_dockerfile = MagicMock()
            mock_dockerfile.labels = {
                "io.openshift.build.source-location": "https://example.com/source-repo.git",
                "io.openshift.build.commit.id": "source-commit-id",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.el9_6",
            }
            mock_dockerfile.parent_images = []
            mock_dockerfile.json = "[]"
            mock_dockerfile_parser.return_value = mock_dockerfile
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None

            await self.builder.update_konflux_db(
                metadata,
                build_repo,
                pipelinerun,
                KonfluxBuildOutcome.SUCCESS,
                ["x86_64"],
                "5",
            )

        add_build_call = metadata.runtime.konflux_db.add_build
        add_build_call.assert_called_once()
        build_record = add_build_call.call_args[0][0]
        self.assertEqual(build_record.el_target, "el9")

    async def test_update_konflux_db_preserves_scos_prefix_in_el_target(self):
        """el_target should be 'scos9' for OKD builds, not 'el9'."""
        metadata = self._metadata()
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)

        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                    ],
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder,
                "get_installed_packages",
                new=AsyncMock(return_value=({"pkg-1.0-1"}, {"srcpkg-1.0-1"})),
            ),
            patch.object(
                self.builder,
                "_resolve_source_package_nvrs",
                return_value={"srcpkg-1.0-1"},
            ),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_dockerfile = MagicMock()
            mock_dockerfile.labels = {
                "io.openshift.build.source-location": "https://example.com/source-repo.git",
                "io.openshift.build.commit.id": "source-commit-id",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.scos9",
            }
            mock_dockerfile.parent_images = []
            mock_dockerfile.json = "[]"
            mock_dockerfile_parser.return_value = mock_dockerfile
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None

            await self.builder.update_konflux_db(
                metadata,
                build_repo,
                pipelinerun,
                KonfluxBuildOutcome.SUCCESS,
                ["x86_64"],
                "5",
            )

        add_build_call = metadata.runtime.konflux_db.add_build
        add_build_call.assert_called_once()
        build_record = add_build_call.call_args[0][0]
        self.assertEqual(build_record.el_target, "scos9")

    async def test_ec_policy_selection_missing_lifecycle_phase(self):
        """Test that default EC policy is used when lifecycle phase is Missing."""
        from artcommonlib.model import Missing

        metadata = self._metadata()
        # Set lifecycle phase to Missing
        metadata.runtime.group_config.software_lifecycle.phase = Missing

        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "test-commit"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        ec_result_mock = MagicMock()
        ec_result_mock.ec_pipeline_url = "https://example.com/ec-pipeline"
        ec_result_mock.ec_failed = False

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", "1")),
            patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(self.builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)),
            patch.object(self.builder, "update_konflux_db", new=AsyncMock(return_value=MagicMock(record_id="1"))),
            patch.object(self.builder, "_validate_build_attestation_and_signature", new=AsyncMock()),
            patch.object(
                self.builder._konflux_client, "verify_enterprise_contract", new=AsyncMock(return_value=ec_result_mock)
            ) as mock_verify_ec,
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
        ):
            await self.builder.build(metadata)

        # Verify that default EC policy was used (not the pre-GA policy)
        mock_verify_ec.assert_awaited_once()
        call_kwargs = mock_verify_ec.await_args[1]
        self.assertEqual(call_kwargs['ec_policy'], "rhtap-releng-tenant/registry-ocp-art-stage")

    async def test_update_konflux_db_success_keeps_konflux_digest_after_base_release_completion(self):
        """Final SUCCESS after base-image release keeps Konflux digest in DB for SBOM (not RH tag)."""
        metadata = self._metadata()
        metadata.should_trigger_base_image_release.return_value = True
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)

        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                    ],
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder,
                "get_installed_packages",
                new=AsyncMock(return_value=({"pkg-1.0-1"}, {"srcpkg-1.0-1"})),
            ) as mock_get_installed_packages,
            patch.object(
                self.builder,
                "_resolve_source_package_nvrs",
                return_value={"srcpkg-1.0-1"},
            ),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_dockerfile = MagicMock()
            mock_dockerfile.labels = {
                "io.openshift.build.source-location": "https://example.com/source-repo.git",
                "io.openshift.build.commit.id": "source-commit-id",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.el9",
            }
            mock_dockerfile.parent_images = []
            mock_dockerfile.json = "[]"
            mock_dockerfile_parser.return_value = mock_dockerfile
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None

            await self.builder.update_konflux_db(
                metadata,
                build_repo,
                pipelinerun,
                KonfluxBuildOutcome.SUCCESS,
                ["x86_64"],
                "5",
            )

        expected_pullspec = "quay.io/test/image@sha256:testdigest"
        mock_get_installed_packages.assert_awaited_once_with(expected_pullspec, ["x86_64"], None)
        mock_add_build = metadata.runtime.konflux_db.add_build
        mock_add_build.assert_called_once()
        persisted = mock_add_build.call_args[0][0]
        self.assertEqual(persisted.image_pullspec, expected_pullspec)

    async def test_update_konflux_db_persists_released_fields_when_passed(self):
        """release_pipeline and released_pullspec are forwarded to KonfluxBuildRecord."""
        metadata = self._metadata()
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "test-commit-hash"
        build_repo.local_dir = Path(self.temp_dir.name)

        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "uid": "test-uid",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                    ],
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )

        with (
            patch("doozerlib.backend.konflux_image_builder.DockerfileParser") as mock_dockerfile_parser,
            patch.object(self.builder, "extract_parent_image_nvrs", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder,
                "get_installed_packages",
                new=AsyncMock(return_value=({"pkg-1.0-1"}, {"srcpkg-1.0-1"})),
            ),
            patch.object(
                self.builder,
                "_resolve_source_package_nvrs",
                return_value={"srcpkg-1.0-1"},
            ),
            patch("doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient") as mock_bigquery_client,
        ):
            mock_dockerfile = MagicMock()
            mock_dockerfile.labels = {
                "io.openshift.build.source-location": "https://example.com/source-repo.git",
                "io.openshift.build.commit.id": "source-commit-id",
                "com.redhat.component": "test-component",
                "version": "1.0",
                "release": "1.el9",
            }
            mock_dockerfile.parent_images = []
            mock_dockerfile.json = "[]"
            mock_dockerfile_parser.return_value = mock_dockerfile
            mock_bigquery_client.return_value.client.insert_rows_json.return_value = None

            await self.builder.update_konflux_db(
                metadata,
                build_repo,
                pipelinerun,
                KonfluxBuildOutcome.SUCCESS,
                ["x86_64"],
                "5",
                release_pipeline="https://release.example/pipeline",
                post_build_pipeline="https://jenkins.example/post-build/5",
                released_pullspec="registry.redhat.io/foo:bar",
            )

        mock_add_build = metadata.runtime.konflux_db.add_build
        mock_add_build.assert_called_once()
        persisted = mock_add_build.call_args[0][0]
        self.assertEqual(persisted.post_build_pipeline, "https://jenkins.example/post-build/5")
        self.assertEqual(persisted.release_pipeline, "https://release.example/pipeline")
        self.assertEqual(persisted.released_pullspec, "registry.redhat.io/foo:bar")

    async def test_trigger_base_image_release_success_flow(self):
        """SUCCESS after base snapshot release refreshes Konflux DB without swapping image_pullspec to RH."""
        await self._assert_base_image_build_outcome(embargoed=False)

    async def test_embargoed_base_image_build_succeeds_without_publication(self):
        await self._assert_base_image_build_outcome(embargoed=True)

    async def test_overlay_base_image_build_requires_release(self):
        await self._assert_base_image_build_outcome(embargoed=True, overlay=True)

    async def _assert_base_image_build_outcome(self, *, embargoed, overlay=False):
        metadata = self._metadata()
        metadata.runtime.assembly_type = AssemblyTypes.OVERLAY if overlay else AssemblyTypes.STANDARD
        metadata.should_trigger_base_image_release.return_value = True
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "test-commit"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        release = "1.p3" if embargoed else "1.p2"
        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(
                self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", release)
            ),
            patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(self.builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)),
            patch.object(
                self.builder, "update_konflux_db", new=AsyncMock(return_value=MagicMock(record_id="1"))
            ) as mock_update_db,
            patch.object(self.builder, "_trigger_base_image_release", new_callable=AsyncMock) as mock_trigger_release,
            patch.object(self.builder, "_validate_build_attestation_and_signature", new=AsyncMock()),
            patch.object(
                self.builder._konflux_client,
                "verify_enterprise_contract",
                new=AsyncMock(return_value=MagicMock(ec_pipeline_url="", ec_failed=False)),
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
        ):
            from doozerlib.backend import base_image_handler

            mock_trigger_release.return_value = base_image_handler.BaseImageReleaseResult(
                release_name="r",
                snapshot_name="s",
                nvr="test-nvr",
                release_pipeline="https://example.com/rel",
                released_pullspec="registry.example/pull:test",
            )
            await self.builder.build(metadata)

        # A base image can finish successfully while its public release is held.
        self.assertEqual(mock_update_db.await_count, 2)
        success_call_args = mock_update_db.await_args_list[1][0]
        self.assertEqual(success_call_args[3], KonfluxBuildOutcome.SUCCESS)
        success_call_kwargs = mock_update_db.await_args_list[1].kwargs
        if embargoed and not overlay:
            mock_trigger_release.assert_not_awaited()
            self.assertEqual(success_call_kwargs.get("release_pipeline"), "")
            self.assertEqual(success_call_kwargs.get("released_pullspec"), "")
        else:
            mock_trigger_release.assert_awaited_once()
            self.assertEqual(success_call_kwargs.get("release_pipeline"), "https://example.com/rel")
            self.assertEqual(success_call_kwargs.get("released_pullspec"), "registry.example/pull:test")

    @parameterized.expand([('public', '1.p2', False), ('overlay', '1.p3', True)])
    async def test_trigger_base_image_release_failure_flow(self, _name, release, overlay):
        """Test base image release failure handling when _trigger_base_image_release returns None."""
        metadata = self._metadata()
        metadata.runtime.assembly_type = AssemblyTypes.OVERLAY if overlay else AssemblyTypes.STANDARD
        metadata.should_trigger_base_image_release.return_value = True
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "test-commit"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(
                self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", release)
            ),
            patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(self.builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)),
            patch.object(
                self.builder, "update_konflux_db", new=AsyncMock(return_value=MagicMock(record_id="1"))
            ) as mock_update_db,
            patch.object(
                self.builder, "_trigger_base_image_release", new=AsyncMock(return_value=None)
            ) as mock_trigger_release,
            patch.object(self.builder, "_validate_build_attestation_and_signature", new=AsyncMock()),
            patch.object(
                self.builder._konflux_client,
                "verify_enterprise_contract",
                new=AsyncMock(return_value=MagicMock(ec_pipeline_url="", ec_failed=False)),
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
        ):
            with self.assertRaises(KonfluxImageBuildError):
                await self.builder.build(metadata)

        mock_trigger_release.assert_awaited_once()
        self.assertEqual(mock_update_db.await_count, 2)

        # Final update records RELEASE_ERROR outcome; released_* omitted when base release failed
        failure_call_args = mock_update_db.await_args_list[1][0]
        self.assertEqual(failure_call_args[3], KonfluxBuildOutcome.RELEASE_ERROR)
        failure_kw = mock_update_db.await_args_list[1].kwargs
        self.assertEqual(failure_kw.get("release_pipeline", ""), "")
        self.assertEqual(failure_kw.get("released_pullspec", ""), "")

    @parameterized.expand(
        [
            ("failed_release", "failed-release", "releases/failed-release", "Managed release pipeline failed"),
            ("snapshot_fallback", "", "snapshots/test-snapshot", "Failed to create the Konflux release"),
        ]
    )
    async def test_trigger_base_image_release_failure_preserves_tracking_url(
        self, _case, release_name, tracking_path, failure_reason
    ):
        """Keep the release or snapshot tracking URL in the build record and component report."""
        metadata = self._metadata()
        metadata.should_trigger_base_image_release.return_value = True
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "test-commit"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        # Create a failed release result with release_pipeline but no released_pullspec
        from doozerlib.backend.base_image_handler import BaseImageReleaseResult

        tracking_url = f"https://example.com/{tracking_path}"
        failed_result = BaseImageReleaseResult(
            release_name=release_name,
            snapshot_name="test-snapshot",
            nvr="test-nvr",
            release_pipeline=tracking_url,
            released_pullspec="",  # Empty indicates failure
            failure_reason=failure_reason,
        )
        report = create_autospec(ComponentReport, instance=True)
        report_release = AsyncMock()
        report.check_callback.return_value = report_release
        reporter = MagicMock()
        reporter.component.return_value = report

        with (
            patch("doozerlib.backend.konflux_image_builder.get_reporter", return_value=reporter),
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(
                self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", "1.p2")
            ),
            patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(self.builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)),
            patch.object(
                self.builder, "update_konflux_db", new=AsyncMock(return_value=MagicMock(record_id="1"))
            ) as mock_update_db,
            patch.object(
                self.builder, "_trigger_base_image_release", new=AsyncMock(return_value=failed_result)
            ) as mock_trigger_release,
            patch.object(self.builder, "_validate_build_attestation_and_signature", new=AsyncMock()),
            patch.object(
                self.builder._konflux_client,
                "verify_enterprise_contract",
                new=AsyncMock(return_value=MagicMock(ec_pipeline_url="", ec_failed=False)),
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
        ):
            with self.assertRaises(KonfluxImageBuildError):
                await self.builder.build(metadata)

        mock_trigger_release.assert_awaited_once()
        self.assertEqual(mock_update_db.await_count, 2)

        # Final update records RELEASE_ERROR outcome with release_pipeline preserved
        failure_call_args = mock_update_db.await_args_list[1][0]
        self.assertEqual(failure_call_args[3], KonfluxBuildOutcome.RELEASE_ERROR)
        failure_kw = mock_update_db.await_args_list[1].kwargs
        self.assertEqual(failure_kw.get("release_pipeline"), tracking_url)
        self.assertEqual(failure_kw.get("released_pullspec", ""), "")
        report.check_callback.assert_any_call('release', blocking=True)
        self.assertEqual(
            report_release.await_args_list,
            [
                call('Release', 'Running'),
                call('Release', 'Failed', url=tracking_url, reason=failure_reason),
            ],
        )

    async def test_non_base_image_skips_release_trigger(self):
        """Test that non-base images skip the release trigger logic entirely."""
        metadata = self._metadata()
        metadata.should_trigger_base_image_release.return_value = False
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "test-commit"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/image:test-tag"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:testdigest"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", "1")),
            patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(self.builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)),
            patch.object(
                self.builder, "update_konflux_db", new=AsyncMock(return_value=MagicMock(record_id="1"))
            ) as mock_update_db,
            patch.object(self.builder, "_trigger_base_image_release", new=AsyncMock()) as mock_trigger_release,
            patch.object(self.builder, "_validate_build_attestation_and_signature", new=AsyncMock()),
            patch.object(
                self.builder._konflux_client,
                "verify_enterprise_contract",
                new=AsyncMock(return_value=MagicMock(ec_pipeline_url="", ec_failed=False)),
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
        ):
            await self.builder.build(metadata)

        # Base image release should not be triggered for non-base images
        mock_trigger_release.assert_not_awaited()

        # Only 2 database updates: PENDING + final SUCCESS (no registry update)
        self.assertEqual(mock_update_db.await_count, 2)

    @parameterized.expand(
        [
            ('after_release', True, True, True, None),
            ('after_its', True, True, False, None),
            ('after_ec', True, False, False, None),
            ('after_custom_its', False, True, False, None),
            ('without_its_or_release', False, False, False, None),
            ('release_without_its', False, False, True, None),
            ('ec_failure', True, True, True, 'ec'),
            ('its_failure', True, True, True, 'its'),
            ('release_failure', True, True, True, 'release'),
            ('callback_failure_after_release', True, True, True, 'callback'),
        ]
    )
    async def test_post_build_callback_runs_last(self, _name, ec_enabled, its_enabled, release_enabled, failing_stage):
        self.builder._record_logger = MagicMock()
        metadata = self._metadata()
        metadata.config.konflux.get.side_effect = lambda key, default=None: (
            'rhcos_node_image' if key == 'post_build' else default
        )
        metadata.get_konflux_build_attempts.return_value = 2 if failing_stage == 'callback' else 1
        metadata.should_trigger_base_image_release.return_value = release_enabled
        self.builder._config.skip_ec_verify = not ec_enabled
        self.builder._config.integration_test_scenarios = ('custom-test',) if its_enabled else ()
        steps = []
        outcomes = []

        async def verify_ec(**kwargs):
            self.assertFalse(metadata.build_status)
            metadata.build_event.set.assert_not_called()
            steps.append('ec')
            return MagicMock(ec_failed=failing_stage == 'ec', ec_pipeline_url='https://example.com/ec')

        async def run_its(**kwargs):
            self.assertFalse(metadata.build_status)
            metadata.build_event.set.assert_not_called()
            steps.append('its')
            return MagicMock(blocking_failed=failing_stage == 'its', pipeline_urls=[])

        release_result = MagicMock(
            released_pullspec='' if failing_stage == 'release' else 'registry.example/image@sha256:released',
            release_pipeline='https://example.com/release',
        )

        async def release(*args):
            self.assertFalse(metadata.build_status)
            metadata.build_event.set.assert_not_called()
            steps.append('release')
            return release_result

        async def run_callback(*args):
            steps.append('callback')
            if failing_stage == 'callback':
                raise KonfluxPostBuildError('RHCOS pair test failed', 'https://jenkins.example/post-build/5')
            return 'https://example.com/post-build'

        async def update_db(*args, **kwargs):
            outcome = args[3]
            outcomes.append(outcome)
            if outcome is not KonfluxBuildOutcome.PENDING:
                steps.append('record')
                expected_pipeline = {
                    'callback': 'https://jenkins.example/post-build/5',
                    None: 'https://example.com/post-build',
                }.get(failing_stage, '')
                self.assertEqual(kwargs['post_build_pipeline'], expected_pipeline)
                if release_enabled and 'release' in steps:
                    self.assertEqual(kwargs['release_pipeline'], release_result.release_pipeline)
                    self.assertEqual(kwargs['released_pullspec'], release_result.released_pullspec)
            return MagicMock(record_id='1')

        callback = MagicMock()
        callback.run = AsyncMock(side_effect=run_callback)
        callback.allows_dependents_before_completion.return_value = True
        self.builder._config.post_build_callbacks = {'rhcos_node_image': callback}

        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)
        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = 'https://github.com/test/repo.git'
        build_repo.commit_hash = 'test-commit'
        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = 'test-pipelinerun'
        initial_pipelinerun.to_dict.return_value = {'metadata': {'name': 'test-pipelinerun'}}
        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = 'test-pipelinerun'
        completed_pipelinerun.to_dict.return_value = {
            'metadata': {'name': 'test-pipelinerun'},
            'status': {
                'results': [
                    {'name': 'IMAGE_URL', 'value': 'quay.io/test/image:test-tag'},
                    {'name': 'IMAGE_DIGEST', 'value': 'sha256:testdigest'},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        with (
            patch(
                'doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir',
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(
                self.builder, '_parse_dockerfile', return_value=('test-uuid', 'test-component', '1.0', '1.p2')
            ),
            patch.object(self.builder, '_wait_for_parent_members', new=AsyncMock(return_value=[])),
            patch.object(self.builder, '_start_build', new=AsyncMock(return_value=initial_pipelinerun)) as start_build,
            patch.object(self.builder, 'update_konflux_db', new=AsyncMock(side_effect=update_db)),
            patch.object(self.builder, '_trigger_base_image_release', new=AsyncMock(side_effect=release)),
            patch.object(self.builder, '_validate_build_attestation_and_signature', new=AsyncMock()),
            patch.object(
                self.builder._konflux_client, 'verify_enterprise_contract', new=AsyncMock(side_effect=verify_ec)
            ),
            patch.object(
                self.builder._konflux_client, 'run_integration_test_scenarios', new=AsyncMock(side_effect=run_its)
            ),
            patch(
                'doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition',
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
        ):
            if failing_stage:
                with self.assertRaises(KonfluxImageBuildError):
                    await self.builder.build(metadata)
            else:
                await self.builder.build(metadata)

        expected_steps = []
        for stage, enabled in [
            ('ec', ec_enabled),
            ('its', its_enabled),
            ('release', release_enabled),
            ('callback', True),
        ]:
            if enabled:
                expected_steps.append(stage)
                if stage == failing_stage:
                    break
        self.assertEqual(steps, expected_steps + ['record'])
        expected_outcome = {
            'ec': KonfluxBuildOutcome.ITS_ERROR,
            'its': KonfluxBuildOutcome.ITS_ERROR,
            'release': KonfluxBuildOutcome.RELEASE_ERROR,
            'callback': KonfluxBuildOutcome.POST_BUILD_ERROR,
            None: KonfluxBuildOutcome.SUCCESS,
        }[failing_stage]
        self.assertEqual(outcomes, [KonfluxBuildOutcome.PENDING, expected_outcome])
        if failing_stage == 'callback':
            logged_record = self.builder._record_logger.add_record.call_args.kwargs
            self.assertEqual(logged_record['outcome'], 'post_build_error')
            self.assertEqual(logged_record['post_build_pipeline'], 'https://jenkins.example/post-build/5')
        self.assertEqual(start_build.await_count, 1)
        self.assertEqual(metadata.build_status, failing_stage is None)
        metadata.build_event.set.assert_called()
        if failing_stage:
            callback.build_failed.assert_called_once_with(metadata)
        else:
            callback.build_failed.assert_not_called()

    @patch('doozerlib.backend.konflux_post_build.jenkins.start_build')
    async def test_failed_rhcos_pair_job_fails_only_owning_extensions(self, start_job):
        start_job.return_value = ('FAILURE', 'https://jenkins.example/post-build/5')
        node = self._metadata()
        extensions = self._metadata()
        node.distgit_key = 'rhcos-node-image'
        extensions.distgit_key = 'rhcos-node-extensions'
        node.qualified_key = f'containers/{node.distgit_key}'
        extensions.qualified_key = f'containers/{extensions.distgit_key}'
        for metadata in (node, extensions):
            metadata.config.konflux.get.side_effect = lambda key, default=None: (
                'rhcos_node_image' if key == 'post_build' else default
            )
            metadata.for_release = False
            metadata.build_event = asyncio.Event()
            self.builder._config.base_dir.joinpath(metadata.qualified_key).mkdir(parents=True)

        runtime = MagicMock()
        runtime.group = 'openshift-4.23'
        runtime.assembly = 'stream'
        runtime.group_config = {
            'rhcos': {'payload_tags': [{'rhel_version': '9.8'}]},
            'vars': {'RHCOS_EL_MAJOR': '9', 'RHCOS_EL_MINOR': '8'},
        }
        callback = RhcosNodeImagePostBuild(runtime, {node.distgit_key, extensions.distgit_key})
        self.builder._config.post_build_callbacks = {'rhcos_node_image': callback}
        # The node image succeeds and is not gated on the pair job; skip EC so its success
        # path does not reach verification steps unrelated to this test.
        self.builder._config.skip_ec_verify = True

        async def wait_for_parents(metadata):
            if metadata is extensions:
                await asyncio.wait_for(node.build_event.wait(), timeout=2)
                return [node]
            return []

        async def start_build(metadata, **_kwargs):
            plr = MagicMock()
            plr.name = metadata.distgit_key
            plr.to_dict.return_value = {'metadata': {'name': plr.name}}
            return plr

        async def wait_for_pipelinerun(name, **_kwargs):
            plr = MagicMock()
            plr.name = name
            plr.to_dict.return_value = {
                'metadata': {'name': name},
                'status': {
                    'results': [
                        {'name': 'IMAGE_URL', 'value': f'{RHCOS_IMAGE_REPO}:tag'},
                        {'name': 'IMAGE_DIGEST', 'value': 'sha256:' + ('a' if name == node.distgit_key else 'b') * 64},
                    ]
                },
            }
            return plr

        async def update_db(metadata, _build_repo, _plr, outcome, *_args, **_kwargs):
            outcomes[metadata.distgit_key].append(outcome)
            return MagicMock(record_id='1')

        outcomes = {node.distgit_key: [], extensions.distgit_key: []}
        build_repo = MagicMock()
        build_repo.url = 'https://github.com/test/repo.git'
        build_repo.commit_hash = 'test-commit'
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(side_effect=wait_for_pipelinerun)
        with (
            patch(
                'doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir',
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(self.builder, '_parse_dockerfile', return_value=('uuid', 'component', '1.0', '1')),
            patch.object(self.builder, '_wait_for_parent_members', new=wait_for_parents),
            patch.object(self.builder, '_start_build', new=start_build),
            patch.object(self.builder, 'update_konflux_db', new=update_db),
            patch.object(self.builder, '_validate_build_attestation_and_signature', new=AsyncMock()),
            patch(
                'doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition',
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
        ):
            results = await asyncio.wait_for(
                asyncio.gather(self.builder.build(node), self.builder.build(extensions), return_exceptions=True),
                timeout=3,
            )

        node_result, extensions_result = results
        # The node publishes its pullspec and defers; it is not gated on the pair job,
        # so its own build succeeds even though the pair post-build job fails.
        self.assertNotIsInstance(node_result, Exception)
        self.assertEqual(outcomes[node.distgit_key], [KonfluxBuildOutcome.PENDING, KonfluxBuildOutcome.SUCCESS])
        self.assertTrue(node.build_status)
        # The extensions owns the pair trigger, so the job failure fails its build.
        self.assertIsInstance(extensions_result, KonfluxImageBuildError)
        self.assertEqual(
            outcomes[extensions.distgit_key], [KonfluxBuildOutcome.PENDING, KonfluxBuildOutcome.POST_BUILD_ERROR]
        )
        self.assertFalse(extensions.build_status)
        self.assertEqual(start_job.call_count, 1)
        self.assertFalse(extensions.build_status)

    async def test_trigger_base_image_release_uses_base_image_handler(self):
        """Per-build release uses BaseImageHandler with snapshot_input; no Jenkins."""
        from doozerlib.backend import base_image_handler

        metadata = self._metadata()
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "abc123"
        pullspec = "quay.io/test/img@sha256:deadbeef"

        release_result = base_image_handler.BaseImageReleaseResult(
            release_name="test-release",
            snapshot_name="test-snapshot",
            nvr="test-nvr",
            release_pipeline="https://example.com/pipeline",
            released_pullspec="example.com/openshift/foo:test-nvr",
        )

        with patch.object(
            base_image_handler.BaseImageHandler,
            "snapshot_release",
            new=AsyncMock(return_value=release_result),
        ) as mock_snap:
            result = await self.builder._trigger_base_image_release(metadata, "test-nvr", pullspec, build_repo)

        self.assertIs(result, release_result)
        mock_snap.assert_awaited_once()
        inp = mock_snap.await_args[0][0]
        self.assertEqual(inp.nvr, "test-nvr")
        self.assertEqual(inp.distgit_key, metadata.distgit_key)
        self.assertEqual(inp.container_image, pullspec)
        self.assertFalse(inp.is_golang_builder)

    async def test_trigger_base_image_release_rejects_golang_builder(self):
        """_trigger_base_image_release() returns None immediately for golang builders (defense-in-depth)."""
        from doozerlib.backend import base_image_handler

        metadata = self._metadata()
        metadata.is_golang_builder = MagicMock(return_value=True)
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "abc123"
        pullspec = "quay.io/test/img@sha256:deadbeef"

        with patch.object(
            base_image_handler.BaseImageHandler,
            "snapshot_release",
            new=AsyncMock(),
        ) as mock_snap:
            result = await self.builder._trigger_base_image_release(metadata, "test-nvr", pullspec, build_repo)

        self.assertIsNone(result)
        mock_snap.assert_not_awaited()

    async def test_trigger_base_image_release_returns_none_when_handler_returns_none(self):
        """When handler returns None, _trigger_base_image_release returns None."""
        from doozerlib.backend import base_image_handler

        metadata = self._metadata()
        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/repo.git"
        build_repo.commit_hash = "abc123"

        with patch.object(
            base_image_handler.BaseImageHandler,
            "snapshot_release",
            new=AsyncMock(return_value=None),
        ) as mock_snap:
            result = await self.builder._trigger_base_image_release(
                metadata, "test-nvr", "quay.io/x@sha256:y", build_repo
            )

        self.assertIsNone(result)
        mock_snap.assert_awaited_once()

    async def test_golang_builder_build_uses_shipment_gate(self):
        """Successful golang builder build: no base-image release, shipment gate fires create_shipment."""
        metadata = self._metadata()
        metadata.should_trigger_base_image_release = MagicMock(return_value=False)
        metadata.should_create_golang_builder_shipment = MagicMock(return_value=True)
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.https_url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "abc123"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/golang-builder:latest"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:abc123"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        mock_mr_url = "https://gitlab.example.com/mr/1"

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", "1")),
            patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(self.builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)),
            patch.object(self.builder, "update_konflux_db", new=AsyncMock(return_value=MagicMock(record_id="1"))),
            patch.object(self.builder, "_trigger_base_image_release", new=AsyncMock()) as mock_trigger_release,
            patch.object(self.builder, "_validate_build_attestation_and_signature", new=AsyncMock()),
            patch.object(
                self.builder._konflux_client,
                "verify_enterprise_contract",
                new=AsyncMock(return_value=MagicMock(ec_pipeline_url="", ec_failed=False)),
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.GolangBuilderShipmentHandler",
            ) as mock_shipment_cls,
        ):
            mock_shipment_handler = AsyncMock()
            mock_shipment_handler.create_shipment = AsyncMock(return_value=mock_mr_url)
            mock_shipment_cls.return_value = mock_shipment_handler

            await self.builder.build(metadata)

        mock_trigger_release.assert_not_awaited()
        mock_shipment_handler.create_shipment.assert_awaited_once()
        call_kwargs = mock_shipment_handler.create_shipment.await_args
        self.assertIsNotNone(call_kwargs.kwargs.get("nvr"))

    async def test_golang_builder_build_fails_when_shipment_refused(self):
        """A build that cannot map to its floating tag fails as RELEASE_ERROR and is not rebuilt."""
        metadata = self._metadata()
        metadata.distgit_key = "openshift-golang-builder-1-25.rhel9-6"
        metadata.get_konflux_build_attempts.return_value = 3
        metadata.should_trigger_base_image_release = MagicMock(return_value=False)
        metadata.should_create_golang_builder_shipment = MagicMock(return_value=True)
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.https_url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "abc123"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/golang-builder:latest"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:abc123"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", "1")),
            patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(
                self.builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)
            ) as mock_start_build,
            patch.object(
                self.builder, "update_konflux_db", new=AsyncMock(return_value=MagicMock(record_id="1"))
            ) as mock_update_db,
            patch.object(self.builder, "_trigger_base_image_release", new=AsyncMock()),
            patch.object(self.builder, "_validate_build_attestation_and_signature", new=AsyncMock()),
            patch.object(
                self.builder._konflux_client,
                "verify_enterprise_contract",
                new=AsyncMock(return_value=MagicMock(ec_pipeline_url="", ec_failed=False)),
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.GolangBuilderShipmentHandler",
            ) as mock_shipment_cls,
        ):
            mock_shipment_handler = AsyncMock()
            mock_shipment_handler.create_shipment = AsyncMock(
                side_effect=GolangBuilderComponentNameError("Refusing to map golang builder")
            )
            mock_shipment_cls.return_value = mock_shipment_handler

            with self.assertRaisesRegex(KonfluxImageBuildError, "release_error: Refusing to map golang builder"):
                await self.builder.build(metadata)

        mock_start_build.assert_awaited_once()
        self.assertEqual(
            mock_shipment_handler.create_shipment.await_args.kwargs["distgit_key"],
            "openshift-golang-builder-1-25.rhel9-6",
        )
        self.assertIs(mock_update_db.await_args.args[3], KonfluxBuildOutcome.RELEASE_ERROR)

    async def test_golang_builder_build_skips_shipment_on_gate_false(self):
        """When should_create_golang_builder_shipment() returns False, create_shipment() is not called."""
        metadata = self._metadata()
        metadata.should_trigger_base_image_release = MagicMock(return_value=False)
        metadata.should_create_golang_builder_shipment = MagicMock(return_value=False)
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "test-commit"

        initial_pipelinerun = MagicMock()
        initial_pipelinerun.name = "test-pipelinerun"
        initial_pipelinerun.to_dict.return_value = {"metadata": {"name": "test-pipelinerun"}}

        completed_pipelinerun = MagicMock()
        completed_pipelinerun.name = "test-pipelinerun"
        completed_pipelinerun.find_condition.return_value = {"status": "True"}
        completed_pipelinerun.to_dict.return_value = {
            "metadata": {"name": "test-pipelinerun"},
            "status": {
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/golang-builder:latest"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:abc123"},
                ]
            },
        }
        self.mock_konflux_client.wait_for_pipelinerun = AsyncMock(return_value=completed_pipelinerun)

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", "1")),
            patch.object(self.builder, "_wait_for_parent_members", new=AsyncMock(return_value=[])),
            patch.object(self.builder, "_start_build", new=AsyncMock(return_value=initial_pipelinerun)),
            patch.object(self.builder, "update_konflux_db", new=AsyncMock(return_value=MagicMock(record_id="1"))),
            patch.object(self.builder, "_trigger_base_image_release", new=AsyncMock()),
            patch.object(self.builder, "_validate_build_attestation_and_signature", new=AsyncMock()),
            patch.object(
                self.builder._konflux_client,
                "verify_enterprise_contract",
                new=AsyncMock(return_value=MagicMock(ec_pipeline_url="", ec_failed=False)),
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition",
                return_value=KonfluxBuildOutcome.SUCCESS,
            ),
            patch(
                "doozerlib.backend.konflux_image_builder.GolangBuilderShipmentHandler",
            ) as mock_shipment_cls,
        ):
            mock_shipment_handler = AsyncMock()
            mock_shipment_handler.create_shipment = AsyncMock(return_value=None)
            mock_shipment_cls.return_value = mock_shipment_handler

            await self.builder.build(metadata)

        mock_shipment_cls.assert_not_called()

    async def test_build_parent_failure_captures_message_in_record(self):
        """When parent images fail, the record message should capture the actual error, not 'Unknown failure'."""
        metadata = self._metadata()
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir
        build_repo.url = "https://github.com/test/repo.git"
        build_repo.commit_hash = "test-commit"

        # Simulate a parent member that failed to build
        failed_parent = MagicMock()
        failed_parent.distgit_key = "openshift-enterprise-base-rhel9"
        failed_parent.build_status = False

        record_logger = MagicMock()
        self.builder._record_logger = record_logger

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(self.builder, "_parse_dockerfile", return_value=("test-uuid", "test-component", "1.0", "1")),
            patch.object(
                self.builder,
                "_wait_for_parent_members",
                new=AsyncMock(return_value=[failed_parent]),
            ),
        ):
            with self.assertRaises(IOError) as ctx:
                await self.builder.build(metadata)

        # Verify the error message mentions the parent failure
        self.assertIn("parent images failed to build", str(ctx.exception))
        self.assertIn("openshift-enterprise-base-rhel9", str(ctx.exception))

        # Verify the record message was captured (not left as "Unknown failure")
        add_record_call = record_logger.add_record
        add_record_call.assert_called_once()
        _, kwargs = add_record_call.call_args
        self.assertIn("parent images failed to build", kwargs["message"])
        self.assertNotEqual(kwargs["message"], "Unknown failure")

    async def test_build_unknown_exception_captures_message_in_record(self):
        """Any exception before the build loop should capture its message in the record."""
        metadata = self._metadata()
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        build_repo = MagicMock()
        build_repo.local_dir = dest_dir

        record_logger = MagicMock()
        self.builder._record_logger = record_logger

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=build_repo),
            ),
            patch.object(
                self.builder,
                "_parse_dockerfile",
                side_effect=ValueError("Target NVR 1.0-1 is not greater than the latest"),
            ),
        ):
            with self.assertRaises(ValueError):
                await self.builder.build(metadata)

        add_record_call = record_logger.add_record
        add_record_call.assert_called_once()
        _, kwargs = add_record_call.call_args
        self.assertIn("Target NVR", kwargs["message"])
        self.assertNotEqual(kwargs["message"], "Unknown failure")

    async def test_build_records_binaries_under_their_own_record_type(self):
        for kind, expected in (("image", "image_build_konflux"), ("binary", "binary_build_konflux")):
            with self.subTest(kind=kind):
                metadata = self._metadata()
                metadata.kind = kind
                dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
                dest_dir.mkdir(parents=True, exist_ok=True)
                build_repo = MagicMock()
                build_repo.local_dir = dest_dir
                record_logger = MagicMock()
                self.builder._record_logger = record_logger
                with (
                    patch(
                        "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                        new=AsyncMock(return_value=build_repo),
                    ),
                    patch.object(self.builder, "_parse_dockerfile", side_effect=ValueError("stop")),
                ):
                    with self.assertRaises(ValueError):
                        await self.builder.build(metadata)
                self.assertEqual(record_logger.add_record.call_args.args[0], expected)

    @parameterized.expand(
        [
            ('migration', 'logging-6.5', 'timestamp', '6.5.0', '202612051611', False, True),
            ('auto_stays_strict', 'logging-6.5', 'nvr', '6.5.0', '202612051611', False, False),
            ('older_timestamp', 'logging-6.5', 'timestamp', '6.5.0', '202612031611', False, False),
            ('cannot_bypass', 'logging-6.5', 'timestamp', '6.5.0', '202612031611', True, False),
            ('equal_timestamp', 'logging-6.5', 'timestamp', '6.5.0', '202612041611', False, False),
            ('nonzero_patch', 'logging-6.5', 'timestamp', '6.5.7', '202612051611', False, False),
            ('ocp_excluded', 'openshift-6.5', 'timestamp', '6.5.0', '202612051611', False, False),
            ('first_build', 'logging-6.5', 'timestamp', '6.5.0', '202612051611', False, True, False),
            ('first_build_wrong_version', 'logging-6.5', 'timestamp', '6.5.6', '202612051611', False, False, False),
            (
                'minor_suffix_migration',
                'logging-6.5',
                'timestamp',
                '6.5.0',
                '202612051611',
                False,
                True,
                True,
                'el9_6',
            ),
            ('minor_suffix_stale', 'logging-6.5', 'timestamp', '6.5.0', '202612031611', False, False, True, 'el9_6'),
        ]
    )
    async def test_fixed_lp_version_ordering(
        self, _, group, policy, version, timestamp, ignore, accepted, has_previous=True, previous_suffix='el9'
    ):
        from artcommonlib.model import Model

        metadata = self._metadata()
        metadata.runtime.group = group
        metadata.runtime.group_config = Model(
            {'version': 'auto', 'image_build_ordering': policy, 'ignore_incorrect_nvr': ignore}
        )
        metadata.config.ignore_incorrect_nvr = ignore
        metadata.get_latest_build.return_value = (
            MagicMock(nvr=f'test-component-6.5.6-202612041611.p2.{previous_suffix}') if has_previous else None
        )
        metadata.runtime.konflux_db.get_latest_build.return_value = metadata.get_latest_build.return_value
        self.builder._config.base_dir.joinpath(metadata.qualified_key).mkdir(parents=True)

        class OrderingAccepted(Exception):
            pass

        with (
            patch('doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir', new_callable=AsyncMock),
            patch.object(
                self.builder,
                '_parse_dockerfile',
                return_value=('uuid', 'test-component', version, f'{timestamp}.p2.el9'),
            ),
            patch.object(self.builder, '_get_successful_image_build_by_nvr', new=AsyncMock(return_value=None)),
            patch.object(self.builder, '_wait_for_parent_members', side_effect=OrderingAccepted) as parents,
        ):
            with self.assertRaises(OrderingAccepted if accepted else ValueError):
                await self.builder.build(metadata)
            if not accepted:
                parents.assert_not_called()

    @parameterized.expand(
        [
            ('pinned', '202612051611', False),
            ('pinned', '202612071611', True),
            ('time_basis', '202612051611', False),
            ('time_basis', '202612071611', True),
            ('outside_cache', '202610051611', False),
            ('outside_cache', '202610071611', True),
        ]
    )
    async def test_timestamp_ordering_reuses_standard_lookup(self, selection, timestamp, accepted):
        from artcommonlib.model import Model

        metadata = self._metadata()
        metadata.runtime.group = 'logging-6.5'
        metadata.runtime.assembly = '6.5.7'
        metadata.runtime.assembly_basis_event = '2026-12-04T23:00:00Z' if selection == 'time_basis' else None
        metadata.config['is'] = {'nvr': 'test-component-6.5.6-202612041611.p2.el9'}
        metadata.runtime.group_config = Model({'version': 'auto', 'image_build_ordering': 'timestamp'})
        metadata.get_latest_build.return_value = MagicMock(nvr='test-component-6.5.6-202612041611.p2.el9')
        # Assembly content selection must not replace the standard LP stream
        # lookup, which retains its cache and bounded history fallback.
        baseline = '202610061611' if selection == 'outside_cache' else '202612061611'
        metadata.runtime.konflux_db.get_latest_build.return_value = MagicMock(
            nvr=f'test-component-6.5.5-{baseline}.p2.el9'
        )
        self.builder._config.base_dir.joinpath(metadata.qualified_key).mkdir(parents=True)

        class OrderingAccepted(Exception):
            pass

        with (
            patch('doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir', new_callable=AsyncMock),
            patch.object(
                self.builder,
                '_parse_dockerfile',
                return_value=('uuid', 'test-component', '6.5.0', f'{timestamp}.p2.el9_6'),
            ),
            patch.object(self.builder, '_get_successful_image_build_by_nvr', new=AsyncMock(return_value=None)),
            patch.object(self.builder, '_wait_for_parent_members', side_effect=OrderingAccepted),
        ):
            with self.assertRaises(OrderingAccepted if accepted else ValueError):
                await self.builder.build(metadata)
        metadata.get_latest_build.assert_not_awaited()
        metadata.runtime.konflux_db.get_latest_build.assert_awaited_once_with(
            name=metadata.distgit_key,
            group='logging-6.5',
            el_target='el9',
            engine=Engine.KONFLUX,
            artifact_type=ArtifactType.IMAGE,
            outcome=KonfluxBuildOutcome.SUCCESS,
            exclude_large_columns=True,
        )

    async def test_build_skips_nvr_ordering_check_when_ignore_incorrect_nvr_set(self):
        """When ignore_incorrect_nvr is set in assembly config, a lower NVR should be accepted."""
        metadata = self._metadata()
        metadata.runtime.assembly = "4.17.1"
        metadata.config.ignore_incorrect_nvr = True
        metadata.get_latest_build.return_value = MagicMock(
            nvr="test-component-1.0-2.assembly.4.17.1",
            image_pullspec="quay.io/example/image@sha256:latest",
        )
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        class NvrCheckComplete(Exception):
            pass

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=MagicMock()),
            ),
            patch.object(
                self.builder,
                "_parse_dockerfile",
                return_value=(
                    "test-uuid",
                    "test-component",
                    "1.0",
                    "1.assembly.4.17.1",
                ),
            ),
            patch.object(
                self.builder,
                "_get_successful_image_build_by_nvr",
                new=AsyncMock(return_value=None),
            ),
            patch.object(
                self.builder,
                "_wait_for_parent_members",
                new=AsyncMock(side_effect=NvrCheckComplete),
            ),
        ):
            # Should NOT raise ValueError — the ordering check is skipped
            with self.assertRaises(NvrCheckComplete):
                await self.builder.build(metadata)

    async def test_build_skips_nvr_ordering_check_when_ignore_incorrect_nvr_set_on_group(self):
        """When ignore_incorrect_nvr is set on the group config, a lower NVR should be accepted."""
        from artcommonlib.model import Model

        metadata = self._metadata()
        metadata.runtime.assembly = "4.17.1"
        metadata.config.ignore_incorrect_nvr = False
        metadata.runtime.group_config = Model({"ignore_incorrect_nvr": True})
        metadata.get_latest_build.return_value = MagicMock(
            nvr="test-component-1.0-2.assembly.4.17.1",
            image_pullspec="quay.io/example/image@sha256:latest",
        )
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        class NvrCheckComplete(Exception):
            pass

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=MagicMock()),
            ),
            patch.object(
                self.builder,
                "_parse_dockerfile",
                return_value=(
                    "test-uuid",
                    "test-component",
                    "1.0",
                    "1.assembly.4.17.1",
                ),
            ),
            patch.object(
                self.builder,
                "_get_successful_image_build_by_nvr",
                new=AsyncMock(return_value=None),
            ),
            patch.object(
                self.builder,
                "_wait_for_parent_members",
                new=AsyncMock(side_effect=NvrCheckComplete),
            ),
        ):
            # Should NOT raise ValueError — the ordering check is skipped via group config
            with self.assertRaises(NvrCheckComplete):
                await self.builder.build(metadata)

    async def test_build_exact_nvr_dedup_still_enforced_when_ignore_incorrect_nvr_set(self):
        """The exact NVR dedup check must still reject even when ignore_incorrect_nvr is set."""
        metadata = self._metadata()
        metadata.runtime.assembly = "4.17.1"
        metadata.config.ignore_incorrect_nvr = True
        dest_dir = self.builder._config.base_dir.joinpath(metadata.qualified_key)
        dest_dir.mkdir(parents=True)

        existing_build = MagicMock(spec=KonfluxBuildRecord)
        existing_build.assembly = "4.17.1"
        existing_build.image_pullspec = "quay.io/example/image@sha256:existing"
        start_build = AsyncMock()

        with (
            patch(
                "doozerlib.backend.konflux_image_builder.BuildRepo.from_local_dir",
                new=AsyncMock(return_value=MagicMock()),
            ),
            patch.object(
                self.builder,
                "_parse_dockerfile",
                return_value=("test-uuid", "test-component", "1.0", "1.assembly.4.17.1"),
            ),
            patch.object(
                self.builder,
                "_get_successful_image_build_by_nvr",
                new=AsyncMock(return_value=existing_build),
            ),
            patch.object(self.builder, "_start_build", new=start_build),
        ):
            with self.assertRaisesRegex(
                ValueError,
                "Successful image NVR test-component-1.0-1.assembly.4.17.1 already exists in DB",
            ):
                await self.builder.build(metadata)

        # The exact NVR dedup check should have rejected the build
        metadata.get_latest_build.assert_not_awaited()
        start_build.assert_not_awaited()


class TestStartBuildEnablePackageRegistryProxy(unittest.IsolatedAsyncioTestCase):
    """Tests for enable_package_registry_proxy config being read and passed to ImageBuildParams."""

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.konflux_client_patcher = patch("doozerlib.backend.konflux_image_builder.KonfluxClient.from_kubeconfig")
        self.mock_konflux_client_factory = self.konflux_client_patcher.start()
        self.addCleanup(self.konflux_client_patcher.stop)

        self.mock_konflux_client = MagicMock()
        self.mock_konflux_client_factory.return_value = self.mock_konflux_client
        self.mock_konflux_client.resource_url.return_value = "https://example.com/pipelinerun"

        self.builder = KonfluxImageBuilder(
            KonfluxImageBuilderConfig(
                base_dir=Path(self.temp_dir.name),
                group_name="openshift-4.17",
                namespace="test-namespace",
                plr_template="test-template",
                build_priority="5",
            )
        )

    def _metadata(self, enable_package_registry_proxy=None):
        metadata = MagicMock()
        metadata.distgit_key = "test-image"
        metadata.qualified_key = "containers/test-image"
        metadata.image_name_short = "test-image"
        metadata.build_status = False
        metadata.build_event = MagicMock()
        metadata.runtime = MagicMock()
        metadata.runtime.assembly = "test-assembly"
        metadata.runtime.konflux_db = MagicMock()
        metadata.runtime.group_config.get.return_value = {}
        metadata.config.get.return_value = {}
        metadata.config.konflux.get.return_value = False
        metadata.config.konflux.build_timeout = None
        metadata.get_arches.return_value = ["x86_64"]
        metadata.get_konflux_network_mode.return_value = "open"
        metadata.is_cachi2_enabled.return_value = False
        metadata.get_konflux_build_attempts.return_value = 1

        # Set up the _get_konflux_config pattern:
        # group-level config
        group_konflux_config = {}
        metadata.runtime.group_config.get.side_effect = lambda key, default=None: (
            group_konflux_config if key == "konflux" else default
        )
        # image-level config
        image_konflux_config = {}
        if enable_package_registry_proxy is not None:
            image_konflux_config["enable_package_registry_proxy"] = enable_package_registry_proxy

        def config_get(key, default=None):
            if key == "konflux":
                return image_konflux_config
            return default

        metadata.config.get.side_effect = config_get

        return metadata

    async def _run_start_build(self, enable_package_registry_proxy=None, metadata=None):
        """Helper to call _start_build with metadata configured for enable_package_registry_proxy."""
        metadata = metadata or self._metadata(enable_package_registry_proxy=enable_package_registry_proxy)

        build_repo = MagicMock()
        build_repo.commit_hash = "abc123"
        build_repo.branch = "test-branch"
        build_repo.https_url = "https://github.com/test/repo.git"

        mock_plr = MagicMock()
        mock_plr.name = "test-plr"
        mock_plr.to_dict.return_value = {"metadata": {"name": "test-plr"}}

        self.mock_konflux_client.ensure_application = AsyncMock()
        self.mock_konflux_client.ensure_component = AsyncMock()
        self.mock_konflux_client.start_pipeline_run_for_image_build = AsyncMock(return_value=mock_plr)

        await self.builder._start_build(
            metadata=metadata,
            build_repo=build_repo,
            building_arches=["x86_64"],
            output_image="quay.io/test:tag",
            additional_tags=["tag1"],
            nvr="test-1.0-1",
            build_priority="5",
        )

        call = self.mock_konflux_client.start_pipeline_run_for_image_build
        call.assert_called_once()
        return call.call_args.kwargs.get("build_params") or call.call_args[1].get("build_params")

    async def test_enable_package_registry_proxy_false_passed_to_build_params(self):
        """Test that enable_package_registry_proxy=False from config is passed to ImageBuildParams."""
        build_params = await self._run_start_build(enable_package_registry_proxy=False)
        self.assertFalse(build_params.enable_package_registry_proxy)

    async def test_enable_package_registry_proxy_none_when_not_configured(self):
        """Test that enable_package_registry_proxy is None when not set in config."""
        build_params = await self._run_start_build(enable_package_registry_proxy=None)
        self.assertIsNone(build_params.enable_package_registry_proxy)

    async def test_build_argument_overrides_merge_with_effective_config(self):
        from artcommonlib.model import Model

        for image_args in (None, ['RELEASE_VALUE=image-payload', 'ARCH=ppc64le', 'KEEP=a=b', 'FROM_ENV']):
            with self.subTest(image_args=image_args):
                self.mock_konflux_client.start_pipeline_run_for_image_build.reset_mock()
                metadata = self._metadata()
                metadata.runtime.group_config = Model(
                    {
                        'konflux': {
                            'build_args': [
                                'RELEASE_VALUE=group-payload',
                                'ARCH=x86_64',
                            ]
                        }
                    }
                )
                metadata.config = Model({'konflux': {} if image_args is None else {'build_args': image_args}})
                self.builder._config.build_args = {'RELEASE_VALUE': 'runtime-payload', 'PATCH_VERSION': '19'}
                params = await self._run_start_build(metadata=metadata)
                values = dict(arg.partition('=')[::2] for arg in params.build_args)
                self.assertEqual(values['RELEASE_VALUE'], 'runtime-payload')
                self.assertEqual(values['PATCH_VERSION'], '19')
                self.assertEqual(values['ARCH'], 'x86_64' if image_args is None else 'ppc64le')
                self.assertEqual(sum(arg.startswith('RELEASE_VALUE=') for arg in params.build_args), 1)
                if image_args is not None:
                    self.assertEqual(values['KEEP'], 'a=b')
                    self.assertIn('FROM_ENV', params.build_args)

    async def test_no_build_argument_overrides_preserves_config(self):
        from artcommonlib.model import Model

        metadata = self._metadata()
        args = ['ARCH=x86_64', 'RELEASE_VALUE=config-payload']
        metadata.runtime.group_config = Model({'konflux': {'build_args': args}})
        params = await self._run_start_build(metadata=metadata)
        self.assertEqual(params.build_args, args)


class TestStartBuildExtraBuildArgs(TestStartBuildEnablePackageRegistryProxy):
    """Tests for KonfluxImageBuilderConfig.build_args overriding the build-args PLR param by key."""

    def _builder(self, build_args):
        return KonfluxImageBuilder(
            KonfluxImageBuilderConfig(
                base_dir=Path(self.temp_dir.name),
                group_name="openshift-4.22",
                namespace="test-namespace",
                plr_template="test-template",
                build_priority="5",
                build_args=build_args,
            )
        )

    async def test_extra_build_args_passed_when_image_has_none(self):
        self.builder = self._builder({"RELEASE_VERSION": "4.22.18", "DIGEST_MULTI": "sha256:abc"})
        build_params = await self._run_start_build()
        self.assertEqual(build_params.build_args, ["RELEASE_VERSION=4.22.18", "DIGEST_MULTI=sha256:abc"])

    async def test_extra_build_args_appended_after_image_build_args(self):
        self.builder = self._builder({"RELEASE_VERSION": "4.22.18"})
        metadata_factory = self._metadata

        def metadata_with_build_args(enable_package_registry_proxy=None):
            metadata = metadata_factory(enable_package_registry_proxy)
            image_konflux_config = {"build_args": ["FOO=bar"]}
            metadata.config.get.side_effect = lambda key, default=None: (
                image_konflux_config if key == "konflux" else default
            )
            return metadata

        self._metadata = metadata_with_build_args
        build_params = await self._run_start_build()
        self.assertEqual(build_params.build_args, ["FOO=bar", "RELEASE_VERSION=4.22.18"])

    async def test_extra_build_args_override_image_build_args_by_key(self):
        self.builder = self._builder({"FOO": "overridden"})
        metadata_factory = self._metadata

        def metadata_with_build_args(enable_package_registry_proxy=None):
            metadata = metadata_factory(enable_package_registry_proxy)
            image_konflux_config = {"build_args": ["FOO=bar"]}
            metadata.config.get.side_effect = lambda key, default=None: (
                image_konflux_config if key == "konflux" else default
            )
            return metadata

        self._metadata = metadata_with_build_args
        build_params = await self._run_start_build()
        self.assertEqual(build_params.build_args, ["FOO=overridden"])

    async def test_no_build_args_without_config_or_extra(self):
        build_params = await self._run_start_build()
        self.assertIsNone(build_params.build_args)


class TestNormalizeVersion(unittest.TestCase):
    """
    Tests for _normalize_version.
    """

    def test_two_segments_padded(self):
        """
        v4.20 -> v4.20.0
        """
        self.assertEqual(_normalize_version("v4.20"), "v4.20.0")

    def test_three_segments_unchanged(self):
        """
        v4.20.0 stays v4.20.0.
        """
        self.assertEqual(_normalize_version("v4.20.0"), "v4.20.0")

    def test_three_segments_nonzero_unchanged(self):
        """
        v4.20.1 stays v4.20.1.
        """
        self.assertEqual(_normalize_version("v4.20.1"), "v4.20.1")

    def test_no_prefix(self):
        """
        Works without the 'v' prefix too.
        """
        self.assertEqual(_normalize_version("4.20"), "4.20.0")

    def test_single_segment_unchanged(self):
        """
        A single segment is unchanged (only 2-segment gets padded).
        """
        self.assertEqual(_normalize_version("4"), "4")

    def test_four_segments_unchanged(self):
        """
        Four segments are left as-is.
        """
        self.assertEqual(_normalize_version("v4.20.0.1"), "v4.20.0.1")


class TestKonfluxImageBuilderGolangComponent(unittest.TestCase):
    """Test golang builder component name generation."""

    def test_get_golang_builder_component_name_basic(self):
        """Test basic golang builder component name generation."""
        nvr = "openshift-golang-builder-container-v1.25.8-202604081607.p0.g2aa6a05.el8"
        expected = "golang-builder-v1.25-rhel8"
        result = konflux_golang_builder_component_name(nvr)
        self.assertEqual(result, expected)

    def test_get_golang_builder_component_name_el9(self):
        """Test golang builder component name with el9."""
        nvr = "openshift-golang-builder-container-v1.24.13-202603271102.p2.ge8e5642.el9"
        expected = "golang-builder-v1.24-rhel9"
        result = konflux_golang_builder_component_name(nvr)
        self.assertEqual(result, expected)

    def test_get_golang_builder_component_name_various_versions(self):
        """Test various golang versions extract major.minor correctly."""
        test_cases = [
            ("openshift-golang-builder-container-v1.25.8-202604081607.p0.g2aa6a05.el8", "golang-builder-v1.25-rhel8"),
            ("openshift-golang-builder-container-v1.24.13-202603271102.p2.ge8e5642.el9", "golang-builder-v1.24-rhel9"),
            ("openshift-golang-builder-container-v1.19.13-202604151155.p2.g47c3be5.el9", "golang-builder-v1.19-rhel9"),
            ("openshift-golang-builder-container-v1.23.10-202604151125.p2.gd0321dd.el9", "golang-builder-v1.23-rhel9"),
            ("openshift-golang-builder-container-v1.21.13-202603251649.p0.g670cbfa.el9", "golang-builder-v1.21-rhel9"),
            ("openshift-golang-builder-container-v1.22.12-202603171846.p2.g3a22db8.el8", "golang-builder-v1.22-rhel8"),
            ("openshift-golang-builder-container-v1.20.12-202604101100.p0.g6e050e4.el8", "golang-builder-v1.20-rhel8"),
        ]

        for nvr, expected in test_cases:
            with self.subTest(nvr=nvr):
                result = konflux_golang_builder_component_name(nvr)
                self.assertEqual(result, expected)

    def test_get_golang_builder_component_name_comprehensive_dataset(self):
        """Test with comprehensive dataset of real NVRs."""
        test_nvrs = [
            ("openshift-golang-builder-container-v1.25.8-202604081607.p0.g2aa6a05.el8", "golang-builder-v1.25-rhel8"),
            ("openshift-golang-builder-container-v1.25.8-202604081723.p0.gf28329a.el9", "golang-builder-v1.25-rhel9"),
            ("openshift-golang-builder-container-v1.25.8-202604081550.p2.gf28329a.el9", "golang-builder-v1.25-rhel9"),
            ("openshift-golang-builder-container-v1.25.8-202604150842.p2.g2aa6a05.el8", "golang-builder-v1.25-rhel8"),
            ("openshift-golang-builder-container-v1.19.13-202604151155.p2.g47c3be5.el9", "golang-builder-v1.19-rhel9"),
            ("openshift-golang-builder-container-v1.23.10-202604151125.p2.gd0321dd.el9", "golang-builder-v1.23-rhel9"),
            ("openshift-golang-builder-container-v1.24.13-202604151125.p2.g04d2cd5.el9", "golang-builder-v1.24-rhel9"),
            ("openshift-golang-builder-container-v1.21.13-202603251649.p0.g670cbfa.el9", "golang-builder-v1.21-rhel9"),
            ("openshift-golang-builder-container-v1.25.7-202604020943.p2.g5015a16.el9", "golang-builder-v1.25-rhel9"),
            ("openshift-golang-builder-container-v1.25.7-202604021351.p2.g5015a16.el9", "golang-builder-v1.25-rhel9"),
            ("openshift-golang-builder-container-v1.22.12-202603171846.p2.g3a22db8.el8", "golang-builder-v1.22-rhel8"),
            ("openshift-golang-builder-container-v1.24.13-202603270926.p2.g1f0d617.el8", "golang-builder-v1.24-rhel8"),
            ("openshift-golang-builder-container-v1.24.13-202603271102.p2.ge8e5642.el9", "golang-builder-v1.24-rhel9"),
            ("openshift-golang-builder-container-v1.20.12-202604101100.p0.g6e050e4.el8", "golang-builder-v1.20-rhel8"),
        ]

        for nvr, expected in test_nvrs:
            with self.subTest(nvr=nvr):
                result = konflux_golang_builder_component_name(nvr)
                self.assertEqual(result, expected, f"Failed for NVR: {nvr}")

    def test_get_golang_builder_component_name_unknown_el_raises(self):
        """Anything that is not exactly .el8/.el9/.el10 raises instead of defaulting to rhel9."""
        nvrs = [
            "openshift-golang-builder-container-v1.25.8-202604081607.p0.g2aa6a05.unknown",
            "openshift-golang-builder-container-v1.25.8-202604081607.p0.g2aa6a05",
            "openshift-golang-builder-container-v1.25.8-202604081607.p0.g2aa6a05.el7",
            "openshift-golang-builder-container-v1.25.8-202604081607.p0.g2aa6a05.el11",
            "openshift-golang-builder-container-v1.25.8-202604081607.p0.g2aa6a05.el9_6",
            "openshift-golang-builder-container-v1.25.8-202604081607.p0.g2aa6a05.scos9",
        ]
        for nvr in nvrs:
            with self.subTest(nvr=nvr):
                with self.assertRaisesRegex(GolangBuilderComponentNameError, "Cannot map golang builder NVR"):
                    konflux_golang_builder_component_name(nvr)

    def test_get_golang_builder_component_name_error_is_value_error(self):
        """Callers that already catch ValueError keep working."""
        with self.assertRaises(ValueError):
            konflux_golang_builder_component_name("openshift-golang-builder-container-v1.25.8-1.p0.g2aa6a05.el7")

    def test_get_golang_builder_component_name_plain_distgit_key(self):
        """Plain openshift-golang-builder-X-Y.rhelN keys map normally."""
        test_cases = [
            (
                "openshift-golang-builder-container-v1.25.8-1.p0.g2aa6a05.el8",
                "openshift-golang-builder-1-25.rhel8",
                "golang-builder-v1.25-rhel8",
            ),
            (
                "openshift-golang-builder-container-v1.25.8-1.p0.g2aa6a05.el9",
                "openshift-golang-builder-1-25.rhel9",
                "golang-builder-v1.25-rhel9",
            ),
            (
                "openshift-golang-builder-container-v1.26.2-1.p0.g2aa6a05.el10",
                "openshift-golang-builder-1-26.rhel10",
                "golang-builder-v1.26-rhel10",
            ),
        ]
        for nvr, distgit_key, expected in test_cases:
            with self.subTest(distgit_key=distgit_key):
                self.assertEqual(konflux_golang_builder_component_name(nvr, distgit_key=distgit_key), expected)

    def test_get_golang_builder_component_name_variant_distgit_key_raises(self):
        """rhel9-4 / rhel9-6 variants build plain .el9 NVRs; the key keeps them off golang-builder-vX.Y-rhel9."""
        nvr = "openshift-golang-builder-container-v1.25.8-202604081723.p0.gf28329a.el9"
        for distgit_key in [
            "openshift-golang-builder-1-25.rhel9-4",
            "openshift-golang-builder-1-25.rhel9-6",
            "openshift-golang-builder-1-25.rhel8",
            "openshift-golang-builder-1-25.rhel10",
            "test-image",
        ]:
            with self.subTest(distgit_key=distgit_key):
                with self.assertRaisesRegex(GolangBuilderComponentNameError, "Refusing to map golang builder"):
                    konflux_golang_builder_component_name(nvr, distgit_key=distgit_key)

    def test_get_golang_builder_component_name_version_without_v_prefix(self):
        """Test version without 'v' prefix."""
        nvr = "openshift-golang-builder-container-1.25.8-202604081607.p0.g2aa6a05.el8"
        expected = "golang-builder-v1.25-rhel8"
        result = konflux_golang_builder_component_name(nvr)
        self.assertEqual(result, expected)

    def test_get_golang_builder_component_name_single_version_part(self):
        """Test with single version part (fallback behavior)."""
        nvr = "openshift-golang-builder-container-v1-202604081607.p0.g2aa6a05.el9"
        expected = "golang-builder-v1-rhel9"  # Should fallback to original version
        result = konflux_golang_builder_component_name(nvr)
        self.assertEqual(result, expected)

    def test_get_golang_builder_component_name_edge_cases(self):
        """Test edge cases and boundary conditions."""
        test_cases = [
            # Two-part version (standard case)
            ("openshift-golang-builder-container-v1.24-202604081607.p0.g2aa6a05.el9", "golang-builder-v1.24-rhel9"),
            # Three-part version
            ("openshift-golang-builder-container-v1.24.0-202604081607.p0.g2aa6a05.el8", "golang-builder-v1.24-rhel8"),
            # Four-part version
            ("openshift-golang-builder-container-v1.24.0.1-202604081607.p0.g2aa6a05.el9", "golang-builder-v1.24-rhel9"),
        ]

        for nvr, expected in test_cases:
            with self.subTest(nvr=nvr):
                result = konflux_golang_builder_component_name(nvr)
                self.assertEqual(result, expected)

    def test_get_golang_builder_component_name_el10(self):
        """Test golang builder component name with el10."""
        test_cases = [
            (
                "openshift-golang-builder-container-v1.26.10-202610231157.p2.gfa5e690.assembly.stream.el10",
                "golang-builder-v1.26-rhel10",
            ),
            (
                "openshift-golang-builder-container-v1.25.14-202610231156.p2.gfa5e690.assembly.stream.el10",
                "golang-builder-v1.25-rhel10",
            ),
            (
                "openshift-golang-builder-container-v1.24.13-202610231156.p2.gfa5e690.assembly.stream.el10",
                "golang-builder-v1.24-rhel10",
            ),
        ]
        for nvr, expected in test_cases:
            with self.subTest(nvr=nvr):
                result = konflux_golang_builder_component_name(nvr)
                self.assertEqual(result, expected)


class TestGetInstalledPackages(unittest.IsolatedAsyncioTestCase):
    """Tests for KonfluxImageBuilder.get_installed_packages() SBOM parsing."""

    def _make_spdx_sbom(self, packages):
        """Build a minimal SPDX-2.3 SBOM with the given package dicts."""
        return {
            "spdxVersion": "SPDX-2.3",
            "packages": packages,
        }

    def _make_rpm_package(self, purl_string, name="pkg"):
        """Build a minimal SPDX package entry with a PURL external ref."""
        return {
            "SPDXID": f"SPDXRef-{name}",
            "name": name,
            "externalRefs": [
                {
                    "referenceCategory": "PACKAGE_MANAGER",
                    "referenceLocator": purl_string,
                    "referenceType": "purl",
                }
            ],
        }

    async def test_old_format_with_upstream(self):
        """Mobster <1.2.1: PURLs include upstream qualifier -> source_rpms derived from upstream."""
        sbom = self._make_spdx_sbom(
            [
                self._make_rpm_package(
                    "pkg:rpm/redhat/acl@2.3.1-4.el9?arch=x86_64&upstream=acl-2.3.1-4.el9.src.rpm&distro=rhel-9.8",
                    name="acl",
                ),
                self._make_rpm_package(
                    "pkg:rpm/redhat/libacl@2.3.1-4.el9?arch=x86_64&upstream=acl-2.3.1-4.el9.src.rpm&distro=rhel-9.8",
                    name="libacl",
                ),
            ]
        )

        with patch("doozerlib.backend.konflux_image_builder.exectools.cmd_gather_async") as mock_cmd:
            import json

            mock_cmd.return_value = (0, json.dumps(sbom), "")
            package_nvrs, source_rpms = await KonfluxImageBuilder.get_installed_packages(
                "quay.io/test/image@sha256:abc", ["x86_64"]
            )

        self.assertEqual(package_nvrs, {"acl-2.3.1-4.el9", "libacl-2.3.1-4.el9"})
        self.assertEqual(source_rpms, {"acl-2.3.1-4.el9"})

    async def test_new_format_without_upstream(self):
        """Mobster >=1.2.1: PURLs lack upstream -> binary NVR used as fallback for source_rpms."""
        sbom = self._make_spdx_sbom(
            [
                self._make_rpm_package(
                    "pkg:rpm/redhat/acl@2.3.1-4.el9?arch=x86_64&checksum=sha256:150d7232&repository_id=rhel-9-baseos",
                    name="acl",
                ),
                self._make_rpm_package(
                    "pkg:rpm/redhat/bash@5.1.8-9.el9?arch=x86_64&checksum=sha256:d3adf8b0&repository_id=rhel-9-baseos",
                    name="bash",
                ),
            ]
        )

        with patch("doozerlib.backend.konflux_image_builder.exectools.cmd_gather_async") as mock_cmd:
            import json

            mock_cmd.return_value = (0, json.dumps(sbom), "")
            package_nvrs, source_rpms = await KonfluxImageBuilder.get_installed_packages(
                "quay.io/test/image@sha256:abc", ["x86_64"]
            )

        self.assertEqual(package_nvrs, {"acl-2.3.1-4.el9", "bash-5.1.8-9.el9"})
        self.assertEqual(source_rpms, {"acl-2.3.1-4.el9", "bash-5.1.8-9.el9"})

    async def test_mixed_format(self):
        """Some PURLs have upstream (old), some don't (new) -> both paths work."""
        sbom = self._make_spdx_sbom(
            [
                self._make_rpm_package(
                    "pkg:rpm/redhat/acl@2.3.1-4.el9?arch=x86_64&upstream=acl-2.3.1-4.el9.src.rpm&distro=rhel-9.8",
                    name="acl",
                ),
                self._make_rpm_package(
                    "pkg:rpm/redhat/bash@5.1.8-9.el9?arch=x86_64&checksum=sha256:d3adf8b0&repository_id=rhel-9-baseos",
                    name="bash",
                ),
            ]
        )

        with patch("doozerlib.backend.konflux_image_builder.exectools.cmd_gather_async") as mock_cmd:
            import json

            mock_cmd.return_value = (0, json.dumps(sbom), "")
            package_nvrs, source_rpms = await KonfluxImageBuilder.get_installed_packages(
                "quay.io/test/image@sha256:abc", ["x86_64"]
            )

        self.assertEqual(package_nvrs, {"acl-2.3.1-4.el9", "bash-5.1.8-9.el9"})
        self.assertEqual(source_rpms, {"acl-2.3.1-4.el9", "bash-5.1.8-9.el9"})

    async def test_packages_without_purls_ignored(self):
        """Contextualized SBOM entries without PURLs do not prevent RPM extraction."""
        for references in (
            {},
            {"externalRefs": []},
            {
                "externalRefs": [
                    {
                        "referenceCategory": "SECURITY",
                        "referenceType": "cpe23Type",
                        "referenceLocator": "cpe:2.3:a:example:builder:1:*:*:*:*:*:*:*",
                    }
                ]
            },
        ):
            with self.subTest(references=references):
                sbom = self._make_spdx_sbom(
                    [
                        self._make_rpm_package(
                            "pkg:rpm/redhat/libacl@2.3.1-4.el9?arch=x86_64&upstream=acl-2.3.1-4.el9.src.rpm",
                            name="libacl",
                        ),
                        {
                            "SPDXID": "SPDXRef-image-golang-builder-intermediate",
                            "name": "golang-builder-intermediate",
                            "downloadLocation": "NOASSERTION",
                            "filesAnalyzed": False,
                            **references,
                        },
                        self._make_rpm_package(
                            "pkg:rpm/redhat/bash@5.1.8-9.el9?arch=x86_64&repository_id=baseos",
                            name="bash",
                        ),
                    ]
                )

                with patch("doozerlib.backend.konflux_image_builder.exectools.cmd_gather_async") as mock_cmd:
                    import json

                    mock_cmd.return_value = (0, json.dumps(sbom), "")
                    package_nvrs, source_rpms = await KonfluxImageBuilder.get_installed_packages(
                        "quay.io/test/image@sha256:abc", ["x86_64"]
                    )

                self.assertEqual(package_nvrs, {"libacl-2.3.1-4.el9", "bash-5.1.8-9.el9"})
                self.assertEqual(source_rpms, {"acl-2.3.1-4.el9", "bash-5.1.8-9.el9"})

    async def test_gpg_pubkey_filtered_out(self):
        """gpg-pubkey pseudo-packages should be skipped."""
        sbom = self._make_spdx_sbom(
            [
                self._make_rpm_package(
                    "pkg:rpm/redhat/gpg-pubkey@5a6340b3-6229229e?arch=noarch&distro=rhel-9.8",
                    name="gpg-pubkey",
                ),
                self._make_rpm_package(
                    "pkg:rpm/redhat/acl@2.3.1-4.el9?arch=x86_64&checksum=sha256:150d7232&repository_id=rhel-9-baseos",
                    name="acl",
                ),
            ]
        )

        with patch("doozerlib.backend.konflux_image_builder.exectools.cmd_gather_async") as mock_cmd:
            import json

            mock_cmd.return_value = (0, json.dumps(sbom), "")
            package_nvrs, source_rpms = await KonfluxImageBuilder.get_installed_packages(
                "quay.io/test/image@sha256:abc", ["x86_64"]
            )

        self.assertEqual(package_nvrs, {"acl-2.3.1-4.el9"})
        self.assertNotIn("gpg-pubkey-5a6340b3-6229229e", package_nvrs)

    async def test_src_arch_filtered_out(self):
        """Source RPM entries (arch=src) should be skipped."""
        sbom = self._make_spdx_sbom(
            [
                self._make_rpm_package(
                    "pkg:rpm/redhat/acl@2.3.1-4.el9?arch=src",
                    name="acl",
                ),
                self._make_rpm_package(
                    "pkg:rpm/redhat/bash@5.1.8-9.el9?arch=x86_64&checksum=sha256:abc&repository_id=rhel-9-baseos",
                    name="bash",
                ),
            ]
        )

        with patch("doozerlib.backend.konflux_image_builder.exectools.cmd_gather_async") as mock_cmd:
            import json

            mock_cmd.return_value = (0, json.dumps(sbom), "")
            package_nvrs, source_rpms = await KonfluxImageBuilder.get_installed_packages(
                "quay.io/test/image@sha256:abc", ["x86_64"]
            )

        self.assertEqual(package_nvrs, {"bash-5.1.8-9.el9"})
        self.assertNotIn("acl-2.3.1-4.el9", package_nvrs)

    async def test_empty_sbom_raises_error(self):
        """An SBOM with no RPMs should raise ChildProcessError."""
        sbom = self._make_spdx_sbom(
            [
                {
                    "SPDXID": "SPDXRef-image-golang-builder-intermediate",
                    "name": "golang-builder-intermediate",
                },
                self._make_rpm_package(
                    "pkg:npm/%40npmcli/agent@2.2.2",
                    name="@npmcli/agent",
                ),
            ]
        )

        with patch("doozerlib.backend.konflux_image_builder.exectools.cmd_gather_async") as mock_cmd:
            import json

            mock_cmd.return_value = (0, json.dumps(sbom), "")
            with self.assertRaises(ChildProcessError):
                await KonfluxImageBuilder.get_installed_packages("quay.io/test/image@sha256:abc", ["x86_64"])

    async def test_non_rpm_packages_ignored(self):
        """Non-RPM packages (npm, oci) are ignored."""
        sbom = self._make_spdx_sbom(
            [
                self._make_rpm_package(
                    "pkg:npm/%40npmcli/agent@2.2.2",
                    name="@npmcli/agent",
                ),
                self._make_rpm_package(
                    "pkg:oci/art-images@sha256:abc?repository_url=quay.io/test",
                    name="art-images",
                ),
                self._make_rpm_package(
                    "pkg:rpm/redhat/bash@5.1.8-9.el9?arch=x86_64&checksum=sha256:abc&repository_id=baseos",
                    name="bash",
                ),
            ]
        )

        with patch("doozerlib.backend.konflux_image_builder.exectools.cmd_gather_async") as mock_cmd:
            import json

            mock_cmd.return_value = (0, json.dumps(sbom), "")
            package_nvrs, source_rpms = await KonfluxImageBuilder.get_installed_packages(
                "quay.io/test/image@sha256:abc", ["x86_64"]
            )

        self.assertEqual(package_nvrs, {"bash-5.1.8-9.el9"})

    async def test_multiple_arches(self):
        """Results are merged across arches."""
        sbom_amd64 = self._make_spdx_sbom(
            [
                self._make_rpm_package(
                    "pkg:rpm/redhat/acl@2.3.1-4.el9?arch=x86_64&checksum=sha256:aaa&repository_id=baseos",
                    name="acl",
                ),
            ]
        )
        sbom_arm64 = self._make_spdx_sbom(
            [
                self._make_rpm_package(
                    "pkg:rpm/redhat/acl@2.3.1-4.el9?arch=aarch64&checksum=sha256:bbb&repository_id=baseos",
                    name="acl",
                ),
                self._make_rpm_package(
                    "pkg:rpm/redhat/bash@5.1.8-9.el9?arch=aarch64&checksum=sha256:ccc&repository_id=baseos",
                    name="bash",
                ),
            ]
        )

        import json

        async def mock_cmd(cmd, env=None):
            if "amd64" in " ".join(cmd):
                return (0, json.dumps(sbom_amd64), "")
            return (0, json.dumps(sbom_arm64), "")

        with patch("doozerlib.backend.konflux_image_builder.exectools.cmd_gather_async", side_effect=mock_cmd):
            package_nvrs, source_rpms = await KonfluxImageBuilder.get_installed_packages(
                "quay.io/test/image@sha256:abc", ["x86_64", "aarch64"]
            )

        self.assertEqual(package_nvrs, {"acl-2.3.1-4.el9", "bash-5.1.8-9.el9"})


class TestResolveSourcePackageNvrs(unittest.TestCase):
    """Tests for KonfluxImageBuilder._resolve_source_package_nvrs()."""

    def test_empty_source_rpms(self):
        """Empty set returns empty set."""
        runtime = MagicMock()
        result = KonfluxImageBuilder._resolve_source_package_nvrs(set(), runtime)
        self.assertEqual(result, set())

    def test_all_valid_build_nvrs(self):
        """NVRs that are already valid Brew builds pass through unchanged."""
        session = MagicMock()
        runtime = MagicMock()
        runtime.shared_koji_client_session.return_value.__enter__ = MagicMock(return_value=session)
        runtime.shared_koji_client_session.return_value.__exit__ = MagicMock(return_value=False)

        call_count = [0]

        def make_multicall(*args, **kwargs):
            ctx = MagicMock()
            call_count[0] += 1

            def make_getBuild(nvr):
                t = MagicMock()
                t.result = {"name": "bash", "version": "5.1.8", "release": "9.el9", "build_id": 1}
                return t

            ctx.getBuild = make_getBuild
            ctx.__enter__ = MagicMock(return_value=ctx)
            ctx.__exit__ = MagicMock(return_value=False)
            return ctx

        session.multicall = make_multicall

        result = KonfluxImageBuilder._resolve_source_package_nvrs({"bash-5.1.8-9.el9"}, runtime)
        self.assertEqual(result, {"bash-5.1.8-9.el9"})

    def test_binary_nvrs_resolved_to_source(self):
        """Binary RPM NVR kernel-core resolved to source package NVR kernel."""
        session = MagicMock()
        runtime = MagicMock()
        runtime.shared_koji_client_session.return_value.__enter__ = MagicMock(return_value=session)
        runtime.shared_koji_client_session.return_value.__exit__ = MagicMock(return_value=False)

        call_count = [0]

        def make_multicall(*args, **kwargs):
            ctx = MagicMock()
            idx = call_count[0]
            call_count[0] += 1

            def make_getBuild(nvr_or_id):
                t = MagicMock()
                if idx == 0:
                    # First call: getBuild("kernel-core-4.18.0-372.el8") -> None
                    t.result = None
                else:
                    # Third call: getBuild(42) -> source package
                    t.result = {"name": "kernel", "version": "4.18.0", "release": "372.el8"}
                return t

            def make_getRPM(nvra):
                t = MagicMock()
                # Second call: getRPM("kernel-core-4.18.0-372.el8.x86_64") -> build_id
                t.result = {"build_id": 42}
                return t

            ctx.getBuild = make_getBuild
            ctx.getRPM = make_getRPM
            ctx.__enter__ = MagicMock(return_value=ctx)
            ctx.__exit__ = MagicMock(return_value=False)
            return ctx

        session.multicall = make_multicall

        result = KonfluxImageBuilder._resolve_source_package_nvrs({"kernel-core-4.18.0-372.el8"}, runtime)
        self.assertIn("kernel-4.18.0-372.el8", result)
        self.assertNotIn("kernel-core-4.18.0-372.el8", result)

    def test_noarch_fallback(self):
        """Binary RPM not found as x86_64, resolved via noarch."""
        session = MagicMock()
        runtime = MagicMock()
        runtime.shared_koji_client_session.return_value.__enter__ = MagicMock(return_value=session)
        runtime.shared_koji_client_session.return_value.__exit__ = MagicMock(return_value=False)

        call_count = [0]

        def make_multicall(*args, **kwargs):
            ctx = MagicMock()
            idx = call_count[0]
            call_count[0] += 1

            def make_getBuild(nvr_or_id):
                t = MagicMock()
                if idx == 0:
                    t.result = None  # Not a build NVR
                elif idx == 3:
                    t.result = {"name": "basesystem", "version": "11", "release": "5.el8"}
                else:
                    t.result = None
                return t

            def make_getRPM(nvra):
                t = MagicMock()
                if idx == 1:
                    t.result = None  # x86_64 not found
                else:
                    t.result = {"build_id": 77}  # noarch found
                return t

            ctx.getBuild = make_getBuild
            ctx.getRPM = make_getRPM
            ctx.__enter__ = MagicMock(return_value=ctx)
            ctx.__exit__ = MagicMock(return_value=False)
            return ctx

        session.multicall = make_multicall

        result = KonfluxImageBuilder._resolve_source_package_nvrs({"basesystem-11-5.el8"}, runtime)
        self.assertIn("basesystem-11-5.el8", result)

    def test_mixed_valid_and_binary_nvrs(self):
        """Mix of valid build NVRs and binary NVRs both resolved correctly."""
        session = MagicMock()
        runtime = MagicMock()
        runtime.shared_koji_client_session.return_value.__enter__ = MagicMock(return_value=session)
        runtime.shared_koji_client_session.return_value.__exit__ = MagicMock(return_value=False)

        call_count = [0]

        def make_multicall(*args, **kwargs):
            ctx = MagicMock()
            idx = call_count[0]
            call_count[0] += 1
            getBuild_calls = [0]

            def make_getBuild(nvr_or_id):
                t = MagicMock()
                if idx == 0:
                    # First multicall: getBuild for both NVRs
                    call_idx = getBuild_calls[0]
                    getBuild_calls[0] += 1
                    if call_idx == 0:
                        # bash is a valid build NVR
                        t.result = {"name": "bash", "version": "5.1.8", "release": "9.el9"}
                    else:
                        # kernel-core is NOT a valid build NVR
                        t.result = None
                else:
                    # Third multicall: getBuild(build_id) for source package
                    t.result = {"name": "kernel", "version": "4.18.0", "release": "372.el8"}
                return t

            def make_getRPM(nvra):
                t = MagicMock()
                t.result = {"build_id": 42}
                return t

            ctx.getBuild = make_getBuild
            ctx.getRPM = make_getRPM
            ctx.__enter__ = MagicMock(return_value=ctx)
            ctx.__exit__ = MagicMock(return_value=False)
            return ctx

        session.multicall = make_multicall

        source_rpms = {"bash-5.1.8-9.el9", "kernel-core-4.18.0-372.el8"}
        result = KonfluxImageBuilder._resolve_source_package_nvrs(source_rpms, runtime)
        self.assertIn("bash-5.1.8-9.el9", result)
        self.assertIn("kernel-4.18.0-372.el8", result)
        self.assertNotIn("kernel-core-4.18.0-372.el8", result)


class TestTaskRunFirestore(unittest.TestCase):
    def setUp(self):
        environment = patch.dict(os.environ, {'ART_FIRESTORE_ENABLED': 'true'})
        environment.start()
        self.addCleanup(environment.stop)

        bq_patcher = patch('doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient')
        self.bq = bq_patcher.start().return_value.client.insert_rows_json
        self.addCleanup(bq_patcher.stop)
        client_patcher = patch('artcommonlib.firestore._get_client')
        self.client = client_patcher.start().return_value
        self.addCleanup(client_patcher.stop)
        self.insert = self.client['art-builds-firestore']['taskruns'].insert_many
        self.rows = [
            {'record_id': 'parent', 'task_run_uid': name, 'capture_time': '2026-12-04T10:00:00Z'}
            for name in ('task-1', 'task-2')
        ]

    def test_mirrors_only_after_bigquery_accepts_rows(self):
        events = []
        self.bq.side_effect = lambda *args, **kwargs: events.append('bigquery') or []
        self.insert.side_effect = lambda *args, **kwargs: events.append('firestore')
        KonfluxImageBuilder._insert_taskrun_rows(self.rows)
        self.assertEqual(events, ['bigquery', 'firestore'])
        self.assertEqual(len(self.insert.call_args.args[0]), 2)

    def test_bigquery_exception_prevents_firestore_write(self):
        self.bq.side_effect = RuntimeError('BigQuery unavailable')
        with self.assertRaises(RuntimeError):
            KonfluxImageBuilder._insert_taskrun_rows(self.rows)
        self.insert.assert_not_called()

    def test_partial_bigquery_failure_only_mirrors_accepted_rows(self):
        self.bq.return_value = [{'index': 1, 'errors': [{'reason': 'invalid'}]}]
        KonfluxImageBuilder._insert_taskrun_rows(self.rows)
        docs = self.insert.call_args.args[0]
        self.assertEqual([doc['task_run_uid'] for doc in docs], ['task-1'])

    def test_no_firestore_write_when_bigquery_rejects_all_rows(self):
        self.bq.return_value = [{'index': 0}, {'index': 1}]
        KonfluxImageBuilder._insert_taskrun_rows(self.rows)
        self.insert.assert_not_called()

    def test_firestore_failure_does_not_fail_taskrun_insert(self):
        self.bq.return_value = []
        self.insert.side_effect = TimeoutError('Firestore unavailable')
        with self.assertLogs('artcommonlib.firestore', level='WARNING'):
            KonfluxImageBuilder._insert_taskrun_rows(self.rows)
        self.bq.assert_called_once()
