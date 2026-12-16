import asyncio
import json
import unittest
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch

from elliottlib.cli.konflux_release_cli import CreateReleaseCli
from elliottlib.shipment_model import ReleaseNotes, ShipmentConfig, Snapshot, SnapshotSpec
from parameterized import parameterized
from pyartcd.fbc_build import FbcBuildResult
from pyartcd.lp_shipment import ShipmentMRActiveStageError
from pyartcd.pipelines.prepare_release_lp import PrepareReleaseLPPipeline

_IMAGE_SHIPMENT_TAGS = [
    'v{{ assembly }}',
    'v{{ assembly }}-{{ incrementer }}',
    '{{ assembly }}',
    '{{ assembly }}-{{ incrementer }}',
]


class TestPrepareReleaseLPPipeline(unittest.TestCase):
    def _make_pipeline(self, **overrides):
        runtime = MagicMock()
        runtime.dry_run = overrides.pop('dry_run', True)
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {
            "build_config": {"ocp_build_data_repo_push_url": "https://github.com/test/ocp-build-data"},
            "gitlab_url": "https://gitlab.example.com",
        }

        kwargs = dict(
            runtime=runtime,
            group="acm-2.17",
            assembly="2.17.3",
        )
        kwargs.update(overrides)
        return PrepareReleaseLPPipeline(**kwargs)

    @patch('pyartcd.pipelines.prepare_release_lp.load_group_config', new_callable=AsyncMock)
    def test_timestamp_ordering_loads_effective_version_policy(self, load_config):
        load_config.return_value = {
            'product': 'openshift-logging',
            'version': 'auto',
            'image_build_ordering': 'timestamp',
        }
        pipeline = self._make_pipeline(group='logging-6.5', assembly='6.5.7')
        self.assertEqual(asyncio.run(pipeline._load_product_from_group_config()), 'openshift-logging')
        self.assertTrue(pipeline._auto_build_version)
        self.assertEqual(pipeline._image_build_ordering, 'timestamp')

    @patch("pyartcd.pipelines.prepare_release_lp.resolve_shipment_release_plans")
    def test_shipment_resolves_registered_release_plans(self, mock_resolve):
        """Use strict canonical ReleasePlan resolution for prepare-release-lp."""
        mock_resolve.return_value = ("acm-stage", "acm-prod")
        pipeline = self._make_pipeline(create_mr=True)
        pipeline.product = "rhacm2"
        snapshot = Snapshot(spec=SnapshotSpec(application="acm-2-17", components=[]), nvrs=[])

        config = pipeline._create_shipment_config("image", snapshot)

        mock_resolve.assert_called_once_with(pipeline.shipment_data_repo, "acm-2-17")
        self.assertEqual(config.shipment.environments.stage.releasePlan, "acm-stage")
        self.assertEqual(config.shipment.environments.prod.releasePlan, "acm-prod")

    @patch('pyartcd.pipelines.prepare_release_lp.load_group_config', new_callable=AsyncMock)
    def test_image_shipment_generates_assembly_tags_with_or_without_release_notes(self, load_config):
        load_config.return_value = {'product': 'quay', 'version': 'auto'}
        pipeline = self._make_pipeline(group='quay-3.18', assembly='3.18.3')
        pipeline.product = asyncio.run(pipeline._load_product_from_group_config())
        load_config.assert_awaited_once_with(
            group='quay-3.18', assembly='3.18.3', doozer_data_path=pipeline.build_data_repo_url
        )
        snapshot = Snapshot(spec=SnapshotSpec(application='quay-3-18', components=[]), nvrs=[])
        for release_notes in (None, ReleaseNotes(type='RHSA')):
            with self.subTest(release_notes=release_notes):
                config = pipeline._create_shipment_config('image', snapshot, release_notes)
                dumped = config.model_dump(exclude_unset=True, exclude_none=True)
                self.assertEqual(
                    dumped['shipment']['data']['mapping']['defaults']['tags'],
                    _IMAGE_SHIPMENT_TAGS,
                )
                shipment = ShipmentConfig.model_validate(dumped).shipment
                self.assertEqual(shipment.data.releaseNotes, release_notes)
                for env in ('stage', 'prod'):
                    release = CreateReleaseCli.get_release_config(shipment, env, 'release', 'snapshot')
                    self.assertEqual(
                        release.data['mapping']['defaults']['tags'],
                        ['v3.18.3', 'v3.18.3-{{ incrementer }}', '3.18.3', '3.18.3-{{ incrementer }}'],
                    )
                    if release_notes is None:
                        self.assertNotIn('releaseNotes', release.data)

    @patch('pyartcd.pipelines.prepare_release_lp.load_group_config', new_callable=AsyncMock)
    def test_explicit_or_missing_build_version_generates_assembly_tags(self, load_config):
        pipeline = self._make_pipeline(group='quay-3.18', assembly='3.18.3')
        snapshot = Snapshot(spec=SnapshotSpec(application='quay-3-18', components=[]), nvrs=[])
        for version in ('3.18.3', None):
            with self.subTest(version=version):
                load_config.return_value = {'product': 'quay', 'version': version}
                pipeline.product = asyncio.run(pipeline._load_product_from_group_config())
                for release_notes in (None, ReleaseNotes(type='RHBA')):
                    config = pipeline._create_shipment_config('image', snapshot, release_notes)
                    self.assertEqual(
                        config.shipment.data.mapping.defaults.tags,
                        _IMAGE_SHIPMENT_TAGS,
                    )
                    self.assertEqual(config.shipment.data.releaseNotes, release_notes)

    @patch('pyartcd.pipelines.prepare_release_lp.load_group_config', new_callable=AsyncMock)
    def test_group_config_read_failure_stops_product_resolution(self, load_config):
        pipeline = self._make_pipeline()
        load_config.side_effect = RuntimeError('Cannot read group config')
        with self.assertRaisesRegex(RuntimeError, 'Cannot read group config'):
            asyncio.run(pipeline._load_product_from_group_config())

    def test_fbc_shipment_does_not_generate_assembly_tags(self):
        pipeline = self._make_pipeline()
        pipeline.product = 'rhacm2'
        snapshot = Snapshot(spec=SnapshotSpec(application='fbc-acm-2-17', components=[]), nvrs=[])
        config = pipeline._create_shipment_config('fbc', snapshot, ReleaseNotes(type='RHBA'))
        self.assertTrue(config.shipment.metadata.fbc)
        self.assertNotIn('data', config.model_dump(exclude_none=True)['shipment'])

    @patch("pyartcd.pipelines.prepare_release_lp.get_advisory_boilerplate")
    @patch.object(PrepareReleaseLPPipeline, "get_file_from_branch")
    def test_load_release_notes_template_uses_requested_advisory_type(self, mock_get_file, mock_get_boilerplate):
        mock_get_boilerplate.return_value = {
            "synopsis": "ACM {PRODUCT_MAJOR}.{PRODUCT_MINOR}.{PRODUCT_PATCH}",
            "topic": "ACM security fixes",
            "description": "ACM update",
            "solution": "For OCP {OCP_RELEASE_NOTES_VERSION} see ocp-{OCP_RELEASE_NOTES_VERSION_DASHED}-release-notes",
        }
        mock_get_file.return_value = b"OCP_RELEASE_NOTES_VERSION: \"4.18\"\n"

        pipeline = self._make_pipeline(group="acm-5.0", assembly="5.0.0")
        pipeline.product = "rhacm2"
        result = pipeline._load_release_notes_template(errata_type="RHSA")

        self.assertIsNotNone(result)
        self.assertEqual(result["solution"], "For OCP 4.18 see ocp-4-18-release-notes")
        mock_get_boilerplate.assert_called_once_with(
            runtime=pipeline,
            et_data={},
            art_advisory_key="rhacm2",
            errata_type="RHSA",
        )

    @patch("pyartcd.pipelines.prepare_release_lp.get_advisory_boilerplate")
    @patch.object(PrepareReleaseLPPipeline, "get_file_from_branch")
    def test_load_release_notes_template_uses_group_vars_without_ocp_release_notes_version(
        self, mock_get_file, mock_get_boilerplate
    ):
        mock_get_boilerplate.return_value = {
            "synopsis": "Red Hat build of OpenTelemetry {CPE_VERSION}.{PRODUCT_PATCH}",
            "topic": "OpenTelemetry",
            "description": "Operator {PRODUCT_MAJOR}.{PRODUCT_MINOR}.{PRODUCT_PATCH}",
            "solution": "CPE {CPE_VERSION}",
        }
        mock_get_file.return_value = b"vars:\n  CPE_VERSION: \"3.11\"\n"

        pipeline = self._make_pipeline(group="rhosdt-0.158", assembly="0.158.0")
        pipeline.product = "openshift-opentelemetry-operator"
        result = pipeline._load_release_notes_template()

        self.assertEqual(result["synopsis"], "Red Hat build of OpenTelemetry 3.11.0")
        self.assertEqual(result["description"], "Operator 0.158.0")
        self.assertEqual(result["solution"], "CPE 3.11")

    @patch("pyartcd.pipelines.prepare_release_lp.get_advisory_boilerplate")
    @patch.object(PrepareReleaseLPPipeline, "get_file_from_branch")
    def test_load_release_notes_template_skips_when_required_ocp_version_is_missing(
        self, mock_get_file, mock_get_boilerplate
    ):
        mock_get_boilerplate.return_value = {
            "synopsis": "OpenTelemetry update",
            "topic": "Topic",
            "description": "Description",
            "solution": "For OCP {OCP_RELEASE_NOTES_VERSION}, see ocp-{OCP_RELEASE_NOTES_VERSION_DASHED}-release-notes",
        }
        mock_get_file.return_value = b"vars:\n  CPE_VERSION: \"3.11\"\n"

        pipeline = self._make_pipeline(group="rhosdt-0.158", assembly="0.158.0")
        pipeline.product = "openshift-opentelemetry-operator"

        self.assertIsNone(pipeline._load_release_notes_template())

    def test_extract_operand_nvrs_from_assembly(self):
        """Should extract NVRs from assembly members.images."""
        pipeline = self._make_pipeline()
        assembly_config = {
            'assembly': {
                'type': 'standard',
                'basis': {'fbc_pullspecs': ['quay.io/test/fbc@sha256:abc']},
                'members': {
                    'images': [
                        {
                            'distgit_key': 'search-v2-api-container',
                            'metadata': {'is': {'nvr': 'search-v2-api-container-2.17.3-1'}},
                        },
                        {
                            'distgit_key': 'console-container',
                            'metadata': {'is': {'nvr': 'console-container-2.17.3-1'}},
                        },
                    ],
                },
            },
        }

        nvrs = pipeline._extract_operand_nvrs(assembly_config)
        self.assertEqual(len(nvrs), 2)
        self.assertIn('search-v2-api-container-2.17.3-1', nvrs)
        self.assertIn('console-container-2.17.3-1', nvrs)

    def test_extract_operand_nvrs_with_override_operator(self):
        """Should handle nvr! (override) entries from inherited assemblies."""
        pipeline = self._make_pipeline()
        assembly_config = {
            'assembly': {
                'type': 'standard',
                'basis': {'assembly': '2.17.2'},
                'members': {
                    'images': [
                        {
                            'distgit_key': 'search-v2-api-container',
                            'metadata': {'is': {'nvr!': 'search-v2-api-container-2.17.3-2'}},
                        },
                    ],
                },
            },
        }

        nvrs = pipeline._extract_operand_nvrs(assembly_config)
        self.assertEqual(len(nvrs), 1)
        self.assertIn('search-v2-api-container-2.17.3-2', nvrs)

    def test_extract_operand_nvrs_resolves_inherited_operators(self):
        """Inherited operators should be included when a delta assembly only overrides another image."""
        pipeline = self._make_pipeline()
        pipeline._releases_config = {
            'releases': {
                '2.17.2': {
                    'assembly': {
                        'members': {
                            'images': [
                                {
                                    'distgit_key': 'search-operator',
                                    'metadata': {'is': {'nvr': 'search-operator-container-2.17.2-1'}},
                                },
                                {
                                    'distgit_key': 'search-api',
                                    'metadata': {'is': {'nvr': 'search-api-container-2.17.2-1'}},
                                },
                            ],
                        },
                    },
                },
                '2.17.3': {
                    'assembly': {
                        'basis': {'assembly': '2.17.2'},
                        'members': {
                            'images': [
                                {
                                    'distgit_key': 'search-api',
                                    'metadata': {'is': {'nvr!': 'search-api-container-2.17.3-1'}},
                                },
                            ],
                        },
                    },
                },
            },
        }
        assembly_config = pipeline._releases_config['releases']['2.17.3']

        nvrs = pipeline._extract_operand_nvrs(assembly_config)

        self.assertEqual(
            nvrs,
            [
                'search-operator-container-2.17.2-1',
                'search-api-container-2.17.3-1',
            ],
        )

    def test_extract_operand_nvrs_empty_assembly(self):
        """Should return empty list for assembly with no members."""
        pipeline = self._make_pipeline()
        assembly_config = {
            'assembly': {
                'type': 'standard',
                'basis': {},
                'members': {'images': []},
            },
        }

        nvrs = pipeline._extract_operand_nvrs(assembly_config)
        self.assertEqual(nvrs, [])

    def test_doozer_command_uses_named_assembly(self):
        """Verify that doozer base command uses the named assembly, not 'stream'."""
        pipeline = self._make_pipeline()
        self.assertIn('--assembly=2.17.3', pipeline._doozer_base_command)
        self.assertNotIn('--assembly=stream', pipeline._doozer_base_command)
        self.assertIn('--group=acm-2.17', pipeline._doozer_base_command)

    def test_elliott_command_uses_named_assembly(self):
        """Verify that elliott base command uses the named assembly, not 'stream'."""
        pipeline = self._make_pipeline()
        self.assertIn('--assembly=2.17.3', pipeline._elliott_base_command)
        self.assertNotIn('--assembly=stream', pipeline._elliott_base_command)

    def test_check_env_vars_requires_gitlab_token(self):
        """Should raise when GITLAB_TOKEN is missing and create_mr is True."""
        pipeline = self._make_pipeline(create_mr=True)
        with patch.dict('os.environ', {}, clear=True):
            with self.assertRaises(ValueError):
                pipeline._check_env_vars()

    def test_cli_force_requires_create_mr(self):
        """Reject force when shipment MR creation is disabled."""
        from click.testing import CliRunner
        from pyartcd.pipelines.prepare_release_lp import prepare_release_lp
        from pyartcd.runtime import Runtime

        runtime = MagicMock(spec=Runtime)
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.config = {}
        asyncio.set_event_loop(asyncio.new_event_loop())
        result = CliRunner().invoke(
            prepare_release_lp,
            ["--group", "acm-2.17", "--assembly", "2.17.3", "--force"],
            obj=runtime,
            standalone_mode=False,
        )
        self.assertIn("--force requires --create-mr", str(result.exception))

    @patch("pyartcd.pipelines.prepare_release_lp.locks.run_with_lock", new_callable=AsyncMock)
    @patch("pyartcd.pipelines.prepare_release_lp.PrepareReleaseLPPipeline")
    def test_cli_locks_layered_product_shipment_updates(self, pipeline_cls, run_with_lock):
        """Serialize prepare-release shipment updates by group and assembly."""
        from click.testing import CliRunner
        from pyartcd.pipelines.prepare_release_lp import prepare_release_lp
        from pyartcd.runtime import Runtime

        async def await_pipeline(coro, **_kwargs):
            """Execute the coroutine passed through the mocked lock."""
            return await coro

        run_with_lock.side_effect = await_pipeline
        pipeline_cls.return_value.run = AsyncMock()
        runtime = MagicMock(spec=Runtime)
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.config = {}
        asyncio.set_event_loop(asyncio.new_event_loop())

        result = CliRunner().invoke(
            prepare_release_lp,
            ["--group", "acm-2.17", "--assembly", "2.17.3", "--create-mr", "--refresh-fbcs"],
            obj=runtime,
            standalone_mode=False,
        )

        self.assertIsNone(result.exception)
        self.assertTrue(pipeline_cls.call_args.kwargs["refresh_fbcs"])
        run_with_lock.assert_awaited_once()
        self.assertEqual(
            run_with_lock.await_args.kwargs["lock_name"],
            "lock:layered-product-shipment:acm-2.17:2.17.3",
        )


class TestPrepareReleaseLPMultiFBC(unittest.TestCase):
    """Tests for multi-FBC (multi-OCP-version) FBC builds in prepare-release-lp."""

    def _make_pipeline(self, **overrides):
        runtime = MagicMock()
        runtime.dry_run = overrides.pop('dry_run', True)
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {
            "build_config": {"ocp_build_data_repo_push_url": "https://github.com/test/ocp-build-data"},
        }

        kwargs = dict(
            runtime=runtime,
            group="logging-6.4",
            assembly="6.4.1",
        )
        kwargs.update(overrides)
        return PrepareReleaseLPPipeline(**kwargs)

    @patch.object(PrepareReleaseLPPipeline, '_load_ocp_target_versions', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.prepare_release_lp.build_fbc_catalogs', new_callable=AsyncMock)
    def test_trigger_fbc_build_uses_all_ocp_versions(self, mock_build_fbc_catalogs, mock_target_versions):
        """_trigger_fbc_build should request one build for every OCP target version."""
        mock_target_versions.return_value = ["4.18", "4.19", "4.20"]
        operator_nvrs = ["loki-rhel9-operator-container-6.4.1-1"]
        mock_build_fbc_catalogs.return_value = [
            FbcBuildResult("4.18", tuple(operator_nvrs), ("fbc-6.4.1-1.ocp4.18",), ("quay.io/fbc:a18",)),
            FbcBuildResult("4.19", tuple(operator_nvrs), ("fbc-6.4.1-1.ocp4.19",), ("quay.io/fbc:a19",)),
            FbcBuildResult("4.20", tuple(operator_nvrs), ("fbc-6.4.1-1.ocp4.20",), ("quay.io/fbc:a20",)),
        ]

        pipeline = self._make_pipeline(dry_run=False)
        nvrs, pullspecs = asyncio.run(pipeline._trigger_fbc_build(operator_nvrs))

        self.assertEqual(len(nvrs), 3)
        self.assertEqual(len(pullspecs), 3)
        mock_build_fbc_catalogs.assert_awaited_once()
        kwargs = mock_build_fbc_catalogs.await_args.kwargs
        self.assertEqual(
            kwargs["operator_nvrs_by_target"],
            {"4.18": operator_nvrs, "4.19": operator_nvrs, "4.20": operator_nvrs},
        )
        self.assertEqual(kwargs["build_priority"], "2")
        self.assertEqual(kwargs["max_concurrent_targets"], 10)
        self.assertFalse(kwargs["force"])
        self.assertTrue(kwargs["reset_to_prod"])
        self.assertFalse(kwargs["allow_partial"])

    @patch.object(PrepareReleaseLPPipeline, '_load_ocp_target_versions', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.prepare_release_lp.build_fbc_catalogs', new_callable=AsyncMock)
    def test_trigger_fbc_build_fallback_no_target_versions(self, mock_build_fbc_catalogs, mock_target_versions):
        """Without OCP_TARGET_VERSIONS, should fall back to single FBC build."""
        mock_target_versions.return_value = []
        operator_nvrs = ["loki-rhel9-operator-container-6.4.1-1"]
        mock_build_fbc_catalogs.return_value = [
            FbcBuildResult(None, tuple(operator_nvrs), ("fbc-6.4.1-1",), ("quay.io/test/fbc@sha256:single",))
        ]

        pipeline = self._make_pipeline(dry_run=False)
        nvrs, pullspecs = asyncio.run(pipeline._trigger_fbc_build(operator_nvrs))

        self.assertEqual(len(nvrs), 1)
        self.assertEqual(len(pullspecs), 1)
        self.assertEqual(mock_build_fbc_catalogs.await_args.kwargs["operator_nvrs_by_target"], {None: operator_nvrs})
        self.assertEqual(mock_build_fbc_catalogs.await_args.kwargs["build_priority"], "2")
        self.assertEqual(mock_build_fbc_catalogs.await_args.kwargs["max_concurrent_targets"], 10)

    @patch.object(PrepareReleaseLPPipeline, '_load_ocp_target_versions', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.prepare_release_lp.build_fbc_catalogs', new_callable=AsyncMock)
    def test_trigger_fbc_build_rejects_partial_results(self, mock_build, mock_versions):
        mock_versions.return_value = ["4.20"]
        mock_build.side_effect = RuntimeError("operator-b failed")
        pipeline = self._make_pipeline(dry_run=False)
        with self.assertRaisesRegex(RuntimeError, "operator-b failed"):
            asyncio.run(pipeline._trigger_fbc_build(["operator-a-container-1", "operator-b-container-1"]))
        self.assertFalse(mock_build.await_args.kwargs["allow_partial"])
        self.assertEqual(mock_build.await_args.kwargs["max_concurrent_targets"], 10)

    @patch.object(PrepareReleaseLPPipeline, '_load_ocp_target_versions', new_callable=AsyncMock)
    def test_trigger_fbc_build_dry_run_with_target_versions(self, mock_target_versions):
        """Dry run with target versions should not call doozer."""
        mock_target_versions.return_value = ["4.18", "4.19"]

        pipeline = self._make_pipeline(dry_run=True)
        result = asyncio.run(pipeline._trigger_fbc_build(["loki-rhel9-operator-container-6.4.1-1"]))

        self.assertEqual(result, ([], []))


class TestPrepareReleaseLPBundleScoping(unittest.TestCase):
    """Tests that bundle builds are scoped to assembly-pinned operators only."""

    def _make_pipeline(self, **overrides):
        runtime = MagicMock()
        runtime.dry_run = overrides.pop('dry_run', False)
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {
            "build_config": {"ocp_build_data_repo_push_url": "https://github.com/test/ocp-build-data"},
        }

        kwargs = dict(
            runtime=runtime,
            group="logging-6.0",
            assembly="6.0.15",
        )
        kwargs.update(overrides)
        return PrepareReleaseLPPipeline(**kwargs)

    @patch.object(PrepareReleaseLPPipeline, '_find_existing_bundles', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async', new_callable=AsyncMock)
    def test_filters_operators_not_in_assembly(self, mock_cmd, mock_find):
        """Operators not pinned in the assembly should be skipped, not built."""
        mock_find.return_value = {
            "metadata": [],
            "olm_builds_not_found": [
                "loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9",
                "ose-cluster-logging-operator-container-6.0.15-1.assembly.stream.el9",
            ],
            "olm_operator_nvrs": [
                "loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9",
                "ose-cluster-logging-operator-container-6.0.15-1.assembly.stream.el9",
            ],
        }
        mock_cmd.return_value = (
            0,
            json.dumps({"nvrs": ["loki-rhel9-operator-metadata-container-6.0.15-1"], "errors": []}),
            "",
        )

        pipeline = self._make_pipeline()
        operand_nvrs = ["loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9"]
        bundle_nvrs, operator_nvrs = asyncio.run(pipeline._trigger_bundle_build(operand_nvrs))

        cmd = mock_cmd.call_args[0][0]
        self.assertIn("loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9", cmd)
        self.assertNotIn("ose-cluster-logging-operator-container-6.0.15-1.assembly.stream.el9", cmd)
        self.assertEqual(operator_nvrs, ["loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9"])

    @patch.object(PrepareReleaseLPPipeline, '_find_existing_bundles', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async', new_callable=AsyncMock)
    def test_operator_discovery_preserves_exact_pin(self, mock_cmd, mock_find):
        """Identify the operator by name, then build the exact pinned NVR."""
        mock_find.return_value = {
            "metadata": [],
            "olm_builds_not_found": [
                "loki-rhel9-operator-container-6.0.15-202606051158.p2.g3d09d2c.assembly.stream.el9",
                "ose-cluster-logging-operator-container-6.0.15-202606051158.p2.assembly.stream.el9",
            ],
            "olm_operator_nvrs": [
                "loki-rhel9-operator-container-6.0.15-202606051158.p2.g3d09d2c.assembly.stream.el9",
                "ose-cluster-logging-operator-container-6.0.15-202606051158.p2.assembly.stream.el9",
            ],
        }
        mock_cmd.return_value = (
            0,
            json.dumps({"nvrs": ["loki-rhel9-operator-metadata-container-6.0.15-1"], "errors": []}),
            "",
        )

        pipeline = self._make_pipeline()
        # Assembly pins use an older timestamp
        operand_nvrs = ["loki-rhel9-operator-container-6.0.15-202606050226.p2.g3d09d2c.assembly.stream.el9"]
        bundle_nvrs, operator_nvrs = asyncio.run(pipeline._trigger_bundle_build(operand_nvrs))

        cmd = mock_cmd.call_args[0][0]
        self.assertIn(operand_nvrs[0], cmd)
        self.assertNotIn("loki-rhel9-operator-container-6.0.15-202606051158.p2.g3d09d2c.assembly.stream.el9", cmd)
        self.assertEqual(operator_nvrs, operand_nvrs)

    @patch.object(PrepareReleaseLPPipeline, '_find_existing_bundles', new_callable=AsyncMock)
    def test_all_operators_filtered_skips_build(self, mock_find):
        """When no operators are pinned in the assembly, bundle build should be skipped."""
        mock_find.return_value = {
            "metadata": ["existing-bundle-1"],
            "olm_builds_not_found": [
                "ose-cluster-logging-operator-container-6.0.15-1.assembly.stream.el9",
            ],
            "olm_operator_nvrs": [
                "ose-cluster-logging-operator-container-6.0.15-1.assembly.stream.el9",
            ],
        }

        pipeline = self._make_pipeline()
        operand_nvrs = ["some-operand-container-6.0.15-1"]
        bundle_nvrs, operator_nvrs = asyncio.run(pipeline._trigger_bundle_build(operand_nvrs))

        self.assertEqual(bundle_nvrs, [])
        self.assertEqual(operator_nvrs, [])

    @patch.object(PrepareReleaseLPPipeline, '_find_existing_bundles', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async', new_callable=AsyncMock)
    def test_stale_bundle_with_external_images_triggers_rebuild(self, mock_cmd, mock_find):
        """Bundles referencing old operand images must be rebuilt when the assembly pins a new version."""
        mock_find.return_value = {
            "metadata": [
                "loki-rhel9-operator-metadata-container-6.0.15-1.assembly.stream.el9-1",
            ],
            "olm_builds_not_found": [],
            "olm_operator_nvrs": [
                "loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9",
            ],
            "olm_builds_detail": {
                "loki-rhel9-operator-metadata-container-6.0.15-1.assembly.stream.el9-1": {
                    "operator_nvr": "loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9",
                    "operand_nvrs": [
                        "external",
                        "logging-loki-rhel9-container-6.0.15-OLD.assembly.stream.el9",
                    ],
                },
            },
        }
        mock_cmd.return_value = (
            0,
            json.dumps({"nvrs": ["loki-rhel9-operator-metadata-container-6.0.15-2"], "errors": []}),
            "",
        )

        pipeline = self._make_pipeline()
        operand_nvrs = [
            "loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9",
            "logging-loki-rhel9-container-6.0.15-NEW.assembly.stream.el9",
        ]
        bundle_nvrs, operator_nvrs = asyncio.run(pipeline._trigger_bundle_build(operand_nvrs))

        # The stale bundle should have been removed and a rebuild triggered
        mock_cmd.assert_called_once()
        cmd = mock_cmd.call_args[0][0]
        self.assertIn("--force", cmd)
        self.assertIn("--build-priority=2", cmd)
        self.assertIn("loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9", cmd)
        self.assertIn("loki-rhel9-operator-metadata-container-6.0.15-2", bundle_nvrs)
        # The old stale bundle should not be in the result
        self.assertNotIn("loki-rhel9-operator-metadata-container-6.0.15-1.assembly.stream.el9-1", bundle_nvrs)

    @patch.object(PrepareReleaseLPPipeline, '_find_existing_bundles', new_callable=AsyncMock)
    def test_matching_operands_with_external_images_reuses_bundle(self, mock_find):
        """Bundles whose operands match the assembly pins should be reused."""
        mock_find.return_value = {
            "metadata": [
                "loki-rhel9-operator-metadata-container-6.0.15-1.assembly.stream.el9-1",
            ],
            "olm_builds_not_found": [],
            "olm_operator_nvrs": [
                "loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9",
            ],
            "olm_builds_detail": {
                "loki-rhel9-operator-metadata-container-6.0.15-1.assembly.stream.el9-1": {
                    "operator_nvr": "loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9",
                    "operand_nvrs": [
                        "external",
                        "logging-loki-rhel9-container-6.0.15-SAME.assembly.stream.el9",
                    ],
                },
            },
        }

        pipeline = self._make_pipeline()
        operand_nvrs = [
            "loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9",
            "logging-loki-rhel9-container-6.0.15-SAME.assembly.stream.el9",
        ]
        bundle_nvrs, operator_nvrs = asyncio.run(pipeline._trigger_bundle_build(operand_nvrs))

        # The bundle should be reused since operands match
        self.assertEqual(bundle_nvrs, ["loki-rhel9-operator-metadata-container-6.0.15-1.assembly.stream.el9-1"])
        self.assertEqual(operator_nvrs, ["loki-rhel9-operator-container-6.0.15-1.assembly.stream.el9"])


class TestPrepareReleaseLPRun(unittest.TestCase):
    """Integration-level tests for the run() method with mocked externals."""

    def setUp(self):
        # These tests isolate MR/build orchestration; validator integration is covered separately.
        self.enterContext(
            patch("pyartcd.pipelines.prepare_release_lp.validate_snapshot_against_rpa", new_callable=AsyncMock)
        )

    def _make_pipeline(self, tmp_dir, **overrides):
        from pathlib import Path

        runtime = MagicMock()
        runtime.dry_run = True
        runtime.working_dir = Path(tmp_dir)
        runtime.config = {
            "build_config": {"ocp_build_data_repo_push_url": "https://github.com/test/ocp-build-data"},
        }

        kwargs = dict(
            runtime=runtime,
            group="acm-2.17",
            assembly="2.17.3",
        )
        kwargs.update(overrides)
        return PrepareReleaseLPPipeline(**kwargs)

    def test_run_selects_advisory_type_before_loading_template(self):
        """Generate GA RHEAs with or without bugs/templates, preserving RHSA precedence."""
        import tempfile

        cases = [
            ('2.17.0', None, 'RHEA'),
            ('v2.17.0', 'RHBA', 'RHEA'),
            ('2.17.0', 'RHSA', 'RHSA'),
            ('2.17.3', 'RHBA', 'RHBA'),
            ('2.17.3', None, None),
            ('2.17', 'RHBA', 'RHBA'),
            ('2.17', None, None),
        ]
        template = {field: f'Release {field}' for field in ('synopsis', 'topic', 'description', 'solution')}
        for assembly, generated_type, expected_type in cases:
            for release_template in (None, template):
                with self.subTest(assembly=assembly, generated_type=generated_type, template=release_template):
                    with tempfile.TemporaryDirectory() as tmp_dir:
                        pipeline = self._make_pipeline(tmp_dir, assembly=assembly)
                        pipeline._check_env_vars = MagicMock()
                        pipeline._setup_working_dir = MagicMock()
                        pipeline._load_product_from_group_config = AsyncMock(return_value='rhacm2')
                        pipeline._load_assembly = AsyncMock(return_value={'assembly': {'type': 'standard'}})
                        pipeline._extract_operand_nvrs = MagicMock(return_value=['acm-container-2.17.0-1'])
                        pipeline._trigger_bundle_build = AsyncMock(return_value=([], []))
                        pipeline._trigger_fbc_build = AsyncMock(return_value=([], []))
                        pipeline._create_snapshot = AsyncMock(
                            return_value=[Snapshot(spec=SnapshotSpec(application='acm-2-17', components=[]), nvrs=[])]
                        )
                        pipeline._generate_release_notes = MagicMock(
                            return_value=ReleaseNotes(type=generated_type) if generated_type else None
                        )
                        pipeline._load_release_notes_template = MagicMock(return_value=release_template)
                        pipeline._write_shipment_file = AsyncMock()

                        asyncio.run(pipeline.run())

                        pipeline._load_release_notes_template.assert_called_once_with(
                            errata_type=expected_type or 'RHBA'
                        )
                        shipment = pipeline._write_shipment_file.await_args.args[1].shipment
                        notes = shipment.data.releaseNotes if shipment.data else None
                        if expected_type or release_template:
                            self.assertEqual(notes.type, expected_type or 'RHBA')
                            if release_template:
                                for field, value in release_template.items():
                                    self.assertEqual(getattr(notes, field), value)
                        else:
                            self.assertIsNone(notes)

    def test_mismatched_group_and_assembly_fail_before_setup(self):
        """Reject a layered-product assembly from another release train immediately."""
        import tempfile

        with tempfile.TemporaryDirectory() as tmp_dir:
            pipeline = self._make_pipeline(tmp_dir, group="logging-6.2", assembly="6.5.13")
            pipeline._check_env_vars = MagicMock()
            pipeline._setup_working_dir = MagicMock()
            pipeline._trigger_bundle_build = AsyncMock()

            with self.assertRaisesRegex(ValueError, "Assembly '6.5.13' does not belong to group 'logging-6.2'"):
                asyncio.run(pipeline.run())

            pipeline._check_env_vars.assert_not_called()
            pipeline._setup_working_dir.assert_not_called()
            pipeline._trigger_bundle_build.assert_not_awaited()

    @patch('pyartcd.pipelines.prepare_release_lp.validate_fbc_related_images', new_callable=AsyncMock)
    def test_mismatched_generated_fbc_fails_before_snapshot(self, mock_validate_related):
        """Reject a generated FBC whose product version differs from the assembly."""
        import tempfile

        with tempfile.TemporaryDirectory() as tmp_dir:
            pipeline = self._make_pipeline(tmp_dir, group="logging-6.2", assembly="6.2.13")
            pipeline._check_env_vars = MagicMock()
            pipeline._setup_working_dir = MagicMock()
            pipeline._load_product_from_group_config = AsyncMock(return_value="openshift-logging")
            pipeline._load_assembly = AsyncMock(return_value={'assembly': {'type': 'standard'}})
            pipeline._trigger_bundle_build = AsyncMock(return_value=([], []))
            pipeline._trigger_fbc_build = AsyncMock(
                return_value=(
                    ["cluster-logging-operator-fbc-6.2.12-20260910151430.ocp4.16"],
                    ["quay.io/example/fbc@sha256:abc"],
                )
            )
            pipeline._create_snapshot = AsyncMock()

            with self.assertRaisesRegex(ValueError, "FBC NVRs do not match assembly '6.2.13'"):
                asyncio.run(pipeline.run())

            mock_validate_related.assert_not_awaited()
            pipeline._create_snapshot.assert_not_awaited()

    @patch('pyartcd.pipelines.prepare_release_lp.validate_fbc_related_images', new_callable=AsyncMock)
    def test_generated_fbc_without_nvr_fails_before_snapshot(self, mock_validate_related):
        """Reject generated FBC output that has no corresponding NVR."""
        import tempfile

        with tempfile.TemporaryDirectory() as tmp_dir:
            pipeline = self._make_pipeline(tmp_dir, group="logging-6.2", assembly="6.2.13")
            pipeline._check_env_vars = MagicMock()
            pipeline._setup_working_dir = MagicMock()
            pipeline._load_product_from_group_config = AsyncMock(return_value="openshift-logging")
            pipeline._load_assembly = AsyncMock(return_value={'assembly': {'type': 'standard'}})
            pipeline._trigger_bundle_build = AsyncMock(return_value=([], []))
            pipeline._trigger_fbc_build = AsyncMock(
                return_value=([], ["quay.io/example/fbc@sha256:abc"]),
            )
            pipeline._create_snapshot = AsyncMock()

            with self.assertRaisesRegex(ValueError, "Cannot match 1 generated FBC pullspecs to 0 FBC NVRs"):
                asyncio.run(pipeline.run())

            mock_validate_related.assert_not_awaited()
            pipeline._create_snapshot.assert_not_awaited()

    @patch('pyartcd.pipelines.prepare_release_lp.validate_shipment_mr_for_operation', new_callable=AsyncMock)
    def test_active_stage_blocks_before_expensive_build_work(self, mock_validate):
        """Reject unsafe reuse before bundle and FBC builds begin."""
        import tempfile

        mock_validate.side_effect = ShipmentMRActiveStageError("stage pipeline is running")
        with tempfile.TemporaryDirectory() as tmp_dir:
            pipeline = self._make_pipeline(tmp_dir, create_mr=True)
            pipeline._configured_shipment_mr_url = "https://gitlab.example/project/-/merge_requests/42"
            pipeline._check_env_vars = MagicMock()
            pipeline._setup_working_dir = MagicMock()
            pipeline._setup_shipment_repo = AsyncMock()
            pipeline._load_product_from_group_config = AsyncMock(return_value="rhacm2")
            pipeline._load_assembly = AsyncMock(return_value={'assembly': {'type': 'standard'}})
            pipeline._trigger_bundle_build = AsyncMock()
            pipeline.__dict__['_gitlab'] = MagicMock()

            with self.assertRaisesRegex(ShipmentMRActiveStageError, "stage pipeline is running"):
                asyncio.run(pipeline.run())

            pipeline._trigger_bundle_build.assert_not_awaited()

    def test_normal_run_reuses_existing_shipment_mr(self):
        """Reuse preserves Draft/Ready state and relies on GitLab to trigger CI."""
        for title in ('Shipment for rhacm2 2.17.3', 'Draft: Shipment for rhacm2 2.17.3'):
            for dry_run in (False, True):
                for changed in (False, True):
                    with self.subTest(title=title, dry_run=dry_run, changed=changed):
                        self._assert_reuses_existing_shipment_mr(title, dry_run, changed)

    @parameterized.expand([('nvr',), ('timestamp',)])
    @patch('pyartcd.pipelines.prepare_release_lp.validate_fbc_refresh_provenance', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.prepare_release_lp.validate_shipment_mr_for_operation', new_callable=AsyncMock)
    def test_refresh_reused_mr_checks_assembly_operator_before_fbc_build(self, policy, mock_validate, mock_guard):
        """A stale assembly operator cannot start FBC builds against an advanced MR."""
        import tempfile

        mr = MagicMock()
        mock_validate.return_value = (mr, MagicMock(active_stage=(), prod_attempts=()))
        mock_guard.side_effect = ValueError("older operator build")
        operator_nvr = "acm-operator-container-2.17.3-202610110001.p2.el9"
        with tempfile.TemporaryDirectory() as tmp_dir:
            pipeline = self._make_pipeline(tmp_dir, create_mr=True, refresh_fbcs=True)
            pipeline._image_build_ordering = policy
            pipeline._configured_shipment_mr_url = "https://gitlab.example/project/-/merge_requests/42"
            pipeline._check_env_vars = MagicMock()
            pipeline._setup_working_dir = MagicMock()
            pipeline._setup_shipment_repo = AsyncMock()
            pipeline._load_product_from_group_config = AsyncMock(return_value="rhacm2")
            pipeline._load_assembly = AsyncMock(
                return_value={'assembly': {'type': 'standard', 'members': {'images': []}}}
            )
            pipeline._trigger_bundle_build = AsyncMock(return_value=([], [operator_nvr]))
            pipeline._trigger_fbc_build = AsyncMock()
            pipeline.__dict__['_gitlab'] = MagicMock()

            with self.assertRaisesRegex(ValueError, "older operator build"):
                asyncio.run(pipeline.run())

            mock_guard.assert_awaited_once_with(
                pipeline.shipment_data_repo,
                mr,
                "rhacm2",
                "acm-2.17",
                "2.17.3",
                [operator_nvr],
                image_build_ordering=policy,
            )
            pipeline._trigger_fbc_build.assert_not_awaited()

    @patch('pyartcd.pipelines.prepare_release_lp.reconcile_shipment_mr', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.prepare_release_lp.validate_shipment_mr_for_operation', new_callable=AsyncMock)
    def _assert_reuses_existing_shipment_mr(self, title, dry_run, changed, mock_validate, mock_reconcile):
        import tempfile

        mr_url = "https://gitlab.example/project/-/merge_requests/42"
        existing_mr = MagicMock(
            state='opened',
            title=title,
            labels=['stage-release-success', 'reviewed'],
        )
        mock_validate.return_value = (existing_mr, MagicMock(active_stage=(), prod_attempts=()))
        mock_reconcile.return_value = changed

        with tempfile.TemporaryDirectory() as tmp_dir:
            pipeline = self._make_pipeline(tmp_dir, create_mr=True)
            pipeline.dry_run = dry_run
            pipeline._configured_shipment_mr_url = mr_url
            pipeline._check_env_vars = MagicMock()
            pipeline._setup_working_dir = MagicMock()
            pipeline._setup_shipment_repo = AsyncMock()
            pipeline._load_product_from_group_config = AsyncMock(return_value="rhacm2")
            pipeline._load_assembly = AsyncMock(
                return_value={
                    'assembly': {
                        'type': 'standard',
                        'basis': {'assembly': '2.17.2'},
                        'members': {
                            'images': [
                                {
                                    'distgit_key': 'search-v2-api-container',
                                    'metadata': {'is': {'nvr': 'search-v2-api-container-2.17.3-1'}},
                                }
                            ]
                        },
                        'group': {
                            'advisories': {'image': 12345},
                            'shipment': {'mr': mr_url},
                        },
                    }
                }
            )
            pipeline._trigger_bundle_build = AsyncMock(return_value=([], []))
            pipeline._trigger_fbc_build = AsyncMock(return_value=([], []))
            pipeline._create_snapshot = AsyncMock(return_value=[MagicMock()])
            shipment_config = MagicMock()
            pipeline._create_shipment_config = MagicMock(return_value=shipment_config)
            pipeline._load_release_notes_template = MagicMock(return_value=None)
            pipeline._verify_assembly_shipment_url = AsyncMock()
            pipeline._create_shipment_mr = AsyncMock()
            pipeline._update_assembly_with_shipment_url = AsyncMock()
            pipeline._set_shipment_mr_ready = AsyncMock()
            pipeline.__dict__['_gitlab'] = MagicMock()

            asyncio.run(pipeline.run())

            self.assertEqual(existing_mr.title, title)
            # Reconciliation owns conditional label clearing; the caller leaves status untouched.
            self.assertEqual(existing_mr.labels, ['stage-release-success', 'reviewed'])
            existing_mr.save.assert_not_called()
            self.assertEqual(mock_validate.await_count, 3)
            pipeline._verify_assembly_shipment_url.assert_awaited_once_with()
            mock_reconcile.assert_awaited_once_with(
                pipeline.shipment_data_repo,
                existing_mr,
                {'image': shipment_config},
                include_fbc_ocp_version=False,
                dry_run=dry_run,
            )
            self.assertEqual(pipeline.shipment_mr_url, mr_url)
            pipeline._create_shipment_mr.assert_not_awaited()
            pipeline._update_assembly_with_shipment_url.assert_not_awaited()
            pipeline._set_shipment_mr_ready.assert_not_awaited()
            pipeline._gitlab.set_mr_ready.assert_not_called()
            pipeline._gitlab.trigger_ci_pipeline.assert_not_called()

    @patch('pyartcd.pipelines.prepare_release_lp.validate_shipment_mr_for_operation', new_callable=AsyncMock)
    def test_force_closes_open_previous_mr_before_replacement(self, mock_validate):
        """Close an open stage-only MR before creating its replacement."""
        import tempfile

        previous_mr = MagicMock(
            state='opened',
            title='Shipment for rhacm2 2.17.3',
            labels=['stage-release-success', 'reviewed'],
        )
        ci_state = MagicMock(active_stage=('stage pipeline is running',), prod_attempts=())
        mock_validate.return_value = (previous_mr, ci_state)

        with tempfile.TemporaryDirectory() as tmp_dir:
            pipeline = self._make_pipeline(tmp_dir, create_mr=True, force=True)
            pipeline.dry_run = False
            pipeline.job_url = "https://console.example.com/tekton.dev~v1~PipelineRun/prepare-release-lp"
            pipeline._configured_shipment_mr_url = "https://gitlab.example/project/-/merge_requests/42"
            pipeline._check_env_vars = MagicMock()
            pipeline._setup_working_dir = MagicMock()
            pipeline._setup_shipment_repo = AsyncMock()
            pipeline._load_product_from_group_config = AsyncMock(return_value="rhacm2")
            pipeline._load_assembly = AsyncMock(
                return_value={
                    'assembly': {
                        'type': 'standard',
                        'members': {
                            'images': [
                                {
                                    'distgit_key': 'search-v2-api-container',
                                    'metadata': {'is': {'nvr': 'search-v2-api-container-2.17.3-1'}},
                                }
                            ]
                        },
                    }
                }
            )
            pipeline._trigger_bundle_build = AsyncMock(return_value=([], []))
            pipeline._trigger_fbc_build = AsyncMock(return_value=([], []))
            pipeline._create_snapshot = AsyncMock(return_value=[MagicMock()])
            pipeline._create_shipment_config = MagicMock(return_value=MagicMock())
            pipeline._load_release_notes_template = MagicMock(return_value=None)
            pipeline._verify_assembly_shipment_url = AsyncMock()
            operation_order = []
            pipeline._create_shipment_mr = AsyncMock(
                side_effect=lambda _: (
                    operation_order.append('create') or "https://gitlab.example/project/-/merge_requests/43"
                )
            )
            pipeline._update_assembly_with_shipment_url = AsyncMock(
                side_effect=lambda _: operation_order.append('pointer')
            )
            pipeline._set_shipment_mr_ready = AsyncMock()
            pipeline.__dict__['_gitlab'] = MagicMock()
            previous_mr.save.side_effect = lambda: operation_order.append('close')
            pipeline._gitlab.add_mr_comment.side_effect = lambda *_: operation_order.append('comment')

            asyncio.run(pipeline.run())

            self.assertEqual(previous_mr.title, 'Shipment for rhacm2 2.17.3')
            self.assertEqual(previous_mr.labels, ['stage-release-success', 'reviewed'])
            self.assertEqual(previous_mr.state_event, 'close')
            previous_mr.save.assert_called_once_with()
            self.assertEqual(mock_validate.await_count, 3)
            pipeline._create_shipment_mr.assert_awaited_once()
            pipeline._update_assembly_with_shipment_url.assert_awaited_once_with(
                "https://gitlab.example/project/-/merge_requests/43"
            )
            self.assertEqual(operation_order, ['close', 'create', 'pointer', 'comment'])
            pipeline._set_shipment_mr_ready.assert_awaited_once_with()
            comment_url, comment_body = pipeline._gitlab.add_mr_comment.call_args.args
            self.assertEqual(comment_url, "https://gitlab.example/project/-/merge_requests/42")
            self.assertIn("merge_requests/43", comment_body)
            self.assertIn("prepare-release-lp run", comment_body)

    def test_new_shipment_mr_waits_for_assembly_publication_before_starting_ci(self):
        """A blocked assembly PR leaves the new shipment MR in draft."""
        import tempfile

        with tempfile.TemporaryDirectory() as tmp_dir:
            pipeline = self._make_pipeline(tmp_dir, create_mr=True)
            pipeline.dry_run = False
            pipeline._check_env_vars = MagicMock()
            pipeline._setup_working_dir = MagicMock()
            pipeline._setup_shipment_repo = AsyncMock()
            pipeline._load_product_from_group_config = AsyncMock(return_value="rhacm2")
            pipeline._load_assembly = AsyncMock(return_value={'assembly': {'type': 'standard'}})
            pipeline._extract_operand_nvrs = MagicMock(return_value=['search-v2-api-container-2.17.3-1'])
            pipeline._trigger_bundle_build = AsyncMock(return_value=([], []))
            pipeline._trigger_fbc_build = AsyncMock(return_value=([], []))
            pipeline._create_snapshot = AsyncMock(return_value=[MagicMock()])
            pipeline._create_shipment_config = MagicMock(return_value=MagicMock())
            pipeline._load_release_notes_template = MagicMock(return_value=None)
            mr_url = "https://gitlab.example/project/-/merge_requests/42"
            pipeline._create_shipment_mr = AsyncMock(return_value=mr_url)
            pipeline._update_assembly_with_shipment_url = AsyncMock()
            pipeline.shipment_mr_url = mr_url
            pipeline.__dict__['_gitlab'] = MagicMock()
            mr = MagicMock()
            pipeline._gitlab.set_mr_ready = AsyncMock(return_value=mr)
            pipeline._gitlab.trigger_ci_pipeline = AsyncMock(return_value="https://gitlab.example/pipelines/42")

            with patch.object(
                pipeline, '_update_assembly_with_shipment_url', side_effect=TimeoutError('build-data PR timed out')
            ):
                with self.assertRaisesRegex(TimeoutError, 'build-data PR'):
                    asyncio.run(pipeline.run())
            pipeline._gitlab.set_mr_ready.assert_not_awaited()
            pipeline._gitlab.trigger_ci_pipeline.assert_not_awaited()
            pipeline._create_shipment_mr.reset_mock()

            with patch('pyartcd.pipelines.prepare_release_lp.asyncio.sleep', new_callable=AsyncMock):
                asyncio.run(pipeline.run())

            pipeline._create_shipment_mr.assert_awaited_once()
            pipeline._update_assembly_with_shipment_url.assert_awaited_once_with(mr_url)
            pipeline._gitlab.set_mr_ready.assert_awaited_once_with(mr_url)
            pipeline._gitlab.trigger_ci_pipeline.assert_awaited_once_with(mr)

    @patch.object(PrepareReleaseLPPipeline, '_load_release_notes_template', return_value=None)
    @patch.object(PrepareReleaseLPPipeline, '_create_snapshot', new_callable=AsyncMock)
    @patch.object(PrepareReleaseLPPipeline, '_trigger_fbc_build', new_callable=AsyncMock)
    @patch.object(PrepareReleaseLPPipeline, '_trigger_bundle_build', new_callable=AsyncMock)
    @patch.object(PrepareReleaseLPPipeline, '_load_assembly', new_callable=AsyncMock)
    @patch.object(PrepareReleaseLPPipeline, '_load_product_from_group_config', new_callable=AsyncMock)
    def test_run_includes_bundle_in_image_snapshot(
        self, mock_product, mock_assembly, mock_bundle, mock_fbc, mock_snapshot, mock_template
    ):
        import tempfile

        mock_product.return_value = "rhacm2"
        mock_assembly.return_value = {
            'assembly': {
                'type': 'standard',
                'basis': {'fbc_pullspecs': ['quay.io/test/fbc@sha256:abc']},
                'members': {
                    'images': [
                        {
                            'distgit_key': 'search-v2-api-container',
                            'metadata': {'is': {'nvr': 'search-v2-api-container-2.17.3-1'}},
                        },
                    ],
                },
            },
        }
        bundle_nvr = "search-v2-api-metadata-container-2.17.3-1"
        mock_bundle.return_value = ([bundle_nvr, bundle_nvr], [])
        mock_fbc.return_value = ([], [])
        mock_snapshot.return_value = []

        with tempfile.TemporaryDirectory() as tmp_dir:
            pipeline = self._make_pipeline(tmp_dir)
            asyncio.run(pipeline.run())

        mock_product.assert_called_once()
        mock_assembly.assert_called_once()
        mock_bundle.assert_called_once_with(['search-v2-api-container-2.17.3-1'])
        mock_fbc.assert_called_once_with([])
        mock_snapshot.assert_called_once_with(['search-v2-api-container-2.17.3-1', bundle_nvr])

    @patch('pyartcd.pipelines.prepare_release_lp.validate_fbc_related_images', new_callable=AsyncMock)
    @patch.object(PrepareReleaseLPPipeline, '_load_release_notes_template', return_value=None)
    @patch.object(PrepareReleaseLPPipeline, '_create_snapshot', new_callable=AsyncMock)
    @patch.object(PrepareReleaseLPPipeline, '_trigger_fbc_build', new_callable=AsyncMock)
    @patch.object(PrepareReleaseLPPipeline, '_trigger_bundle_build', new_callable=AsyncMock)
    @patch.object(PrepareReleaseLPPipeline, '_load_assembly', new_callable=AsyncMock)
    @patch.object(PrepareReleaseLPPipeline, '_load_product_from_group_config', new_callable=AsyncMock)
    def test_run_validates_multi_fbc(
        self,
        mock_product,
        mock_assembly,
        mock_bundle,
        mock_fbc,
        mock_snapshot,
        mock_template,
        mock_validate,
    ):
        """When multiple FBC NVRs are produced, consistency validation should run."""
        import tempfile

        mock_product.return_value = "logging"
        mock_assembly.return_value = {
            'assembly': {
                'type': 'standard',
                'members': {
                    'images': [
                        {'distgit_key': 'op1', 'metadata': {'is': {'nvr': 'op1-6.4.1-1'}}},
                    ]
                },
            },
        }
        mock_bundle.return_value = ([], [])
        mock_fbc.return_value = (
            ["fbc-6.4.1-1.ocp4.18", "fbc-6.4.1-1.ocp4.19"],
            ["quay.io/test/fbc@sha256:a18", "quay.io/test/fbc@sha256:a19"],
        )
        mock_validate.return_value = ["op1-6.4.1-1"]
        mock_snapshot.return_value = []

        with tempfile.TemporaryDirectory() as tmp_dir:
            pipeline = self._make_pipeline(tmp_dir, group="logging-6.4", assembly="6.4.1")
            asyncio.run(pipeline.run())

        mock_validate.assert_called_once_with(
            ["quay.io/test/fbc@sha256:a18", "quay.io/test/fbc@sha256:a19"],
            "logging",
            assembly="6.4.1",
            ignore_patch_version=False,
        )


class TestPrepareReleaseLPCreateSnapshot(unittest.TestCase):
    """Tests for _create_snapshot handling multi-document YAML from elliott."""

    def _make_pipeline(self, **overrides):
        runtime = MagicMock()
        runtime.dry_run = overrides.pop('dry_run', False)
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {
            "build_config": {"ocp_build_data_repo_push_url": "https://github.com/test/ocp-build-data"},
        }
        kwargs = dict(runtime=runtime, group="logging-6.0", assembly="6.0.15")
        kwargs.update(overrides)
        return PrepareReleaseLPPipeline(**kwargs)

    @patch('pyartcd.pipelines.prepare_release_lp.exectools')
    def test_parses_multi_document_yaml(self, mock_exectools):
        """When elliott snapshot new returns multiple YAML documents, all are parsed."""
        multi_doc_yaml = (
            "apiVersion: appstudio.redhat.com/v1alpha1\n"
            "kind: Snapshot\n"
            "spec:\n"
            "  application: app-one\n"
            "  components:\n"
            "  - name: comp-a\n"
            "    containerImage: quay.io/test/a@sha256:aaa\n"
            "    source:\n"
            "      git:\n"
            "        url: https://github.com/test/a\n"
            "        revision: abc123\n"
            "---\n"
            "apiVersion: appstudio.redhat.com/v1alpha1\n"
            "kind: Snapshot\n"
            "spec:\n"
            "  application: app-two\n"
            "  components:\n"
            "  - name: comp-b\n"
            "    containerImage: quay.io/test/b@sha256:bbb\n"
            "    source:\n"
            "      git:\n"
            "        url: https://github.com/test/b\n"
            "        revision: def456\n"
        )
        mock_exectools.cmd_assert.return_value = (multi_doc_yaml, "")

        pipeline = self._make_pipeline()
        snapshots = asyncio.run(pipeline._create_snapshot(["nvr-a-1.0-1", "nvr-b-1.0-1"]))

        self.assertEqual(len(snapshots), 2)
        self.assertEqual(snapshots[0].spec.application, "app-one")
        self.assertEqual(snapshots[1].spec.application, "app-two")
        self.assertEqual(len(snapshots[0].spec.components), 1)
        self.assertEqual(len(snapshots[1].spec.components), 1)

    @patch('pyartcd.pipelines.prepare_release_lp.exectools')
    def test_parses_single_document_yaml(self, mock_exectools):
        """Single-document output still works."""
        single_doc_yaml = (
            "apiVersion: appstudio.redhat.com/v1alpha1\n"
            "kind: Snapshot\n"
            "spec:\n"
            "  application: my-app\n"
            "  components:\n"
            "  - name: comp-a\n"
            "    containerImage: quay.io/test/a@sha256:aaa\n"
            "    source:\n"
            "      git:\n"
            "        url: https://github.com/test/a\n"
            "        revision: abc123\n"
        )
        mock_exectools.cmd_assert.return_value = (single_doc_yaml, "")

        pipeline = self._make_pipeline()
        snapshots = asyncio.run(pipeline._create_snapshot(["nvr-a-1.0-1"]))

        self.assertEqual(len(snapshots), 1)
        self.assertEqual(snapshots[0].spec.application, "my-app")

    def test_returns_empty_for_no_builds(self):
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._create_snapshot([]))
        self.assertEqual(result, [])


class TestLoadMrApproversFromGroupConfig(unittest.TestCase):
    """Tests for _load_mr_approvers_from_group_config."""

    def _make_pipeline(self):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {
            "build_config": {"ocp_build_data_repo_push_url": "https://github.com/test/ocp-build-data"},
        }
        return PrepareReleaseLPPipeline(runtime=runtime, group="acm-2.17", assembly="2.17.3")

    @patch("pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async")
    def test_valid_dict_returned(self, mock_cmd):
        mock_cmd.return_value = (0, "QE:\n- user1\n- user2\n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {"QE": ["user1", "user2"]})

    @patch("pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async")
    def test_non_dict_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "- user1\n- user2\n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async")
    def test_none_output_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "None", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async")
    def test_null_output_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "null", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async")
    def test_empty_output_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "  \n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async")
    def test_exception_returns_empty(self, mock_cmd):
        mock_cmd.side_effect = RuntimeError("doozer failed")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})


class TestCreateShipmentMrApprovalRules(unittest.TestCase):
    """Tests for approval-rule handling inside _create_shipment_mr."""

    def _make_pipeline(self, dry_run=False):
        runtime = MagicMock()
        runtime.dry_run = dry_run
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {
            "build_config": {"ocp_build_data_repo_push_url": "https://github.com/test/ocp-build-data"},
            "gitlab_url": "https://gitlab.example.com",
        }

        pipeline = PrepareReleaseLPPipeline(
            runtime=runtime,
            group="acm-2.17",
            assembly="2.17.3",
            create_mr=True,
        )
        pipeline.product = "rhacm2"
        pipeline.shipment_data_repo = AsyncMock()
        pipeline.shipment_data_repo_push_url = "https://gitlab.example.com/user/ocp-shipment-data.git"
        pipeline.shipment_data_repo_pull_url = "https://gitlab.example.com/org/ocp-shipment-data.git"
        return pipeline

    @patch("pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async")
    def test_force_starts_replacement_branch_from_main(self, mock_cmd):
        """Discard the inspected old MR checkout before creating its replacement."""
        mock_cmd.return_value = (0, "None", "")
        pipeline = self._make_pipeline()
        pipeline.force = True

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        type(pipeline)._gitlab = PropertyMock(return_value=mock_gitlab)
        mock_mr = MagicMock(web_url="https://gitlab.example.com/org/repo/-/merge_requests/4")
        mock_source_project = MagicMock()
        mock_source_project.mergerequests.create.return_value = mock_mr
        mock_target_project = MagicMock(id=42)

        with (
            patch.object(pipeline, '_get_gitlab_project', side_effect=[mock_source_project, mock_target_project]),
            patch.object(pipeline, '_write_shipment_file', new_callable=AsyncMock),
        ):
            pipeline.shipment_data_repo.commit_push = AsyncMock(return_value=True)
            asyncio.run(pipeline._create_shipment_mr({"image": MagicMock()}))

        pipeline.shipment_data_repo.fetch_switch_branch.assert_awaited_once_with("main")
        pipeline.shipment_data_repo.create_branch.assert_awaited_once()

    @patch("pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async")
    def test_approval_rules_set_after_mr_creation(self, mock_cmd):
        """Approval rules from group config should be applied to the created MR."""
        mock_cmd.return_value = (0, "QE:\n- reviewer1\n", "")
        pipeline = self._make_pipeline()

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        type(pipeline)._gitlab = PropertyMock(return_value=mock_gitlab)

        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/ocp-shipment-data/-/merge_requests/1"
        mock_source_project = MagicMock()
        mock_source_project.mergerequests.create.return_value = mock_mr
        mock_target_project = MagicMock()
        mock_target_project.id = 42

        with (
            patch.object(pipeline, '_get_gitlab_project', side_effect=[mock_source_project, mock_target_project]),
            patch.object(pipeline, '_write_shipment_file', new_callable=AsyncMock),
        ):
            pipeline.shipment_data_repo.commit_push = AsyncMock(return_value=True)
            pipeline.shipment_data_repo.add_all = AsyncMock()
            pipeline.shipment_data_repo.log_diff = AsyncMock()
            pipeline.shipment_data_repo.create_branch = AsyncMock()

            result = asyncio.run(pipeline._create_shipment_mr({"image": MagicMock()}))

            mock_gitlab.set_mr_approval_rules.assert_called_once_with(mock_mr.web_url, {"QE": ["reviewer1"]})
            self.assertEqual(result, mock_mr.web_url)

    @patch("pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async")
    def test_no_approvers_skips_set_rules(self, mock_cmd):
        """When mr_approvers is not configured, set_mr_approval_rules should not be called."""
        mock_cmd.return_value = (0, "None", "")
        pipeline = self._make_pipeline()

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        type(pipeline)._gitlab = PropertyMock(return_value=mock_gitlab)

        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/ocp-shipment-data/-/merge_requests/2"
        mock_source_project = MagicMock()
        mock_source_project.mergerequests.create.return_value = mock_mr
        mock_target_project = MagicMock()
        mock_target_project.id = 42

        with (
            patch.object(pipeline, '_get_gitlab_project', side_effect=[mock_source_project, mock_target_project]),
            patch.object(pipeline, '_write_shipment_file', new_callable=AsyncMock),
        ):
            pipeline.shipment_data_repo.commit_push = AsyncMock(return_value=True)
            pipeline.shipment_data_repo.add_all = AsyncMock()
            pipeline.shipment_data_repo.log_diff = AsyncMock()
            pipeline.shipment_data_repo.create_branch = AsyncMock()

            asyncio.run(pipeline._create_shipment_mr({"image": MagicMock()}))

            mock_gitlab.set_mr_approval_rules.assert_not_called()

    def test_dry_run_skips_mr_creation(self):
        """In dry-run mode, no MR is created and no approval rules are set."""
        pipeline = self._make_pipeline(dry_run=True)

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        type(pipeline)._gitlab = PropertyMock(return_value=mock_gitlab)

        with patch.object(pipeline, '_write_shipment_file', new_callable=AsyncMock):
            pipeline.shipment_data_repo.commit_push = AsyncMock(return_value=True)
            pipeline.shipment_data_repo.add_all = AsyncMock()
            pipeline.shipment_data_repo.log_diff = AsyncMock()
            pipeline.shipment_data_repo.create_branch = AsyncMock()

            result = asyncio.run(pipeline._create_shipment_mr({"image": MagicMock()}))

            self.assertIn("placeholder", result)
            mock_gitlab.set_mr_approval_rules.assert_not_called()

    def test_dry_run_skips_setting_mr_ready(self):
        """Dry runs do not resolve or mutate a shipment MR."""
        pipeline = self._make_pipeline(dry_run=True)
        pipeline.shipment_mr_url = "https://gitlab.example.com/placeholder/-/merge_requests/placeholder"

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_ready = AsyncMock()
        type(pipeline)._gitlab = PropertyMock(return_value=mock_gitlab)

        asyncio.run(pipeline._set_shipment_mr_ready())

        mock_gitlab.set_mr_ready.assert_not_awaited()


class TestPinnedReleasePreparation(unittest.IsolatedAsyncioTestCase):
    pin = 'quay-quay-container-3.18.2-202610201426.p3.g16cba93.assembly.stream.el9'

    def setUp(self):
        from pathlib import Path

        runtime = MagicMock(dry_run=False, config={})
        runtime.working_dir = Path('/tmp/prepare-release-pin-tests')
        self.pipeline = PrepareReleaseLPPipeline(runtime, group='quay-3.18', assembly='3.18.3')

    async def test_unverifiable_bundle_is_forcibly_rebuilt(self):
        pipeline = self.pipeline
        operator = 'quay-operator-container-3.18.2-1.p2'
        pipeline._find_existing_bundles = AsyncMock(
            return_value={
                'metadata': ['old-bundle'],
                'olm_operator_nvrs': [operator],
                'olm_builds_not_found': [],
                'olm_builds_detail': {'old-bundle': {'operator_nvr': operator, 'operand_nvrs': []}},
            }
        )
        with patch('pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async', new_callable=AsyncMock) as cmd:
            cmd.return_value = (0, json.dumps({'nvrs': ['new-bundle'], 'errors': []}), '')
            bundles, operators = await pipeline._trigger_bundle_build([operator, self.pin])
        self.assertEqual(bundles, ['new-bundle'])
        self.assertEqual(operators, [operator])
        self.assertIn('--force', cmd.await_args.args[0])

    async def test_bundle_partial_failure_aborts(self):
        operator = 'quay-operator-container-3.18.2-1.p2'
        self.pipeline._find_existing_bundles = AsyncMock(
            return_value={
                'metadata': [],
                'olm_operator_nvrs': [operator],
                'olm_builds_not_found': [operator],
            }
        )
        for rc, output in (
            (1, {'nvrs': ['bundle']}),
            (0, {'nvrs': []}),
            (0, {'nvrs': ['bundle'], 'errors': ['failed']}),
            (0, {'nvrs': ['bundle'], 'failed_count': 1}),
        ):
            with self.subTest(rc=rc, output=output):
                with patch(
                    'pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async', new_callable=AsyncMock
                ) as cmd:
                    cmd.return_value = (rc, json.dumps(output), '')
                    with self.assertRaisesRegex(RuntimeError, 'Bundle build incomplete'):
                        await self.pipeline._trigger_bundle_build([operator])

    async def test_failed_discovery_aborts_instead_of_building_whole_group(self):
        with patch(
            'pyartcd.pipelines.prepare_release_lp.exectools.cmd_assert', side_effect=RuntimeError('lookup failed')
        ) as cmd:
            with self.assertRaisesRegex(RuntimeError, 'Cannot discover'):
                await self.pipeline._find_existing_bundles()
            self.assertIn('--include-shipped', cmd.call_args.args[0])

    async def test_single_fbc_is_validated_before_any_snapshot_or_shipment(self):
        pipeline = self.pipeline
        pipeline._setup_working_dir = MagicMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value='quay')
        pipeline._load_assembly = AsyncMock(
            return_value={
                'assembly': {
                    'type': 'standard',
                    'members': {
                        'images': [
                            {'distgit_key': 'quay-quay', 'metadata': {'is': {'nvr': self.pin}}},
                        ]
                    },
                }
            }
        )
        pipeline._trigger_bundle_build = AsyncMock(return_value=(['bundle'], ['operator']))
        fbc = 'quay-operator-fbc-3.18.3-1.ocp4.18'
        pipeline._trigger_fbc_build = AsyncMock(return_value=([fbc], ['quay.io/fbc@sha256:abc']))
        pipeline._create_snapshot = AsyncMock(return_value=[])
        pipeline._load_release_notes_template = MagicMock(return_value=None)
        pipeline._write_shipment_file = AsyncMock()
        catalog = MagicMock(nvr=fbc, bundle_nvrs=['bundle'])
        bundle = MagicMock(
            nvr='bundle',
            operator_nvr='quay-operator-container-3.18.2-1.p2',
            operand_nvrs=[self.pin.replace('.p3.', '.p2.')],
        )
        db = MagicMock()
        db.get_build_records_by_nvrs = AsyncMock(side_effect=[[catalog], [bundle], [catalog], [bundle]])
        with (
            patch('pyartcd.pipelines.prepare_release_lp.KonfluxDb', return_value=db),
            patch(
                'pyartcd.pipelines.prepare_release_lp.validate_fbc_related_images', new_callable=AsyncMock
            ) as validate,
        ):
            # Historical public entries in the catalog must not invalidate the selected private pin.
            validate.return_value = [self.pin, self.pin.replace('.p3.', '.p2.')]
            with self.assertRaisesRegex(ValueError, 'expected assembly pin'):
                await pipeline.run()
            pipeline._create_snapshot.assert_not_awaited()
            pipeline._write_shipment_file.assert_not_awaited()
            bundle.operand_nvrs = [self.pin]
            await pipeline.run()
            self.assertEqual(pipeline._create_snapshot.await_args_list[0].args[0], [self.pin, 'bundle'])
            self.assertEqual(pipeline._create_snapshot.await_args_list[1].args[0], [fbc])
            self.assertEqual(validate.await_count, 1)

    async def test_fbc_with_unapproved_bundle_is_rejected(self):
        db = MagicMock()
        db.get_build_records_by_nvrs = AsyncMock(return_value=[MagicMock(nvr='fbc', bundle_nvrs=['unapproved'])])
        with patch('pyartcd.pipelines.prepare_release_lp.KonfluxDb', return_value=db):
            with self.assertRaisesRegex(ValueError, 'differ from prepared bundles'):
                await self.pipeline._validate_fbc_pins(['fbc'], ['approved'], [self.pin])

    async def test_standalone_images_do_not_trigger_fbc_builds(self):
        with patch('pyartcd.pipelines.prepare_release_lp.build_fbc_catalogs', new_callable=AsyncMock) as build:
            self.assertEqual(await self.pipeline._trigger_fbc_build([]), ([], []))
            build.assert_not_awaited()

    async def test_missing_fbc_or_bundle_provenance_aborts(self):
        for selected, operands in (([], [self.pin]), (['bundle'], [])):
            db = MagicMock()
            db.get_build_records_by_nvrs = AsyncMock(
                side_effect=[
                    [MagicMock(nvr='fbc', bundle_nvrs=selected)],
                    [MagicMock(nvr='bundle', operator_nvr='operator-container-1-1.p2', operand_nvrs=operands)],
                ]
            )
            with self.subTest(selected=selected, operands=operands):
                with patch('pyartcd.pipelines.prepare_release_lp.KonfluxDb', return_value=db):
                    with self.assertRaisesRegex(ValueError, 'provenance'):
                        await self.pipeline._validate_fbc_pins(['fbc'], ['bundle'], [self.pin])

    async def test_fbc_pin_validation_with_external_images(self):
        operator = 'quay-operator-container-3.18.2-1.p2'
        for operand, error in (
            (self.pin, None),
            (self.pin.replace('.p3.', '.p2.'), 'expected assembly pin'),
            ('invalid', 'Invalid NVR'),
        ):
            db = MagicMock()
            db.get_build_records_by_nvrs = AsyncMock(
                side_effect=[
                    [MagicMock(nvr='fbc', bundle_nvrs=['bundle'])],
                    [MagicMock(nvr='bundle', operator_nvr=operator, operand_nvrs=['external', operand])],
                ]
            )
            with self.subTest(operand=operand):
                with patch('pyartcd.pipelines.prepare_release_lp.KonfluxDb', return_value=db):
                    if error:
                        with self.assertRaisesRegex(ValueError, error):
                            await self.pipeline._validate_fbc_pins(['fbc'], ['bundle'], [operator, self.pin])
                    else:
                        await self.pipeline._validate_fbc_pins(['fbc'], ['bundle'], [operator, self.pin])


class TestNonReleaseShipmentImages(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        import tempfile
        from pathlib import Path

        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        runtime = MagicMock(dry_run=True, config={})
        runtime.working_dir = self.root
        self.pipeline = PrepareReleaseLPPipeline(runtime, 'quay-3.18', '3.18.5')
        self.base = 'base-rhel9-container-3.18.0-1'
        self.helper = 'custom-helper-component-3.18.0-1'
        self.quay = 'quay-quay-container-3.18.0-1'
        self.default_image = 'default-name-container-3.18.0-1'
        self.configs = {
            'images': {
                'base-rhel9': {'base_only': True, 'for_release': False},
                'helper': {'for_release': False, 'distgit': {'component': 'custom-helper-component'}},
                'quay-quay': {'for_release': True},
                'default-name': {},
            }
        }

    async def test_metadata_filter_respects_flags_and_component_overrides(self):
        for base_config in ({'base_only': True}, {'for_release': False}):
            with self.subTest(base_config=base_config):
                self.configs['images']['base-rhel9'] = base_config
                with patch(
                    'pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async', new_callable=AsyncMock
                ) as cmd:
                    cmd.return_value = (0, json.dumps(self.configs), '')
                    excluded = await self.pipeline._load_non_release_image_components()
                self.assertEqual(excluded, {'base-rhel9-container', 'custom-helper-component'})
                self.assertIn('--group=quay-3.18', cmd.await_args.args[0])
                self.assertIn('--assembly=3.18.5', cmd.await_args.args[0])
                self.assertIn('--load-disabled', cmd.await_args.args[0])
                self.assertIn(f'--data-path={self.pipeline.build_data_repo_url}', cmd.await_args.args[0])

    async def test_missing_metadata_aborts_instead_of_disabling_filter(self):
        import click

        for output in ('', '{}', 'images: {}'):
            with self.subTest(output=output):
                with patch(
                    'pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async', new_callable=AsyncMock
                ) as cmd:
                    cmd.return_value = (0, output, '')
                    with self.assertRaisesRegex(click.ClickException, 'no image configurations'):
                        await self.pipeline._load_non_release_image_components()

    async def test_non_release_inherited_pins_are_preserved_for_builds_but_omitted_from_shipment(self):
        from yaml import safe_dump

        pipeline = self.pipeline
        data_path = self.root / 'ocp-build-data-read'
        data_path.mkdir()
        members = [
            {'distgit_key': key, 'metadata': {'is': {'nvr': nvr}}}
            for key, nvr in (
                ('base-rhel9', self.base),
                ('helper', self.helper),
                ('quay-quay', self.quay),
                ('default-name', self.default_image),
            )
        ]
        (data_path / 'releases.yml').write_text(
            safe_dump(
                {
                    'releases': {
                        '3.18.4': {'assembly': {'members': {'images': members}}},
                        '3.18.5': {'assembly': {'basis': {'assembly': '3.18.4'}}},
                    }
                }
            )
        )
        bundle = 'quay-operator-metadata-container-3.18.0-1'
        pipeline._load_product_from_group_config = AsyncMock(return_value='quay')
        pipeline._trigger_bundle_build = AsyncMock(return_value=([bundle], []))
        pipeline._trigger_fbc_build = AsyncMock(return_value=([], []))
        pipeline._validate_fbc_pins = AsyncMock()
        pipeline._load_release_notes_template = MagicMock(return_value=None)
        pipeline._create_snapshot = AsyncMock(return_value=[])
        with (
            patch('pyartcd.pipelines.prepare_release_lp.GitRepository') as repo,
            patch('pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async', new_callable=AsyncMock) as cmd,
        ):
            repo.return_value.setup = AsyncMock()
            repo.return_value.fetch_switch_branch = AsyncMock()
            cmd.return_value = (0, json.dumps(self.configs), '')
            await pipeline.run()
        all_pins = [self.base, self.helper, self.quay, self.default_image]
        pipeline._trigger_bundle_build.assert_awaited_once_with(all_pins)
        pipeline._validate_fbc_pins.assert_awaited_once_with([], [bundle], all_pins)
        pipeline._create_snapshot.assert_awaited_once_with([self.quay, self.default_image, bundle])


if __name__ == '__main__':
    unittest.main()
