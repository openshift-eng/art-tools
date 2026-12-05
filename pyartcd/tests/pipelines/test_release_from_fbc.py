import asyncio
import os
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import click
import pytest
from elliottlib.cli.konflux_release_cli import CreateReleaseCli
from elliottlib.shipment_model import (
    ComponentSource,
    GitSource,
    Issue,
    Issues,
    ReleaseNotes,
    ShipmentConfig,
    Snapshot,
    SnapshotComponent,
    SnapshotSpec,
)
from parameterized import parameterized
from pyartcd.fbc_build import FbcBuildResult
from pyartcd.lp_shipment import FbcRefreshRecord, ShipmentMRActiveStageError, ShipmentMRValidationError
from pyartcd.pipelines.release_from_fbc import (
    _TEST_MR_DESCRIPTION_MARKER,
    ReleaseFromFbcPipeline,
    _is_test_shipment_mr,
    _normalize_release_date,
)
from pyartcd.release_fbc import FbcMergeContext

from pyartcd import constants


@pytest.fixture(autouse=True)
def configuration_revision_service(monkeypatch):
    """Keep these product-policy unit tests independent of remote Git resolution."""
    from pyartcd.pipelines import release_from_fbc as module

    async def resolve(runtime, group, assembly, data_path, data_gitref=None):
        config = await module.load_group_config(
            group=group, assembly=assembly, doozer_data_path=data_path, doozer_data_gitref=data_gitref or ''
        )
        return FbcMergeContext(data_gitref, config)

    monkeypatch.setattr(module, 'resolve_fbc_merge_context', resolve)


_SHIPMENT_TAGS_BY_KIND = {
    'image': [
        'v{{ assembly }}',
        'v{{ assembly }}-{{ incrementer }}',
        '{{ assembly }}',
        '{{ assembly }}-{{ incrementer }}',
    ],
    'extras': ['v{{ assembly }}', 'v{{ assembly }}-{{ incrementer }}'],
}


def _make_snapshot(app="oadp-1-4"):
    return Snapshot(
        spec=SnapshotSpec(
            application=app,
            components=[
                SnapshotComponent(
                    name="oadp-1-4-oadp-velero",
                    containerImage="quay.io/test/image@sha256:abc",
                    source=ComponentSource(git=GitSource(url="https://github.com/test/repo", revision="abc123")),
                )
            ],
        ),
        nvrs=["oadp-velero-container-1.4.5-1"],
    )


class TestReleaseFromFbcPipeline(unittest.TestCase):
    def setUp(self):
        self.enterContext(
            patch.object(
                ReleaseFromFbcPipeline,
                '_prepare_assembly',
                new_callable=AsyncMock,
                side_effect=lambda images, fbcs: images,
            )
        )

    def _make_pipeline(self, jira_bugs=None, **overrides):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}

        kwargs = dict(
            runtime=runtime,
            group="oadp-1.4",
            assembly="1.4.5",
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            create_mr=False,
            jira_bugs=jira_bugs,
        )
        kwargs.update(overrides)
        pipeline = ReleaseFromFbcPipeline(**kwargs)
        pipeline.product = "oadp"
        return pipeline

    @patch('pyartcd.pipelines.release_from_fbc.is_nvr_embargoed', return_value=False)
    def test_run_selects_advisory_type_before_loading_template(self, _mock_embargoed):
        """Apply the LP GA policy without changing OCP optional advisories."""
        cases = [
            ('oadp-1.4', '1.4.0', False, None, 'RHEA'),
            ('oadp-1.4', 'v1.4.0', False, 'RHBA', 'RHEA'),
            ('oadp-1.4', '1.4.0', False, 'RHSA', 'RHSA'),
            ('oadp-1.4', '1.4.5', False, 'RHBA', 'RHBA'),
            ('oadp-1.4', '1.4.5', False, None, None),
            ('oadp-1.4', '1.4', False, 'RHBA', 'RHBA'),
            ('oadp-1.4', '1.4', False, None, None),
            ('openshift-4.22', '4.22.0', True, None, 'RHBA'),
            ('openshift-4.22', '4.22.0', True, 'RHSA', 'RHSA'),
        ]
        template = {field: f'Release {field}' for field in ('synopsis', 'topic', 'description', 'solution')}
        for group, assembly, ocp_optional, generated_type, expected_type in cases:
            for release_template in (None, template):
                with self.subTest(assembly=assembly, generated_type=generated_type, template=release_template):
                    pipeline = self._make_pipeline(
                        group=group,
                        assembly=assembly,
                        ocp_optional=ocp_optional,
                        fbc_pullspecs=[],
                        extra_image_nvrs=['oadp-container-1.4.0-1'],
                        jira_bugs=['OADP-1234'] if generated_type else None,
                    )
                    pipeline.check_env_vars = MagicMock()
                    pipeline.setup_working_dir = MagicMock()
                    pipeline._load_product_from_group_config = AsyncMock(return_value='oadp')
                    pipeline.create_snapshot = AsyncMock(return_value=_make_snapshot())
                    pipeline.generate_release_notes = MagicMock(
                        return_value=ReleaseNotes(type=generated_type) if generated_type else None
                    )
                    pipeline._load_release_notes_template = MagicMock(return_value=release_template)
                    pipeline.write_shipment_files_locally = AsyncMock()

                    asyncio.run(pipeline.run())

                    pipeline._load_release_notes_template.assert_called_once_with(
                        kind='extras' if ocp_optional else None, errata_type=expected_type or 'RHBA'
                    )
                    shipments = pipeline.write_shipment_files_locally.await_args.args[0]
                    shipment = shipments['extras' if ocp_optional else 'image'].shipment
                    notes = shipment.data.releaseNotes if shipment.data else None
                    if expected_type or release_template:
                        self.assertEqual(notes.type, expected_type or 'RHBA')
                        if release_template:
                            for field, value in release_template.items():
                                self.assertEqual(getattr(notes, field), value)
                    else:
                        self.assertIsNone(notes)

    def test_jira_bugs_stored(self):
        """jira_bugs parameter is stored on the pipeline."""
        pipeline = self._make_pipeline(jira_bugs=["OADP-1111", "OADP-2222"])
        self.assertEqual(pipeline.jira_bugs, ["OADP-1111", "OADP-2222"])

    def test_jira_bugs_default_none(self):
        """jira_bugs defaults to None when not provided."""
        pipeline = self._make_pipeline()
        self.assertIsNone(pipeline.jira_bugs)

    @patch("pyartcd.pipelines.release_from_fbc.resolve_shipment_release_plans")
    def test_layered_product_shipment_resolves_registered_release_plans(self, mock_resolve):
        """Resolve LP shipment plans strictly from the canonical configuration."""
        mock_resolve.return_value = ("oadp-stage", "oadp-prod")
        pipeline = self._make_pipeline(create_mr=True, ocp_optional=False)

        config = pipeline.create_shipment_config("image", _make_snapshot())

        mock_resolve.assert_called_once_with(pipeline.shipment_data_repo, "oadp-1-4")
        self.assertEqual(config.shipment.environments.stage.releasePlan, "oadp-stage")
        self.assertEqual(config.shipment.environments.prod.releasePlan, "oadp-prod")

    @patch("pyartcd.pipelines.release_from_fbc.resolve_shipment_release_plans")
    def test_ocp_optional_shipment_keeps_existing_release_plan_behavior(self, mock_resolve):
        """Leave the independent OCP optional shipment path unchanged."""
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as directory:
            pipeline = self._make_pipeline(create_mr=True, ocp_optional=True)
            pipeline.shipment_data_repo._directory = Path(directory)

            config = pipeline.create_shipment_config("extras", _make_snapshot())

        mock_resolve.assert_not_called()
        self.assertEqual(config.shipment.environments.stage.releasePlan, "n/a")
        self.assertEqual(config.shipment.environments.prod.releasePlan, "n/a")

    @patch('pyartcd.pipelines.release_from_fbc._validate_fbc_related_images', new_callable=AsyncMock)
    @patch.object(ReleaseFromFbcPipeline, '_load_component_doozer_keys', new_callable=AsyncMock)
    def test_related_image_validation_passes_assembly_only_for_layered_products(self, mock_load, mock_validate):
        for ocp_optional in [False, True]:
            with self.subTest(ocp_optional=ocp_optional):
                pipeline = self._make_pipeline(ocp_optional=ocp_optional)
                pipeline._group_components = {'image'}
                pipeline._ignore_patch_version = True

                def validate(fbcs, product, **kwargs):
                    kwargs['operator_groups_out'].update({'operator': fbcs})
                    kwargs['operator_by_fbc_out'].update({fbcs[0]: 'operator'})
                    kwargs['related_nvrs_by_fbc_out'].update({fbcs[0]: ['image-1.4.5-1']})
                    return ['image-1.4.5-1']

                mock_validate.side_effect = validate
                result = asyncio.run(pipeline.validate_fbc_related_images(pipeline.fbc_pullspecs))

                self.assertEqual(mock_validate.call_args.kwargs['assembly'], None if ocp_optional else '1.4.5')
                self.assertEqual(mock_validate.call_args.kwargs['ignore_patch_version'], not ocp_optional)
                self.assertEqual(
                    mock_validate.call_args.kwargs['image_components'], None if ocp_optional else {'image'}
                )
                self.assertEqual(result, ['image-1.4.5-1'])
                self.assertEqual(pipeline._fbc_operator_keys, ['operator'])
                self.assertEqual(pipeline._fbc_operator_by_pullspec, {pipeline.fbc_pullspecs[0]: 'operator'})
                self.assertEqual(pipeline._fbc_related_nvrs_by_pullspec, {pipeline.fbc_pullspecs[0]: result})
        mock_load.assert_awaited_once()

    @patch.dict(
        os.environ,
        {'DOOZER_DATA_PATH': 'https://github.com/test/custom-build-data', 'DOOZER_DATA_GITREF': 'custom-policy'},
        clear=True,
    )
    @patch("pyartcd.pipelines.release_from_fbc.build_fbc_catalogs", new_callable=AsyncMock)
    @patch.object(ReleaseFromFbcPipeline, "_load_component_doozer_keys", new_callable=AsyncMock)
    def test_refresh_fbc_pullspecs_uses_exact_operator_nvrs(self, mock_component_keys, mock_build_fbc_catalogs):
        """Refresh should rebuild each target from the operator NVR embedded in its source FBC."""
        source_pullspecs = ["quay.io/test/fbc:4.19", "quay.io/test/fbc:4.20"]
        source_nvrs = [
            "oadp-operator-fbc-1.4.5-202610110001.ocp4.19",
            "oadp-operator-fbc-1.4.5-202610110002.ocp4.20",
        ]
        operator_nvr = "oadp-operator-container-1.4.5-1"
        pipeline = self._make_pipeline(fbc_pullspecs=source_pullspecs, refresh_fbcs=True)
        pipeline._fbc_operator_by_pullspec = {pullspec: "oadp-operator" for pullspec in source_pullspecs}
        pipeline._fbc_related_nvrs_by_pullspec = {
            pullspec: [operator_nvr, "velero-container-1.14.0-1"] for pullspec in source_pullspecs
        }
        mock_component_keys.return_value = {
            "oadp-operator-container": "oadp-operator",
            "velero-container": "velero",
        }
        mock_build_fbc_catalogs.return_value = [
            FbcBuildResult("4.19", (operator_nvr,), ("oadp-operator-fbc-1.4.5-2.ocp4.19",), ("quay.io/new:419",)),
            FbcBuildResult("4.20", (operator_nvr,), ("oadp-operator-fbc-1.4.5-2.ocp4.20",), ("quay.io/new:420",)),
        ]

        result = asyncio.run(pipeline._refresh_fbc_pullspecs(source_nvrs))

        self.assertEqual(result, ["quay.io/new:419", "quay.io/new:420"])
        self.assertEqual(
            pipeline._fbc_refresh_records,
            [
                FbcRefreshRecord("4.19", ("quay.io/test/fbc:4.19",), ("quay.io/new:419",)),
                FbcRefreshRecord("4.20", ("quay.io/test/fbc:4.20",), ("quay.io/new:420",)),
            ],
        )
        kwargs = mock_build_fbc_catalogs.await_args.kwargs
        self.assertEqual(kwargs['data_path'], 'https://github.com/test/custom-build-data')
        self.assertEqual(kwargs['data_gitref'], 'custom-policy')
        self.assertEqual(kwargs["assembly"], "1.4.5")
        self.assertEqual(kwargs["operator_nvrs_by_target"], {"4.19": [operator_nvr], "4.20": [operator_nvr]})
        self.assertTrue(kwargs["force"])
        self.assertTrue(kwargs["reset_to_prod"])

    @parameterized.expand([('nvr',), ('timestamp',)])
    @patch("pyartcd.pipelines.release_from_fbc.validate_fbc_refresh_provenance", new_callable=AsyncMock)
    @patch("pyartcd.pipelines.release_from_fbc.build_fbc_catalogs", new_callable=AsyncMock)
    @patch.object(ReleaseFromFbcPipeline, "_load_component_doozer_keys", new_callable=AsyncMock)
    def test_refresh_reused_mr_checks_operator_before_build(self, policy, mock_keys, mock_build, mock_guard):
        """Reject a stale supplied catalog before starting any replacement FBC build."""
        operator_nvr = "oadp-operator-container-1.4.5-202610110001.p2.el9"
        pipeline = self._make_pipeline(fbc_pullspecs=["quay.io/test/fbc:old"], refresh_fbcs=True)
        pipeline._image_build_ordering = policy
        pipeline.product = "oadp"
        pipeline._fbc_operator_by_pullspec = {"quay.io/test/fbc:old": "oadp-operator"}
        pipeline._fbc_related_nvrs_by_pullspec = {"quay.io/test/fbc:old": [operator_nvr]}
        mock_keys.return_value = {"oadp-operator-container": "oadp-operator"}
        mock_guard.side_effect = ValueError("older operator build")
        mr = MagicMock()

        with self.assertRaisesRegex(ValueError, "older operator build"):
            asyncio.run(pipeline._refresh_fbc_pullspecs(["oadp-operator-fbc-1.4.5-1.ocp4.20"], mr))

        mock_guard.assert_awaited_once_with(
            pipeline.shipment_data_repo, mr, "oadp", "oadp-1.4", "1.4.5", [operator_nvr], image_build_ordering=policy
        )
        mock_build.assert_not_awaited()

    @patch("pyartcd.pipelines.release_from_fbc.build_fbc_catalogs", new_callable=AsyncMock)
    @patch.object(ReleaseFromFbcPipeline, "_load_component_doozer_keys", new_callable=AsyncMock)
    def test_refresh_fbc_pullspecs_maps_multiple_operators_by_identity(
        self, mock_component_keys, mock_build_fbc_catalogs
    ):
        """Multiple operators should retain correct source mappings when Doozer returns them out of order."""
        source_pullspecs = [
            "quay.io/test/quay-operator:old",
            "quay.io/test/container-security-operator:old",
            "quay.io/test/quay-bridge-operator:old",
        ]
        source_nvrs = [
            "quay-operator-fbc-3.18.1-1.ocp4.20",
            "container-security-operator-fbc-3.18.1-1.ocp4.20",
            "quay-bridge-operator-fbc-3.18.1-1.ocp4.20",
        ]
        operator_nvrs = [
            "quay-operator-container-3.18.1-1",
            "container-security-operator-container-3.18.1-1",
            "quay-bridge-operator-container-3.18.1-1",
        ]
        operator_keys = ["quay-operator", "container-security-operator", "quay-bridge-operator"]
        pipeline = self._make_pipeline(fbc_pullspecs=source_pullspecs, refresh_fbcs=True)
        pipeline._fbc_operator_by_pullspec = dict(zip(source_pullspecs, operator_keys))
        pipeline._fbc_related_nvrs_by_pullspec = {
            pullspec: [operator_nvr] for pullspec, operator_nvr in zip(source_pullspecs, operator_nvrs)
        }
        mock_component_keys.return_value = {
            "quay-operator-container": "quay-operator",
            "container-security-operator-container": "container-security-operator",
            "quay-bridge-operator-container": "quay-bridge-operator",
        }
        mock_build_fbc_catalogs.return_value = [
            FbcBuildResult(
                "4.20",
                tuple(operator_nvrs),
                (
                    "quay-bridge-operator-fbc-3.18.1-2.ocp4.20",
                    "quay-operator-fbc-3.18.1-2.ocp4.20",
                    "container-security-operator-fbc-3.18.1-2.ocp4.20",
                ),
                (
                    "quay.io/new/quay-bridge-operator:420",
                    "quay.io/new/quay-operator:420",
                    "quay.io/new/container-security-operator:420",
                ),
            )
        ]

        result = asyncio.run(pipeline._refresh_fbc_pullspecs(source_nvrs))

        expected_pullspecs = [
            "quay.io/new/quay-operator:420",
            "quay.io/new/container-security-operator:420",
            "quay.io/new/quay-bridge-operator:420",
        ]
        self.assertEqual(result, expected_pullspecs)
        self.assertEqual(
            pipeline._fbc_refresh_records,
            [FbcRefreshRecord("4.20", tuple(source_pullspecs), tuple(expected_pullspecs))],
        )
        self.assertEqual(
            mock_build_fbc_catalogs.await_args.kwargs["operator_nvrs_by_target"],
            {"4.20": operator_nvrs},
        )

    @patch("pyartcd.pipelines.release_from_fbc.build_fbc_catalogs", new_callable=AsyncMock)
    @patch.object(ReleaseFromFbcPipeline, "_load_component_doozer_keys", new_callable=AsyncMock)
    def test_refresh_fbc_pullspecs_rejects_ambiguous_operator(self, mock_component_keys, mock_build_fbc_catalogs):
        """Refresh should fail before building if provenance does not identify one exact operator NVR."""
        pipeline = self._make_pipeline(refresh_fbcs=True)
        pipeline._fbc_operator_by_pullspec = {"quay.io/test/fbc:latest": "oadp-operator"}
        pipeline._fbc_related_nvrs_by_pullspec = {
            "quay.io/test/fbc:latest": ["oadp-operator-container-1.4.5-1", "oadp-operator-container-1.4.5-2"]
        }
        mock_component_keys.return_value = {"oadp-operator-container": "oadp-operator"}

        with self.assertRaisesRegex(RuntimeError, "expected exactly one operator NVR"):
            asyncio.run(pipeline._refresh_fbc_pullspecs(["oadp-operator-fbc-1.4.5-1.ocp4.20"]))

        mock_build_fbc_catalogs.assert_not_awaited()

    @patch("pyartcd.pipelines.release_from_fbc.build_fbc_catalogs", new_callable=AsyncMock)
    @patch.object(ReleaseFromFbcPipeline, "_load_component_doozer_keys", new_callable=AsyncMock)
    def test_refresh_fbc_pullspecs_rejects_duplicate_source_identity(
        self, mock_component_keys, mock_build_fbc_catalogs
    ):
        """Two source FBCs for one operator and target should be rejected instead of collapsed."""
        source_pullspecs = ["quay.io/test/fbc:first", "quay.io/test/fbc:second"]
        source_nvrs = [
            "oadp-operator-fbc-1.4.5-1.ocp4.20",
            "oadp-operator-fbc-1.4.5-2.ocp4.20",
        ]
        operator_nvr = "oadp-operator-container-1.4.5-1"
        pipeline = self._make_pipeline(fbc_pullspecs=source_pullspecs, refresh_fbcs=True)
        pipeline._fbc_operator_by_pullspec = {pullspec: "oadp-operator" for pullspec in source_pullspecs}
        pipeline._fbc_related_nvrs_by_pullspec = {pullspec: [operator_nvr] for pullspec in source_pullspecs}
        mock_component_keys.return_value = {"oadp-operator-container": "oadp-operator"}

        with self.assertRaisesRegex(RuntimeError, "duplicates source FBC.*operator NVR.*OCP 4.20"):
            asyncio.run(pipeline._refresh_fbc_pullspecs(source_nvrs))

        mock_build_fbc_catalogs.assert_not_awaited()

    def test_create_shipment_config_image_with_release_notes(self):
        """create_shipment_config should include release_notes in data for image kind."""
        pipeline = self._make_pipeline()
        snapshot = _make_snapshot()

        release_notes = ReleaseNotes(type="RHBA")
        config = pipeline.create_shipment_config("image", snapshot, release_notes=release_notes)

        self.assertIsNotNone(config.shipment.data)
        self.assertEqual(config.shipment.data.releaseNotes.type, "RHBA")

    def test_create_shipment_config_image_without_release_notes(self):
        """LP image shipments include assembly tags without release notes."""
        pipeline = self._make_pipeline()
        snapshot = _make_snapshot()

        config = pipeline.create_shipment_config("image", snapshot)

        self.assertIsNone(config.shipment.data.releaseNotes)
        self.assertEqual(
            config.shipment.data.mapping.defaults.tags,
            _SHIPMENT_TAGS_BY_KIND['image'],
        )

    @patch('pyartcd.pipelines.release_from_fbc.load_group_config', new_callable=AsyncMock)
    def test_generated_image_and_extras_tags_reach_stage_and_prod_release_data(self, load_config):
        load_config.return_value = {'product': 'quay', 'version': 'auto'}
        pipeline = self._make_pipeline(group='quay-3.18', assembly='3.18.3')
        pipeline.product = asyncio.run(pipeline._load_product_from_group_config())
        load_config.assert_awaited_once_with(
            group='quay-3.18',
            assembly='3.18.3',
            doozer_data_path=os.getenv('DOOZER_DATA_PATH', constants.OCP_BUILD_DATA_URL),
            doozer_data_gitref=os.getenv('DOOZER_DATA_GITREF') or '',
        )
        snapshot = _make_snapshot(app='quay-3-18')
        release_tags_by_kind = {
            'image': ['v3.18.3', 'v3.18.3-{{ incrementer }}', '3.18.3', '3.18.3-{{ incrementer }}'],
            'extras': ['v3.18.3', 'v3.18.3-{{ incrementer }}'],
        }
        for kind, expected_tags in _SHIPMENT_TAGS_BY_KIND.items():
            for release_notes in (None, ReleaseNotes(type='RHSA')):
                with self.subTest(kind=kind, release_notes=release_notes):
                    config = pipeline.create_shipment_config(kind, snapshot, release_notes)
                    dumped = config.model_dump(exclude_unset=True, exclude_none=True)
                    self.assertEqual(
                        dumped['shipment']['data']['mapping']['defaults']['tags'],
                        expected_tags,
                    )
                    shipment = ShipmentConfig.model_validate(dumped).shipment
                    self.assertEqual(shipment.data.releaseNotes, release_notes)
                    for env in ('stage', 'prod'):
                        release = CreateReleaseCli.get_release_config(shipment, env, 'release', 'snapshot')
                        self.assertEqual(
                            release.data['mapping']['defaults']['tags'],
                            release_tags_by_kind[kind],
                        )
                        if release_notes is None:
                            self.assertNotIn('releaseNotes', release.data)

    @patch('pyartcd.pipelines.release_from_fbc.load_group_config', new_callable=AsyncMock)
    def test_product_resolution_uses_selected_build_data_source(self, load_config):
        """Product resolution reads the same build-data overrides as FBC refresh."""
        for overrides, expected_path, expected_ref in (
            ({}, constants.OCP_BUILD_DATA_URL, ''),
            (
                {
                    'DOOZER_DATA_PATH': 'https://github.com/test/custom-build-data',
                    'DOOZER_DATA_GITREF': 'custom-policy',
                },
                'https://github.com/test/custom-build-data',
                'custom-policy',
            ),
            ({'DOOZER_DATA_GITREF': 'custom-policy'}, constants.OCP_BUILD_DATA_URL, 'custom-policy'),
            ({'DOOZER_DATA_PATH': '/tmp/custom-build-data'}, '/tmp/custom-build-data', ''),
            (
                {
                    'DOOZER_DATA_PATH': 'git@github.com:test/custom-build-data.git',
                    'DOOZER_DATA_GITREF': 'custom-policy',
                },
                'git@github.com:test/custom-build-data.git',
                'custom-policy',
            ),
        ):
            with self.subTest(overrides=overrides), patch.dict(os.environ, overrides, clear=True):
                load_config.reset_mock()
                load_config.return_value = {'product': 'quay', 'version': 'auto'}
                pipeline = self._make_pipeline(group='quay-3.18', assembly='3.18.3')
                pipeline.product = asyncio.run(pipeline._load_product_from_group_config())
                load_config.assert_awaited_once_with(
                    group='quay-3.18',
                    assembly='3.18.3',
                    doozer_data_path=expected_path,
                    doozer_data_gitref=expected_ref,
                )
                self.assertEqual(pipeline.product, 'quay')

    @patch('pyartcd.pipelines.release_from_fbc.load_group_config', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.release_from_fbc.build_fbc_catalogs', new_callable=AsyncMock)
    @patch.object(ReleaseFromFbcPipeline, '_load_component_doozer_keys', new_callable=AsyncMock)
    def test_local_build_data_with_ref_rejected_before_loading_or_refreshing(self, component_keys, build, load_config):
        """Do not silently read a different local revision or change the user's checkout."""
        for data_path in ('/tmp/custom-build-data', '../ocp-build-data', 'file:///tmp/custom-build-data'):
            with (
                self.subTest(data_path=data_path),
                patch.dict(
                    os.environ, {'DOOZER_DATA_PATH': data_path, 'DOOZER_DATA_GITREF': 'custom-policy'}, clear=True
                ),
            ):
                pipeline = self._make_pipeline()
                with self.assertRaisesRegex(
                    ValueError, 'DOOZER_DATA_GITREF cannot be used with a local DOOZER_DATA_PATH'
                ):
                    asyncio.run(pipeline._load_product_from_group_config())
                with self.assertRaisesRegex(
                    ValueError, 'DOOZER_DATA_GITREF cannot be used with a local DOOZER_DATA_PATH'
                ):
                    asyncio.run(pipeline._refresh_fbc_pullspecs([]))
        load_config.assert_not_awaited()
        component_keys.assert_not_awaited()
        build.assert_not_awaited()

    @patch('pyartcd.pipelines.release_from_fbc.load_group_config', new_callable=AsyncMock)
    def test_explicit_or_missing_build_version_generates_assembly_tags(self, load_config):
        pipeline = self._make_pipeline(group='quay-3.18', assembly='3.18.3')
        snapshot = _make_snapshot(app='quay-3-18')
        for version in ('3.18.3', None):
            for kind, expected_tags in _SHIPMENT_TAGS_BY_KIND.items():
                with self.subTest(version=version, kind=kind):
                    load_config.return_value = {'product': 'quay', 'version': version}
                    pipeline.product = asyncio.run(pipeline._load_product_from_group_config())
                    for release_notes in (None, ReleaseNotes(type='RHBA')):
                        config = pipeline.create_shipment_config(kind, snapshot, release_notes)
                        self.assertEqual(
                            config.shipment.data.mapping.defaults.tags,
                            expected_tags,
                        )
                        self.assertEqual(config.shipment.data.releaseNotes, release_notes)

    @patch('pyartcd.pipelines.release_from_fbc.load_group_config', new_callable=AsyncMock)
    def test_group_config_read_failure_stops_product_resolution(self, load_config):
        pipeline = self._make_pipeline()
        load_config.side_effect = RuntimeError('Cannot read group config')
        with self.assertRaisesRegex(RuntimeError, 'Cannot read group config'):
            asyncio.run(pipeline._load_product_from_group_config())

    def test_create_shipment_config_fbc_ignores_release_notes(self):
        """FBC shipments should never have data.releaseNotes, even if release_notes is provided."""
        pipeline = self._make_pipeline()
        snapshot = _make_snapshot()

        release_notes = ReleaseNotes(type="RHSA")
        config = pipeline.create_shipment_config("fbc", snapshot, release_notes=release_notes)

        self.assertIsNone(config.shipment.data)

    def test_create_shipment_config_rhsa_release_notes(self):
        """RHSA release notes with CVE associations should be preserved."""
        from elliottlib.shipment_model import CveAssociation, Issue, Issues

        pipeline = self._make_pipeline()
        snapshot = _make_snapshot()

        release_notes = ReleaseNotes(
            type="RHSA",
            cves=[CveAssociation(key="CVE-2025-12345", component="oadp-1-4-oadp-velero")],
            issues=Issues(
                fixed=[
                    Issue(id="98765", source="bugzilla.redhat.com"),
                    Issue(id="OADP-7223", source="redhat.atlassian.net"),
                ]
            ),
        )
        config = pipeline.create_shipment_config("image", snapshot, release_notes=release_notes)

        rn = config.shipment.data.releaseNotes
        self.assertEqual(rn.type, "RHSA")
        self.assertEqual(len(rn.cves), 1)
        self.assertEqual(rn.cves[0].key, "CVE-2025-12345")
        self.assertEqual(len(rn.issues.fixed), 2)

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_assert")
    def test_generate_release_notes_calls_elliott(self, mock_cmd_assert):
        """generate_release_notes should call elliott and parse YAML output."""
        pipeline = self._make_pipeline(jira_bugs=["OADP-1111", "OADP-2222"])

        yaml_output = "type: RHBA\nissues:\n  fixed:\n  - id: OADP-1111\n    source: issues.redhat.com\n  - id: OADP-2222\n    source: issues.redhat.com\n"
        mock_cmd_assert.return_value = (yaml_output, "")

        result = pipeline.generate_release_notes()

        self.assertIsNotNone(result)
        self.assertEqual(result.type, "RHBA")
        self.assertEqual(len(result.issues.fixed), 2)

        # Verify the command includes process-release-from-fbc-bugs
        call_args = mock_cmd_assert.call_args[0][0]
        self.assertIn("process-release-from-fbc-bugs", call_args)
        self.assertIn("--jira-bugs=OADP-1111,OADP-2222", call_args)

    def test_generate_release_notes_returns_none_without_bugs(self):
        """generate_release_notes should return None if no jira_bugs."""
        pipeline = self._make_pipeline(jira_bugs=None)
        result = pipeline.generate_release_notes()
        self.assertIsNone(result)


class TestNormalizeReleaseDate(unittest.TestCase):
    def test_abbreviated_month_passthrough(self):
        self.assertEqual(_normalize_release_date("2026-Mar-31"), "2026-Mar-31")

    def test_numeric_month_converted(self):
        self.assertEqual(_normalize_release_date("2026-03-31"), "2026-Mar-31")

    def test_numeric_month_january(self):
        self.assertEqual(_normalize_release_date("2026-01-15"), "2026-Jan-15")

    def test_abbreviated_month_december(self):
        self.assertEqual(_normalize_release_date("2026-Dec-25"), "2026-Dec-25")

    def test_whitespace_trimmed(self):
        self.assertEqual(_normalize_release_date("  2026-Mar-31  "), "2026-Mar-31")

    def test_invalid_format_raises(self):
        with self.assertRaises(click.ClickException) as ctx:
            _normalize_release_date("March 31, 2026")
        self.assertIn("Invalid date format", str(ctx.exception))

    def test_empty_string_raises(self):
        with self.assertRaises(click.ClickException):
            _normalize_release_date("")

    def test_garbage_raises(self):
        with self.assertRaises(click.ClickException):
            _normalize_release_date("not-a-date")


class TestTargetReleaseDate(unittest.TestCase):
    def _make_pipeline(self, target_release_date=None):
        runtime = MagicMock()
        runtime.dry_run = True
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {"gitlab_url": "https://gitlab.example.com"}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="oadp-1.4",
            assembly="1.4.8",
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            create_mr=True,
            target_release_date=target_release_date,
        )
        pipeline.product = "oadp"
        return pipeline

    def test_target_release_date_stored(self):
        pipeline = self._make_pipeline(target_release_date="2026-Mar-31")
        self.assertEqual(pipeline.target_release_date, "2026-Mar-31")

    def test_target_release_date_default_none(self):
        pipeline = self._make_pipeline()
        self.assertIsNone(pipeline.target_release_date)


class TestLoadMrApproversFromGroupConfig(unittest.TestCase):
    """Tests for _load_mr_approvers_from_group_config."""

    def _make_pipeline(self):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="logging-6.5",
            assembly="6.5.1",
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            create_mr=False,
        )
        return pipeline

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_valid_dict_returned(self, mock_cmd):
        mock_cmd.return_value = (0, "QE:\n- asdas1\n- rjohnson\n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {"QE": ["asdas1", "rjohnson"]})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_non_dict_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "- asdas1\n- rjohnson\n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_scalar_string_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "just-a-string\n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_none_output_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "None", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_null_output_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "null", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_empty_output_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "  \n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_exception_returns_empty(self, mock_cmd):
        mock_cmd.side_effect = RuntimeError("doozer failed")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_group_config())
        self.assertEqual(result, {})


class TestLoadIgnorePatchVersionFromGroupConfig(unittest.TestCase):
    """Tests for loading the optional ignore_patch_version group setting."""

    def _make_pipeline(self):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}
        return ReleaseFromFbcPipeline(
            runtime=runtime,
            group="rhosdt-0.158",
            assembly="0.158.1",
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            create_mr=False,
        )

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_true_setting_is_loaded_as_boolean(self, mock_cmd):
        mock_cmd.return_value = (0, "true\n", "")
        result = asyncio.run(self._make_pipeline()._load_ignore_patch_version_from_group_config())
        self.assertIs(result, True)
        command = mock_cmd.call_args.args[0]
        self.assertIn("ignore_patch_version", command)
        self.assertEqual(command[command.index("--default") + 1], "false")

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_missing_setting_defaults_to_false(self, mock_cmd):
        mock_cmd.return_value = (0, "false\n", "")
        result = asyncio.run(self._make_pipeline()._load_ignore_patch_version_from_group_config())
        self.assertIs(result, False)

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_boolean_output_with_document_end_marker(self, mock_cmd):
        for scalar, expected in (("true", True), ("false", False)):
            for suffix in ("\n...\n", "\n...\n\n", "\n  ...  \n\n"):
                with self.subTest(scalar=scalar, suffix=suffix):
                    mock_cmd.return_value = (0, scalar + suffix, "")
                    result = asyncio.run(self._make_pipeline()._load_ignore_patch_version_from_group_config())
                    self.assertIs(result, expected)

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_first_run_notice_does_not_break_boolean_output(self, mock_cmd):
        notice = (
            "It appears you may be using Doozer for the first time.\n"
            "Be sure to setup Doozer using the user config file:\n"
            "/root/.config/doozer/settings.yaml\n"
        )
        for scalar, expected in (("false", False), ("true", True)):
            for suffix in ("\n", "\n\n", "\n...\n\n"):
                with self.subTest(scalar=scalar, suffix=suffix):
                    mock_cmd.return_value = (0, notice + scalar + suffix, "")
                    result = asyncio.run(self._make_pipeline()._load_ignore_patch_version_from_group_config())
                    self.assertIs(result, expected)

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_yaml_parse_error_logs_group_and_core_error(self, mock_cmd):
        for suffix in ("\n", "\n...\n\n"):
            with self.subTest(suffix=suffix):
                mock_cmd.return_value = (0, "Doozer startup notice\nnot: [valid" + suffix, "")
                pipeline = self._make_pipeline()
                with self.assertLogs("pyartcd.pipelines.release_from_fbc", level="ERROR") as logs:
                    with self.assertRaisesRegex(ValueError, "Failed to parse ignore_patch_version") as raised:
                        asyncio.run(pipeline._load_ignore_patch_version_from_group_config())

                log_output = "\n".join(logs.output)
                self.assertIn("rhosdt-0.158", log_output)
                self.assertIn("not: [valid", log_output)
                self.assertIn("expected", log_output.lower())
                self.assertIsNotNone(raised.exception.__cause__)

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_empty_or_nonboolean_output_is_rejected(self, mock_cmd):
        for output in ("", "\n\n", "...\n\n", '"true"\n...\n', '"false"\n...\n'):
            with self.subTest(output=output):
                mock_cmd.return_value = (0, output, "")
                with self.assertLogs("pyartcd.pipelines.release_from_fbc", level="ERROR"):
                    with self.assertRaisesRegex(ValueError, "ignore_patch_version must be a boolean"):
                        asyncio.run(self._make_pipeline()._load_ignore_patch_version_from_group_config())

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_invalid_setting_fails_clearly(self, mock_cmd):
        mock_cmd.return_value = (0, "yes-ish\n", "")
        pipeline = self._make_pipeline()
        with self.assertLogs("pyartcd.pipelines.release_from_fbc", level="ERROR") as logs:
            with self.assertRaisesRegex(ValueError, "ignore_patch_version must be a boolean"):
                asyncio.run(pipeline._load_ignore_patch_version_from_group_config())
        self.assertIn("rhosdt-0.158", "\n".join(logs.output))
        self.assertIn("yes-ish", "\n".join(logs.output))

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_command_failure_defaults_to_false(self, mock_cmd):
        mock_cmd.side_effect = RuntimeError("doozer failed")
        pipeline = self._make_pipeline()
        with self.assertLogs("pyartcd.pipelines.release_from_fbc", level="WARNING") as logs:
            result = asyncio.run(pipeline._load_ignore_patch_version_from_group_config())
        self.assertIs(result, False)
        self.assertIn("rhosdt-0.158", "\n".join(logs.output))
        self.assertIn("doozer failed", "\n".join(logs.output))

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_nonzero_command_defaults_to_false(self, mock_cmd):
        mock_cmd.return_value = (1, "", "group.yml could not be loaded")
        pipeline = self._make_pipeline()
        with self.assertLogs("pyartcd.pipelines.release_from_fbc", level="WARNING") as logs:
            result = asyncio.run(pipeline._load_ignore_patch_version_from_group_config())
        self.assertIs(result, False)
        log_output = "\n".join(logs.output)
        self.assertIn("rhosdt-0.158", log_output)
        self.assertIn("code 1", log_output)
        self.assertIn("group.yml could not be loaded", log_output)

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_rhosdt_release_accepts_patch_mismatch_with_doozer_yaml_output(self, mock_cmd):
        mock_cmd.return_value = (0, "true\n...\n\n", "")
        pipeline = self._make_pipeline()
        pipeline.fbc_pullspecs = ["quay.io/test/fbc@sha256:" + "a" * 64]
        pipeline.assembly = "0.158.3"
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="openshift-opentelemetry-operator")
        pipeline.extract_fbc_nvr = MagicMock(return_value="opentelemetry-operator-fbc-0.158.0-20261015135446.ocp4.12")
        pipeline.validate_fbc_related_images = AsyncMock(side_effect=RuntimeError("reached related-image validation"))
        pipeline.create_snapshot = AsyncMock()
        pipeline.create_shipment_mr = AsyncMock()

        with self.assertRaisesRegex(RuntimeError, "reached related-image validation"):
            asyncio.run(pipeline.run())

        mock_cmd.assert_awaited_once()
        pipeline.validate_fbc_related_images.assert_awaited_once_with(pipeline.fbc_pullspecs)
        pipeline.create_snapshot.assert_not_awaited()
        pipeline.create_shipment_mr.assert_not_awaited()


class TestCreateShipmentMrApprovalRules(unittest.TestCase):
    """Tests for approval-rule handling inside create_shipment_mr."""

    def _make_pipeline(self, dry_run=False):
        runtime = MagicMock()
        runtime.dry_run = dry_run
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {"gitlab_url": "https://gitlab.example.com"}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="logging-6.5",
            assembly="6.5.1",
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            create_mr=True,
        )
        pipeline.product = "logging"
        pipeline.shipment_data_repo = AsyncMock()
        pipeline.shipment_data_repo_push_url = "https://gitlab.example.com/user/ocp-shipment-data.git"
        pipeline.shipment_data_repo_pull_url = "https://gitlab.example.com/org/ocp-shipment-data.git"
        return pipeline

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_force_starts_replacement_branch_from_main(self, mock_cmd):
        """Discard the inspected old MR checkout before creating its replacement."""
        mock_cmd.return_value = (0, "None", "")
        pipeline = self._make_pipeline(dry_run=False)
        pipeline.force = True
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock(web_url="https://gitlab.example.com/org/repo/-/merge_requests/4")
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)
        pipeline.__dict__["_gitlab"] = MagicMock()

        asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        pipeline.shipment_data_repo.fetch_switch_branch.assert_awaited_once_with("main")
        pipeline.shipment_data_repo.create_branch.assert_awaited_once()

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_dry_run_skips_set_mr_approval_rules(self, mock_cmd):
        """In dry-run, approval rules are logged but set_mr_approval_rules is not called."""
        mock_cmd.return_value = (0, "QE:\n- asdas1\n", "")

        pipeline = self._make_pipeline(dry_run=True)
        pipeline.update_shipment_data = AsyncMock(return_value=True)
        pipeline._get_gitlab_project = MagicMock()

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        pipeline.__dict__["_gitlab"] = mock_gitlab

        mr_url = asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        mock_gitlab.set_mr_approval_rules.assert_not_called()
        self.assertIn("placeholder", mr_url)

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_non_dry_run_calls_set_mr_approval_rules(self, mock_cmd):
        """When not dry-run, set_mr_approval_rules is called with the approvers config."""
        mock_cmd.return_value = (0, "QE:\n- asdas1\n- rjohnson\n", "")

        pipeline = self._make_pipeline(dry_run=False)
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/repo/-/merge_requests/1"
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        pipeline.__dict__["_gitlab"] = mock_gitlab

        mr_url = asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        mock_gitlab.set_mr_approval_rules.assert_awaited_once_with(
            "https://gitlab.example.com/org/repo/-/merge_requests/1",
            {"QE": ["asdas1", "rjohnson"]},
        )
        self.assertEqual(mr_url, mock_mr.web_url)

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_no_approvers_skips_call(self, mock_cmd):
        """When mr_approvers is empty, set_mr_approval_rules is not called."""
        mock_cmd.return_value = (0, "None", "")

        pipeline = self._make_pipeline(dry_run=False)
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/repo/-/merge_requests/2"
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        pipeline.__dict__["_gitlab"] = mock_gitlab

        asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        mock_gitlab.set_mr_approval_rules.assert_not_called()

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_approval_rules_exception_logged_not_raised(self, mock_cmd):
        """If set_mr_approval_rules raises, the exception is caught and logged."""
        mock_cmd.return_value = (0, "QE:\n- asdas1\n", "")

        pipeline = self._make_pipeline(dry_run=False)
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/repo/-/merge_requests/3"
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock(side_effect=RuntimeError("API error"))
        pipeline.__dict__["_gitlab"] = mock_gitlab

        mr_url = asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        self.assertEqual(mr_url, mock_mr.web_url)


class TestSetMrApprovalRules(unittest.TestCase):
    """Tests for GitLabClient.set_mr_approval_rules."""

    def _make_client(self, dry_run=False):
        with patch("artcommonlib.gitlab.gitlab.Gitlab") as mock_gl_class:
            mock_instance = MagicMock()
            mock_gl_class.return_value = mock_instance
            from artcommonlib.gitlab import GitLabClient

            client = GitLabClient("https://gitlab.example.com", "fake-token", dry_run=dry_run)
        return client

    def test_empty_config_returns_early(self):
        client = self._make_client()
        client.get_mr_from_url = MagicMock()
        asyncio.run(client.set_mr_approval_rules("https://gitlab.example.com/a/b/-/merge_requests/1", {}))
        client.get_mr_from_url.assert_not_called()

    def test_empty_url_returns_early(self):
        client = self._make_client()
        client.get_mr_from_url = MagicMock()
        asyncio.run(client.set_mr_approval_rules("", {"QE": ["user1"]}))
        client.get_mr_from_url.assert_not_called()

    def test_dry_run_does_not_mutate(self):
        client = self._make_client(dry_run=True)
        client.get_mr_from_url = MagicMock()

        asyncio.run(
            client.set_mr_approval_rules(
                "https://gitlab.example.com/a/b/-/merge_requests/1",
                {"QE": ["user1"]},
            )
        )

        client.get_mr_from_url.assert_not_called()

    def test_deletes_all_existing_rules_and_creates_new(self):
        client = self._make_client(dry_run=False)

        mock_mr = MagicMock()
        art_rule = MagicMock()
        art_rule.name = "ART"
        art_rule.id = 100
        ert_rule = MagicMock()
        ert_rule.name = "ERT"
        ert_rule.id = 200
        docs_rule = MagicMock()
        docs_rule.name = "Docs"
        docs_rule.id = 300
        mock_mr.approval_rules.list.return_value = [art_rule, ert_rule, docs_rule]
        client.get_mr_from_url = MagicMock(return_value=mock_mr)

        mock_user = MagicMock()
        mock_user.id = 15399
        client._client.users.list = MagicMock(return_value=[mock_user])

        asyncio.run(
            client.set_mr_approval_rules(
                "https://gitlab.example.com/a/b/-/merge_requests/1",
                {"QE": ["asdas1"]},
            )
        )

        art_rule.delete.assert_called_once()
        ert_rule.delete.assert_called_once()
        docs_rule.delete.assert_called_once()
        mock_mr.approval_rules.create.assert_called_once_with(
            {"name": "QE", "approvals_required": 1, "user_ids": [15399]}
        )

    def test_skips_rule_when_no_users_resolved(self):
        client = self._make_client(dry_run=False)

        mock_mr = MagicMock()
        mock_mr.approval_rules.list.return_value = []
        client.get_mr_from_url = MagicMock(return_value=mock_mr)
        client._client.users.list = MagicMock(return_value=[])

        asyncio.run(
            client.set_mr_approval_rules(
                "https://gitlab.example.com/a/b/-/merge_requests/1",
                {"QE": ["nonexistent_user"]},
            )
        )

        mock_mr.approval_rules.create.assert_not_called()

    def test_multiple_groups_created(self):
        client = self._make_client(dry_run=False)

        mock_mr = MagicMock()
        mock_mr.approval_rules.list.return_value = []
        client.get_mr_from_url = MagicMock(return_value=mock_mr)

        user_map = {
            "user1": MagicMock(id=1),
            "user2": MagicMock(id=2),
            "user3": MagicMock(id=3),
        }
        client._client.users.list = MagicMock(side_effect=lambda username: [user_map[username]])

        asyncio.run(
            client.set_mr_approval_rules(
                "https://gitlab.example.com/a/b/-/merge_requests/1",
                {"QE": ["user1", "user2"], "Dev": ["user3"]},
            )
        )

        self.assertEqual(mock_mr.approval_rules.create.call_count, 2)


class TestReleaseFromFbcPipelineInit(unittest.TestCase):
    def _make_pipeline(self, **kwargs):
        defaults = dict(
            runtime=MagicMock(),
            group="oadp-1.5",
            assembly="1.5.3",
            fbc_pullspecs=["quay.io/example/fbc@sha256:" + "a" * 64],
        )
        defaults.update(kwargs)
        defaults["runtime"].config = {}
        defaults["runtime"].dry_run = False
        defaults["runtime"].working_dir = MagicMock()
        defaults["runtime"].working_dir.absolute.return_value = MagicMock()
        return ReleaseFromFbcPipeline(**defaults)

    def test_default_extra_image_nvrs_is_empty(self):
        pipeline = self._make_pipeline()
        self.assertEqual(pipeline.extra_image_nvrs, [])

    def test_extra_image_nvrs_stored(self):
        nvrs = ["foo-container-1.0-1.el9", "bar-container-2.0-1.el9"]
        pipeline = self._make_pipeline(extra_image_nvrs=nvrs)
        self.assertEqual(pipeline.extra_image_nvrs, nvrs)

    def test_none_extra_image_nvrs_becomes_empty_list(self):
        pipeline = self._make_pipeline(extra_image_nvrs=None)
        self.assertEqual(pipeline.extra_image_nvrs, [])


class TestCategorizeNvrs(unittest.TestCase):
    def _make_pipeline(self):
        runtime = MagicMock()
        runtime.config = {}
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="oadp-1.5",
            assembly="1.5.3",
            fbc_pullspecs=["quay.io/example/fbc@sha256:" + "a" * 64],
        )
        pipeline._group_components = {'oadp-operator-container', 'oadp-operator-metadata-container'}
        return pipeline

    def test_categorize_image_and_fbc(self):
        pipeline = self._make_pipeline()
        nvrs = ["oadp-operator-container-1.5.3-1.el9", "oadp-operator-fbc-1.5.3-1.el9"]
        result = pipeline.categorize_nvrs(nvrs)
        self.assertIn("oadp-operator-container-1.5.3-1.el9", result["image"])
        self.assertIn("oadp-operator-fbc-1.5.3-1.el9", result["fbc"])

    def test_membership_includes_images_with_different_versions_and_bundles(self):
        pipeline = self._make_pipeline()
        nvrs = ['oadp-operator-container-2.0.0-1', 'oadp-operator-metadata-container-2.0.0-1']
        self.assertEqual(pipeline.categorize_nvrs(nvrs)['image'], nvrs)

    def test_mce_does_not_include_external_ocp_images_with_the_same_version(self):
        pipeline = self._make_pipeline()
        pipeline.group = 'mce-5.0'
        pipeline.assembly = '5.0.0'
        pipeline._group_components = {'mce-backplane-operator-container', 'mce-backplane-operator-metadata-container'}
        external = [
            'ose-baremetal-cluster-api-controllers-container-v5.0.0-202610271435.p2.g75697ae.assembly.stream.el9',
            'ose-cluster-api-container-v5.0.0-202610271435.p2.g6f2e5dc.assembly.stream.el9',
            'postgresql-15-container-1-1793253459',
        ]
        internal = [
            'mce-backplane-operator-container-5.0.0-1',
            'mce-backplane-operator-metadata-container-5.0.0.202611040018-1',
        ]
        result = pipeline.categorize_nvrs(internal + external)
        self.assertEqual(result['image'], internal)
        self.assertEqual(result['external'], external)

    def test_missing_component_mapping_does_not_silently_exclude_images(self):
        pipeline = self._make_pipeline()
        pipeline._group_components = None
        with self.assertRaisesRegex(RuntimeError, 'Component mappings have not been loaded'):
            pipeline.categorize_nvrs(['oadp-operator-container-1.5.3-1'])

    @patch('pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async')
    def test_load_components_includes_generated_bundles_and_caches_mapping(self, mock_cmd):
        pipeline = self._make_pipeline()
        mock_cmd.return_value = (
            0,
            'oadp-operator-container: oadp-operator: oadp-operator-metadata-container\n'
            'custom-operator: custom-image: custom-bundle-container\n'
            'velero-container: velero: \n',
            '',
        )
        expected = {
            'oadp-operator-container': 'oadp-operator',
            'custom-operator': 'custom-image',
            'velero-container': 'velero',
        }
        self.assertEqual(asyncio.run(pipeline._load_component_doozer_keys()), expected)
        self.assertEqual(asyncio.run(pipeline._load_component_doozer_keys()), expected)
        self.assertEqual(
            pipeline._group_components,
            {*expected, 'oadp-operator-metadata-container', 'custom-bundle-container'},
        )
        mock_cmd.assert_awaited_once()
        command = mock_cmd.await_args.args[0]
        for option in ['--load-disabled', '--load-wip', '--show-non-release', '--show-base']:
            self.assertIn(option, command)

    @patch('pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async')
    def test_load_components_uses_effective_build_data_and_assembly(self, mock_cmd):
        cases = [
            ({}, constants.OCP_BUILD_DATA_URL, 'oadp-1.5'),
            (
                {
                    'DOOZER_DATA_PATH': 'https://github.com/test/custom-build-data',
                    'DOOZER_DATA_GITREF': 'pinned-revision',
                },
                'https://github.com/test/custom-build-data',
                'oadp-1.5@pinned-revision',
            ),
            ({'DOOZER_DATA_PATH': '/tmp/custom-build-data'}, '/tmp/custom-build-data', 'oadp-1.5'),
        ]
        for env, data_path, group in cases:
            with self.subTest(env=env), patch.dict(os.environ, env, clear=True):
                pipeline = self._make_pipeline()
                mock_cmd.reset_mock()
                mock_cmd.return_value = (0, 'oadp-operator-container: oadp-operator: \n', '')

                asyncio.run(pipeline._load_component_doozer_keys())

                mock_cmd.assert_awaited_once()
                command = mock_cmd.await_args.args[0]
                self.assertIn(f'--data-path={data_path}', command)
                self.assertIn(f'--group={group}', command)
                self.assertIn('--assembly=1.5.3', command)

    @patch.dict(
        os.environ,
        {'DOOZER_DATA_PATH': '/tmp/custom-build-data', 'DOOZER_DATA_GITREF': 'pinned-revision'},
        clear=True,
    )
    @patch('pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async')
    def test_load_components_rejects_local_build_data_with_gitref(self, mock_cmd):
        pipeline = self._make_pipeline()

        with self.assertRaisesRegex(ValueError, 'DOOZER_DATA_GITREF cannot be used with a local DOOZER_DATA_PATH'):
            asyncio.run(pipeline._load_component_doozer_keys())

        mock_cmd.assert_not_awaited()
        self.assertIsNone(pipeline._component_doozer_keys)

    @patch('pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async')
    @patch('pyartcd.pipelines.release_from_fbc._validate_fbc_related_images', new_callable=AsyncMock)
    def test_mce_run_uses_cached_membership_before_creating_snapshot(self, mock_validate, mock_cmd):
        pipeline = self._make_pipeline()
        pipeline.group = 'mce-5.0'
        pipeline.assembly = '5.0.0'
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value='multicluster-engine')
        pipeline._load_ignore_patch_version_from_group_config = AsyncMock(return_value=False)
        pipeline.extract_fbc_nvr = MagicMock(return_value='backplane-operator-fbc-5.0.0-1.ocp5.0')
        pipeline.create_snapshot = AsyncMock(side_effect=RuntimeError('reached snapshot creation'))
        internal = [
            'mce-backplane-operator-container-5.0.0-202611040018.p2.g113ec7d.assembly.stream.el9',
            'mce-backplane-operator-metadata-container-5.0.0.202611040018.p2.g113ec7d.assembly.stream.el9-1',
        ]
        mock_validate.return_value = internal + [
            'ose-cluster-api-container-v5.0.0-202610271435.p2.g6f2e5dc.assembly.stream.el9',
            'ose-baremetal-cluster-api-controllers-container-v5.0.0-202610271435.p2.g75697ae.assembly.stream.el9',
            'postgresql-15-container-1-1793253459',
        ]
        mock_cmd.return_value = (
            0,
            'mce-backplane-operator-container: backplane-operator: mce-backplane-operator-metadata-container\n',
            '',
        )

        with self.assertRaisesRegex(RuntimeError, 'reached snapshot creation'):
            asyncio.run(pipeline.run())

        pipeline.create_snapshot.assert_awaited_once_with(internal)
        mock_cmd.assert_awaited_once()
        self.assertEqual(
            mock_validate.await_args.kwargs['image_components'],
            {'mce-backplane-operator-container', 'mce-backplane-operator-metadata-container'},
        )

    @patch('pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async')
    def test_load_components_rejects_failed_empty_or_malformed_output(self, mock_cmd):
        for result in [(1, '', 'Doozer failed'), (0, '', ''), (0, 'invalid output\n', '')]:
            with self.subTest(result=result):
                pipeline = self._make_pipeline()
                pipeline._group_components = None
                mock_cmd.return_value = result
                with self.assertRaises(RuntimeError):
                    asyncio.run(pipeline._load_component_doozer_keys())
                self.assertIsNone(pipeline._group_components)


class TestExtraImageNvrsValidation(unittest.TestCase):
    def setUp(self):
        self.enterContext(
            patch.object(
                ReleaseFromFbcPipeline,
                '_prepare_assembly',
                new_callable=AsyncMock,
                side_effect=lambda images, fbcs: images,
            )
        )

    def _make_pipeline(self, extra_image_nvrs, fbc_pullspecs=None):
        runtime = MagicMock()
        runtime.config = {}
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="oadp-1.5",
            assembly="1.5.3",
            fbc_pullspecs=fbc_pullspecs or [],
            extra_image_nvrs=extra_image_nvrs,
        )
        pipeline.product = "oadp"
        return pipeline

    def test_fbc_nvr_in_extra_image_nvrs_raises(self):
        """run() should raise RuntimeError when extra_image_nvrs contains an FBC build."""
        pipeline = self._make_pipeline(extra_image_nvrs=["oadp-operator-fbc-1.5.3-1.el9.p2"])
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="oadp")

        with self.assertRaises(RuntimeError) as ctx:
            asyncio.run(pipeline.run())
        self.assertIn("FBC builds", str(ctx.exception))

    def test_non_fbc_nvrs_do_not_raise_validation_error(self):
        """run() should not raise FBC validation error for normal image NVRs."""
        pipeline = self._make_pipeline(extra_image_nvrs=["oadp-velero-container-1.5.3-1.el9"])
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="oadp")
        pipeline.create_snapshot = AsyncMock(return_value=MagicMock())
        pipeline.create_shipment_config = MagicMock(return_value=MagicMock())
        pipeline.write_shipment_files_locally = AsyncMock()

        try:
            asyncio.run(pipeline.run())
        except RuntimeError as e:
            self.assertNotIn("FBC builds", str(e))


class TestSetShipmentMrReady(unittest.TestCase):
    """Tests for ReleaseFromFbcPipeline.set_shipment_mr_ready()."""

    def _make_pipeline(self, dry_run=False):
        runtime = MagicMock()
        runtime.dry_run = dry_run
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="oadp-1.4",
            assembly="1.4.5",
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            create_mr=True,
        )
        pipeline.product = "oadp"
        pipeline.shipment_mr_url = "https://gitlab.cee.redhat.com/test/repo/-/merge_requests/42"
        return pipeline

    @patch("asyncio.sleep", new_callable=AsyncMock)
    def test_set_shipment_mr_ready_happy_path(self, mock_sleep):
        """MR is marked ready, 30s sleep, pipeline triggered. Assert all three calls."""
        pipeline = self._make_pipeline(dry_run=False)

        mock_mr = MagicMock()
        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_ready = AsyncMock(return_value=mock_mr)
        mock_gitlab.trigger_ci_pipeline = AsyncMock(return_value="https://gitlab.cee.redhat.com/pipeline/123")
        pipeline.__dict__["_gitlab"] = mock_gitlab

        asyncio.run(pipeline.set_shipment_mr_ready())

        mock_gitlab.set_mr_ready.assert_awaited_once_with(pipeline.shipment_mr_url)
        mock_sleep.assert_awaited_once_with(30)
        mock_gitlab.trigger_ci_pipeline.assert_awaited_once_with(mock_mr)

    @patch("asyncio.sleep", new_callable=AsyncMock)
    def test_set_shipment_mr_ready_dry_run(self, mock_sleep):
        """Dry runs do not resolve or mutate the placeholder shipment MR."""
        pipeline = self._make_pipeline(dry_run=True)

        mock_mr = MagicMock()
        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_ready = AsyncMock(return_value=mock_mr)
        mock_gitlab.trigger_ci_pipeline = AsyncMock()
        pipeline.__dict__["_gitlab"] = mock_gitlab

        asyncio.run(pipeline.set_shipment_mr_ready())

        mock_gitlab.set_mr_ready.assert_not_awaited()
        mock_sleep.assert_not_awaited()
        mock_gitlab.trigger_ci_pipeline.assert_not_awaited()

    @patch("asyncio.sleep", new_callable=AsyncMock)
    def test_set_shipment_mr_ready_pipeline_trigger_fails(self, mock_sleep):
        """trigger_ci_pipeline raises Exception. Assert it doesn't propagate (method catches it)."""
        pipeline = self._make_pipeline(dry_run=False)

        mock_mr = MagicMock()
        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_ready = AsyncMock(return_value=mock_mr)
        mock_gitlab.trigger_ci_pipeline = AsyncMock(side_effect=Exception("GitLab API error"))
        pipeline.__dict__["_gitlab"] = mock_gitlab

        # Should not raise
        asyncio.run(pipeline.set_shipment_mr_ready())

        mock_gitlab.set_mr_ready.assert_awaited_once_with(pipeline.shipment_mr_url)
        mock_sleep.assert_awaited_once_with(30)
        mock_gitlab.trigger_ci_pipeline.assert_awaited_once_with(mock_mr)

    @patch("asyncio.sleep", new_callable=AsyncMock)
    def test_set_shipment_mr_ready_mr_is_none(self, mock_sleep):
        """set_mr_ready returns None. Assert sleep and trigger_ci_pipeline are NOT called."""
        pipeline = self._make_pipeline(dry_run=False)

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_ready = AsyncMock(return_value=None)
        mock_gitlab.trigger_ci_pipeline = AsyncMock()
        pipeline.__dict__["_gitlab"] = mock_gitlab

        asyncio.run(pipeline.set_shipment_mr_ready())

        mock_gitlab.set_mr_ready.assert_awaited_once_with(pipeline.shipment_mr_url)
        mock_sleep.assert_not_awaited()
        mock_gitlab.trigger_ci_pipeline.assert_not_awaited()

    @patch("asyncio.sleep", new_callable=AsyncMock)
    def test_test_mode_leaves_mr_draft_without_triggering_ci(self, mock_sleep):
        """Test mode preserves the manual review gate and starts no explicit pipeline."""
        pipeline = self._make_pipeline(dry_run=False)
        pipeline.test_mode = True
        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_ready = AsyncMock()
        mock_gitlab.trigger_ci_pipeline = AsyncMock()
        pipeline.__dict__["_gitlab"] = mock_gitlab

        asyncio.run(pipeline.set_shipment_mr_ready())

        mock_gitlab.set_mr_ready.assert_not_awaited()
        mock_gitlab.trigger_ci_pipeline.assert_not_awaited()
        mock_sleep.assert_not_awaited()


class TestShipmentMrTestMode(unittest.TestCase):
    """Tests for the persistent test/debug marker on shipment MRs."""

    def test_detect_test_mr_from_description(self):
        """Retain the safety guard if an operator removes only the title prefix."""
        mr = MagicMock(
            title="Shipment for oadp 1.4.11",
            description=f"{_TEST_MR_DESCRIPTION_MARKER}\nDo not release",
        )

        self.assertTrue(_is_test_shipment_mr(mr))


class TestReleaseJira(unittest.TestCase):
    """Tests for the --release-jira feature: MR description and JIRA link update."""

    def _make_pipeline(self, dry_run=False, release_jira=None, test_mode=False):
        runtime = MagicMock()
        runtime.dry_run = dry_run
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {"gitlab_url": "https://gitlab.example.com"}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="oadp-1.4",
            assembly="1.4.8",
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            create_mr=True,
            release_jira=release_jira,
            test_mode=test_mode,
        )
        pipeline.product = "oadp"
        pipeline.shipment_data_repo = AsyncMock()
        pipeline.shipment_data_repo_push_url = "https://gitlab.example.com/user/ocp-shipment-data.git"
        pipeline.shipment_data_repo_pull_url = "https://gitlab.example.com/org/ocp-shipment-data.git"
        return pipeline

    def test_release_jira_stored(self):
        pipeline = self._make_pipeline(release_jira="https://redhat.atlassian.net/browse/OADP-1234")
        self.assertEqual(pipeline.release_jira, "https://redhat.atlassian.net/browse/OADP-1234")

    def test_release_jira_default_none(self):
        pipeline = self._make_pipeline()
        self.assertIsNone(pipeline.release_jira)

    def test_test_mode_does_not_update_release_jira(self):
        """Keep test shipment MRs out of the release ticket."""
        pipeline = self._make_pipeline(release_jira="OADP-1234", test_mode=True)

        pipeline._update_jira_with_mr_link("https://gitlab.example.com/org/repo/-/merge_requests/10")

        pipeline.runtime.new_jira_client.assert_not_called()

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_mr_description_includes_jira_when_set(self, mock_cmd):
        mock_cmd.return_value = (0, "None", "")
        pipeline = self._make_pipeline(dry_run=False, release_jira="https://redhat.atlassian.net/browse/OADP-1234")
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/repo/-/merge_requests/42"
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)
        pipeline.__dict__["_gitlab"] = MagicMock()

        asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        create_call = mock_source_project.mergerequests.create.call_args[0][0]
        self.assertIn("Release JIRA: https://redhat.atlassian.net/browse/OADP-1234", create_call["description"])

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_mr_description_excludes_jira_when_none(self, mock_cmd):
        mock_cmd.return_value = (0, "None", "")
        pipeline = self._make_pipeline(dry_run=False, release_jira=None)
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/repo/-/merge_requests/42"
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)
        pipeline.__dict__["_gitlab"] = MagicMock()

        asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        create_call = mock_source_project.mergerequests.create.call_args[0][0]
        self.assertNotIn("Release JIRA", create_call["description"])

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_test_mr_title_and_description_are_explicit(self, mock_cmd):
        """New test MRs carry an obvious title and warning before job metadata."""
        mock_cmd.return_value = (0, "None", "")
        pipeline = self._make_pipeline(dry_run=False, test_mode=True)
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/repo/-/merge_requests/42"
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)
        pipeline.__dict__["_gitlab"] = MagicMock()

        asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        create_call = mock_source_project.mergerequests.create.call_args.args[0]
        self.assertEqual(create_call["title"], "Draft: Test: Shipment for oadp 1.4.8")
        self.assertTrue(create_call["description"].startswith(_TEST_MR_DESCRIPTION_MARKER))
        self.assertIn("TEST/DEBUG MR - DO NOT RELEASE", create_call["description"])

    def test_parse_jira_key_from_url(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("https://redhat.atlassian.net/browse/OADP-1234")
        self.assertEqual(key, "OADP-1234")

    def test_parse_jira_key_trailing_slash(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("https://redhat.atlassian.net/browse/MTA-999/")
        self.assertEqual(key, "MTA-999")

    def test_parse_jira_key_rejects_unsupported_host(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("https://evil.example.com/browse/OADP-1234")
        self.assertEqual(key, "")

    def test_parse_jira_key_rejects_malformed_key(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("https://redhat.atlassian.net/browse/not-a-key")
        self.assertEqual(key, "")

    def test_parse_jira_key_rejects_empty_path(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("https://redhat.atlassian.net/browse/")
        self.assertEqual(key, "")

    def test_parse_jira_key_rejects_relative_url(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("/browse/OADP-1234")
        self.assertEqual(key, "")

    def test_parse_jira_key_handles_whitespace(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("  https://redhat.atlassian.net/browse/OADP-1234  ")
        self.assertEqual(key, "OADP-1234")

    def test_parse_jira_key_issues_redhat_com(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("https://issues.redhat.com/browse/OADP-5678")
        self.assertEqual(key, "")

    def test_parse_jira_key_bare_key(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("OADP-1234")
        self.assertEqual(key, "OADP-1234")

    def test_parse_jira_key_bare_key_with_whitespace(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("  MTA-567  ")
        self.assertEqual(key, "MTA-567")

    def test_parse_jira_key_bare_key_invalid(self):
        key = ReleaseFromFbcPipeline._parse_jira_key("not-a-key")
        self.assertEqual(key, "")

    def test_update_jira_adds_remote_link(self):
        pipeline = self._make_pipeline(dry_run=False, release_jira="https://redhat.atlassian.net/browse/OADP-5678")
        mock_jira = MagicMock()
        pipeline.runtime.new_jira_client.return_value = mock_jira

        pipeline._update_jira_with_mr_link("https://gitlab.example.com/org/repo/-/merge_requests/10")

        mock_jira._client.add_remote_link.assert_called_once_with(
            "OADP-5678",
            {"title": "Shipment MR", "url": "https://gitlab.example.com/org/repo/-/merge_requests/10"},
        )

    def test_update_jira_adds_remote_link_bare_key(self):
        pipeline = self._make_pipeline(dry_run=False, release_jira="OADP-5678")
        mock_jira = MagicMock()
        pipeline.runtime.new_jira_client.return_value = mock_jira

        pipeline._update_jira_with_mr_link("https://gitlab.example.com/org/repo/-/merge_requests/10")

        mock_jira._client.add_remote_link.assert_called_once_with(
            "OADP-5678",
            {"title": "Shipment MR", "url": "https://gitlab.example.com/org/repo/-/merge_requests/10"},
        )

    def test_update_jira_dry_run_skips(self):
        pipeline = self._make_pipeline(dry_run=True, release_jira="https://redhat.atlassian.net/browse/OADP-5678")

        pipeline._update_jira_with_mr_link("https://gitlab.example.com/org/repo/-/merge_requests/10")

        pipeline.runtime.new_jira_client.assert_not_called()

    def test_update_jira_no_release_jira_skips(self):
        pipeline = self._make_pipeline(dry_run=False, release_jira=None)

        pipeline._update_jira_with_mr_link("https://gitlab.example.com/org/repo/-/merge_requests/10")

        pipeline.runtime.new_jira_client.assert_not_called()

    def test_update_jira_failure_is_nonfatal(self):
        pipeline = self._make_pipeline(dry_run=False, release_jira="https://redhat.atlassian.net/browse/OADP-5678")
        pipeline.runtime.new_jira_client.side_effect = RuntimeError("auth failed")

        pipeline._update_jira_with_mr_link("https://gitlab.example.com/org/repo/-/merge_requests/10")


class TestCliValidation(unittest.TestCase):
    """Test CLI argument validation via CliRunner against the real Click command."""

    def _invoke(self, extra_args):
        from click.testing import CliRunner
        from pyartcd.pipelines.release_from_fbc import release_from_fbc
        from pyartcd.runtime import Runtime

        asyncio.set_event_loop(asyncio.new_event_loop())

        mock_runtime = MagicMock(spec=Runtime)
        mock_runtime.dry_run = False
        mock_runtime.working_dir = MagicMock()
        mock_runtime.working_dir.absolute.return_value = MagicMock()
        mock_runtime.config = {}

        runner = CliRunner()
        base_args = ["--group", "oadp-1.5", "--assembly", "1.5.3"]
        return runner.invoke(release_from_fbc, base_args + extra_args, obj=mock_runtime, standalone_mode=False)

    def test_both_empty_raises_error(self):
        """Both --fbc-pullspecs and --extra-image-nvrs empty should fail."""
        result = self._invoke([])
        self.assertIsInstance(result.exception, click.ClickException)
        self.assertIn("At least one of", str(result.exception))

    def test_force_requires_create_mr(self):
        """Reject force when shipment MR creation is disabled."""
        result = self._invoke(["--extra-image-nvrs", "foo-container-1.0-1.el9", "--force"])
        self.assertIsInstance(result.exception, click.ClickException)
        self.assertIn("--force requires --create-mr", str(result.exception))

    def test_force_rejected_for_ocp_optional(self):
        """Keep replacement behavior out of the OCP optional path."""
        result = self._invoke(
            ["--extra-image-nvrs", "foo-container-1.0-1.el9", "--create-mr", "--force", "--ocp-optional"]
        )
        self.assertIsInstance(result.exception, click.ClickException)
        self.assertIn("only supported for layered-product", str(result.exception))

    def test_refresh_requires_fbc_pullspecs(self):
        """Refresh cannot infer provenance without source FBCs."""
        result = self._invoke(["--extra-image-nvrs", "foo-container-1.0-1.el9", "--refresh-fbcs"])

        self.assertIsInstance(result.exception, click.ClickException)
        self.assertIn("--refresh-fbcs requires --fbc-pullspecs", str(result.exception))

    def test_refresh_rejected_for_ocp_optional(self):
        """Keep layered-product refresh behavior out of the OCP optional path."""
        result = self._invoke(["--fbc-pullspecs", "quay.io/test/fbc:latest", "--refresh-fbcs", "--ocp-optional"])

        self.assertIsInstance(result.exception, click.ClickException)
        self.assertIn("only supported for layered-product", str(result.exception))

    def test_test_requires_create_mr(self):
        """Reject test mode when no shipment MR will be created or reused."""
        result = self._invoke(["--extra-image-nvrs", "foo-container-1.0-1.el9", "--test"])
        self.assertIsInstance(result.exception, click.ClickException)
        self.assertIn("--test requires --create-mr", str(result.exception))

    def test_test_rejects_force(self):
        """Test MRs must never replace the assembly's release MR."""
        result = self._invoke(["--extra-image-nvrs", "foo-container-1.0-1.el9", "--create-mr", "--test", "--force"])

        self.assertIsInstance(result.exception, click.ClickException)
        self.assertIn("--test cannot be combined with --force", str(result.exception))

    @patch("pyartcd.pipelines.release_from_fbc.locks.run_with_lock", new_callable=AsyncMock)
    @patch("pyartcd.pipelines.release_from_fbc.ReleaseFromFbcPipeline")
    def test_test_option_is_passed_to_pipeline(self, pipeline_cls, run_with_lock):
        """Pass the CLI test checkbox through the serialized layered-product path."""

        async def await_pipeline(coro, **_kwargs):
            """Execute the coroutine passed through the mocked lock."""
            return await coro

        run_with_lock.side_effect = await_pipeline
        pipeline_cls.return_value.run = AsyncMock()

        result = self._invoke(["--extra-image-nvrs", "foo-container-1.0-1.el9", "--create-mr", "--test"])

        self.assertIsNone(result.exception)
        self.assertTrue(pipeline_cls.call_args.kwargs["test_mode"])

    @patch("pyartcd.pipelines.release_from_fbc.ReleaseFromFbcPipeline")
    def test_refresh_option_is_passed_to_pipeline(self, pipeline_cls):
        """Pass the refresh checkbox to the release pipeline."""
        pipeline_cls.return_value.run = AsyncMock()

        result = self._invoke(["--fbc-pullspecs", "quay.io/test/fbc:latest", "--refresh-fbcs"])

        self.assertIsNone(result.exception)
        self.assertTrue(pipeline_cls.call_args.kwargs["refresh_fbcs"])

    @patch("pyartcd.pipelines.release_from_fbc.locks.run_with_lock", new_callable=AsyncMock)
    @patch("pyartcd.pipelines.release_from_fbc.ReleaseFromFbcPipeline")
    def test_layered_product_create_mr_uses_assembly_lock(self, pipeline_cls, run_with_lock):
        """Serialize layered-product shipment updates by group and assembly."""

        async def await_pipeline(coro, **_kwargs):
            """Execute the coroutine passed through the mocked lock."""
            return await coro

        run_with_lock.side_effect = await_pipeline
        pipeline_cls.return_value.run = AsyncMock()

        result = self._invoke(["--extra-image-nvrs", "foo-container-1.0-1.el9", "--create-mr"])

        self.assertIsNone(result.exception)
        run_with_lock.assert_awaited_once()
        self.assertEqual(
            run_with_lock.await_args.kwargs["lock_name"],
            "lock:layered-product-shipment:oadp-1.5:1.5.3",
        )

    @patch("pyartcd.pipelines.release_from_fbc.locks.run_with_lock", new_callable=AsyncMock)
    @patch("pyartcd.pipelines.release_from_fbc.ReleaseFromFbcPipeline")
    def test_ocp_optional_create_mr_does_not_use_layered_product_lock(self, pipeline_cls, run_with_lock):
        """Leave OCP optional shipment MR creation outside the LP lock path."""
        pipeline_cls.return_value.run = AsyncMock()

        result = self._invoke(["--extra-image-nvrs", "foo-container-1.0-1.el9", "--create-mr", "--ocp-optional"])

        self.assertIsNone(result.exception)
        run_with_lock.assert_not_awaited()
        pipeline_cls.return_value.run.assert_awaited_once()

    @patch("pyartcd.pipelines.release_from_fbc.ReleaseFromFbcPipeline")
    def test_fbc_only_does_not_raise(self, mock_pipeline_cls):
        """Providing only --fbc-pullspecs should pass CLI validation."""
        mock_pipeline_cls.return_value.run = AsyncMock()
        result = self._invoke(["--fbc-pullspecs", "quay.io/example/fbc:v1"])
        self.assertNotIsInstance(result.exception, click.ClickException)

    @patch("pyartcd.pipelines.release_from_fbc.ReleaseFromFbcPipeline")
    def test_extra_nvrs_only_does_not_raise(self, mock_pipeline_cls):
        """Providing only --extra-image-nvrs should pass CLI validation."""
        mock_pipeline_cls.return_value.run = AsyncMock()
        result = self._invoke(["--extra-image-nvrs", "foo-container-1.0-1.el9"])
        self.assertNotIsInstance(result.exception, click.ClickException)


class TestGetFileFromBranch(unittest.TestCase):
    """Tests for get_file_from_branch helper method."""

    def _make_pipeline(self):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="logging-6.5",
            assembly="6.5.0",
            fbc_pullspecs=["quay.io/test/fbc:latest"],
        )
        pipeline.product = "logging"
        return pipeline

    @patch("pyartcd.pipelines.release_from_fbc.get_github_client_for_org")
    def test_successful_fetch(self, mock_get_client):
        """get_file_from_branch should fetch file content from GitHub."""
        pipeline = self._make_pipeline()

        mock_github = MagicMock()
        mock_get_client.return_value = mock_github

        mock_repo = MagicMock()
        mock_github.get_repo.return_value = mock_repo

        mock_file = MagicMock()
        mock_file.decoded_content = b"file content here"
        mock_repo.get_contents.return_value = mock_file

        result = pipeline.get_file_from_branch("openshift-4.20", "releases.yml")

        self.assertEqual(result, b"file content here")
        mock_get_client.assert_called_once_with("openshift-eng")
        mock_github.get_repo.assert_called_once_with("openshift-eng/ocp-build-data")
        mock_repo.get_contents.assert_called_once_with("releases.yml", ref="openshift-4.20")

    @patch("pyartcd.pipelines.release_from_fbc.get_github_client_for_org")
    def test_github_exception_raises_value_error(self, mock_get_client):
        """get_file_from_branch should raise ValueError on GithubException."""
        from github import GithubException

        pipeline = self._make_pipeline()

        mock_github = MagicMock()
        mock_get_client.return_value = mock_github

        mock_repo = MagicMock()
        mock_github.get_repo.return_value = mock_repo

        mock_repo.get_contents.side_effect = GithubException(404, "Not Found", {})

        with self.assertRaises(ValueError) as ctx:
            pipeline.get_file_from_branch("openshift-4.20", "releases.yml")

        self.assertIn("Failed to fetch", str(ctx.exception))
        self.assertIn("releases.yml", str(ctx.exception))


class TestLoadReleaseNotesTemplate(unittest.TestCase):
    """Tests for _load_release_notes_template method."""

    def _make_pipeline(self, group="openshift-4.22", assembly="4.22.0"):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group=group,
            assembly=assembly,
            fbc_pullspecs=["quay.io/test/fbc:latest"],
        )
        pipeline.product = "ocp"
        return pipeline

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    @patch.object(ReleaseFromFbcPipeline, "get_file_from_branch")
    def test_template_found_with_placeholder_substitution(self, mock_get_file, mock_get_boilerplate):
        """Template is found via get_advisory_boilerplate using kind as key, placeholders substituted."""
        mock_get_boilerplate.return_value = {
            "synopsis": "OpenShift Container Platform 4.{MINOR}.{PATCH} extras update",
            "topic": "Red Hat OpenShift Container Platform release 4.{MINOR}.{PATCH} is now available.",
            "description": "This advisory contains updates for OCP 4.{MINOR}.{PATCH}.",
            "solution": "For OCP 4.{MINOR} see {CPE_VERSION} docs.",
        }
        mock_get_file.return_value = b"""
vars:
  MAJOR: 4
  MINOR: 22
  CPE_VERSION: "3.11"
"""

        pipeline = self._make_pipeline()
        result = pipeline._load_release_notes_template(kind="extras")

        self.assertIsNotNone(result)
        self.assertEqual(result["synopsis"], "OpenShift Container Platform 4.22.0 extras update")
        self.assertEqual(result["topic"], "Red Hat OpenShift Container Platform release 4.22.0 is now available.")
        self.assertEqual(result["description"], "This advisory contains updates for OCP 4.22.0.")
        self.assertEqual(result["solution"], "For OCP 4.22 see 3.11 docs.")

        mock_get_boilerplate.assert_called_once_with(
            runtime=pipeline,
            et_data={},
            art_advisory_key="extras",
            errata_type="RHBA",
        )
        mock_get_file.assert_called_once_with("openshift-4.22", "group.yml")

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    def test_template_not_found_returns_none(self, mock_get_boilerplate):
        """When get_advisory_boilerplate raises ValueError, return None."""
        mock_get_boilerplate.side_effect = ValueError("Boilerplate ocp not found")

        pipeline = self._make_pipeline()
        result = pipeline._load_release_notes_template(kind="extras")

        self.assertIsNone(result)

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    def test_github_api_failure_returns_none(self, mock_get_boilerplate):
        """When get_advisory_boilerplate raises an unexpected error, return None."""
        mock_get_boilerplate.side_effect = Exception("GitHub API failure")

        pipeline = self._make_pipeline()
        result = pipeline._load_release_notes_template(kind="extras")

        self.assertIsNone(result)

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    @patch.object(ReleaseFromFbcPipeline, "get_file_from_branch")
    def test_missing_major_minor_in_group_yml_returns_none(self, mock_get_file, mock_get_boilerplate):
        """When group.yml has no MAJOR/MINOR in vars section, return None."""
        mock_get_boilerplate.return_value = {
            "synopsis": "Synopsis",
            "topic": "Topic",
            "description": "Description",
            "solution": "Solution",
        }
        mock_get_file.return_value = b"""
product: logging
"""

        pipeline = self._make_pipeline()
        result = pipeline._load_release_notes_template(kind="extras")

        self.assertIsNone(result)

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    @patch.object(ReleaseFromFbcPipeline, "get_file_from_branch")
    def test_assembly_version_parsing_two_components(self, mock_get_file, mock_get_boilerplate):
        """Assembly with only major.minor (no patch) defaults patch to '0'."""
        mock_get_boilerplate.return_value = {
            "synopsis": "Version {MAJOR}.{MINOR}.{PATCH}",
            "topic": "Topic",
            "description": "Description",
            "solution": "Solution",
        }
        mock_get_file.return_value = b"""
vars:
  MAJOR: 4
  MINOR: 22
"""

        pipeline = self._make_pipeline(assembly="4.22")
        result = pipeline._load_release_notes_template(kind="extras")

        self.assertIsNotNone(result)
        self.assertEqual(result["synopsis"], "Version 4.22.0")

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    @patch.object(ReleaseFromFbcPipeline, "get_file_from_branch")
    def test_unresolved_placeholders_left_as_is(self, mock_get_file, mock_get_boilerplate):
        """SafeFormatter leaves unrecognized placeholders (like {IMAGE_ADVISORY}) intact."""
        mock_get_boilerplate.return_value = {
            "synopsis": "OCP 4.{MINOR}.{PATCH} extras update",
            "topic": "Topic",
            "description": "See https://access.redhat.com/errata/{IMAGE_ADVISORY}",
            "solution": "Solution",
        }
        mock_get_file.return_value = b"""
vars:
  MAJOR: 4
  MINOR: 22
"""

        pipeline = self._make_pipeline()
        result = pipeline._load_release_notes_template(kind="extras")

        self.assertIsNotNone(result)
        self.assertEqual(result["synopsis"], "OCP 4.22.0 extras update")
        self.assertEqual(result["description"], "See https://access.redhat.com/errata/{IMAGE_ADVISORY}")

    # -- Layered product mode tests (kind=None, uses self.product as key) --

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    @patch.object(ReleaseFromFbcPipeline, "get_file_from_branch")
    def test_layered_product_template_with_product_vars(self, mock_get_file, mock_get_boilerplate):
        """Layered product path uses self.product as key and PRODUCT_* placeholders."""
        mock_get_boilerplate.return_value = {
            "synopsis": "Logging for Red Hat OpenShift - {PRODUCT_MAJOR}.{PRODUCT_MINOR}.{PRODUCT_PATCH}",
            "topic": "Logging for Red Hat OpenShift - {PRODUCT_MAJOR}.{PRODUCT_MINOR}.{PRODUCT_PATCH}",
            "description": "Red Hat OpenShift Logging {PRODUCT_MAJOR}.{PRODUCT_MINOR}.{PRODUCT_PATCH} update",
            "solution": "For OCP {OCP_RELEASE_NOTES_VERSION} see ocp-{OCP_RELEASE_NOTES_VERSION_DASHED}-release-notes",
        }
        mock_get_file.return_value = b"""
OCP_RELEASE_NOTES_VERSION: "4.18"
"""

        pipeline = self._make_pipeline(group="logging-6.2", assembly="6.2.1")
        pipeline.product = "openshift-logging"
        result = pipeline._load_release_notes_template()

        self.assertIsNotNone(result)
        self.assertEqual(result["synopsis"], "Logging for Red Hat OpenShift - 6.2.1")
        self.assertEqual(result["topic"], "Logging for Red Hat OpenShift - 6.2.1")
        self.assertEqual(result["description"], "Red Hat OpenShift Logging 6.2.1 update")
        self.assertEqual(result["solution"], "For OCP 4.18 see ocp-4-18-release-notes")

        mock_get_boilerplate.assert_called_once_with(
            runtime=pipeline,
            et_data={},
            art_advisory_key="openshift-logging",
            errata_type="RHBA",
        )
        mock_get_file.assert_called_once_with("logging-6.2", "group.yml")

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    @patch.object(ReleaseFromFbcPipeline, "get_file_from_branch")
    def test_layered_product_template_uses_requested_advisory_type(self, mock_get_file, mock_get_boilerplate):
        mock_get_boilerplate.return_value = {
            "synopsis": "ACM {PRODUCT_MAJOR}.{PRODUCT_MINOR}.{PRODUCT_PATCH}",
            "topic": "ACM security fixes",
            "description": "ACM update",
            "solution": "Apply the update",
        }
        mock_get_file.return_value = b"OCP_RELEASE_NOTES_VERSION: \"4.18\"\n"

        pipeline = self._make_pipeline(group="acm-5.0", assembly="5.0.0")
        pipeline.product = "rhacm2"
        result = pipeline._load_release_notes_template(errata_type="RHSA")

        self.assertIsNotNone(result)
        self.assertEqual(result["synopsis"], "ACM 5.0.0")
        mock_get_boilerplate.assert_called_once_with(
            runtime=pipeline,
            et_data={},
            art_advisory_key="rhacm2",
            errata_type="RHSA",
        )

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    @patch.object(ReleaseFromFbcPipeline, "get_file_from_branch")
    def test_layered_product_uses_group_vars_without_ocp_release_notes_version(
        self, mock_get_file, mock_get_boilerplate
    ):
        """Layered product templates can use group vars without an OCP release notes version."""
        mock_get_boilerplate.return_value = {
            "synopsis": "OpenTelemetry {CPE_VERSION}.{PRODUCT_PATCH}",
            "topic": "Topic",
            "description": "Operator {PRODUCT_MAJOR}.{PRODUCT_MINOR}.{PRODUCT_PATCH}",
            "solution": "CPE {CPE_VERSION}",
        }
        mock_get_file.return_value = b"""
vars:
  CPE_VERSION: "3.11"
"""

        pipeline = self._make_pipeline(group="rhosdt-0.158", assembly="0.158.0")
        pipeline.product = "openshift-opentelemetry-operator"
        result = pipeline._load_release_notes_template()

        self.assertEqual(result["synopsis"], "OpenTelemetry 3.11.0")
        self.assertEqual(result["description"], "Operator 0.158.0")
        self.assertEqual(result["solution"], "CPE 3.11")

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    @patch.object(ReleaseFromFbcPipeline, "get_file_from_branch")
    def test_layered_product_skips_template_when_required_ocp_version_is_missing(
        self, mock_get_file, mock_get_boilerplate
    ):
        """A template requiring unavailable OCP release-note placeholders is skipped."""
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

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    def test_layered_product_no_template_key_returns_none(self, mock_get_boilerplate):
        """Layered product whose product name has no template key returns None."""
        mock_get_boilerplate.side_effect = ValueError("Boilerplate mta not found")

        pipeline = self._make_pipeline(group="mta-7.2", assembly="7.2.0")
        pipeline.product = "mta"
        result = pipeline._load_release_notes_template()

        self.assertIsNone(result)

    @patch("pyartcd.pipelines.release_from_fbc.get_advisory_boilerplate")
    @patch.object(ReleaseFromFbcPipeline, "get_file_from_branch")
    def test_layered_product_assembly_two_components(self, mock_get_file, mock_get_boilerplate):
        """Layered product with major.minor assembly (no patch) uses empty string for PRODUCT_PATCH."""
        mock_get_boilerplate.return_value = {
            "synopsis": "Version {PRODUCT_MAJOR}.{PRODUCT_MINOR}.{PRODUCT_PATCH}",
            "topic": "Topic",
            "description": "Description",
            "solution": "Solution for {OCP_RELEASE_NOTES_VERSION}",
        }
        mock_get_file.return_value = b"""
OCP_RELEASE_NOTES_VERSION: "4.21"
"""

        pipeline = self._make_pipeline(group="logging-6.5", assembly="6.5")
        pipeline.product = "openshift-logging"
        result = pipeline._load_release_notes_template()

        self.assertIsNotNone(result)
        self.assertEqual(result["synopsis"], "Version 6.5.")
        self.assertEqual(result["solution"], "Solution for 4.21")


class TestRunWithTemplate(unittest.TestCase):
    def _make_pipeline(self, group="logging-6.5", assembly="6.5.0", jira_bugs=None):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}
        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group=group,
            assembly=assembly,
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            jira_bugs=jira_bugs,
        )
        pipeline.product = "openshift-logging"
        return pipeline

    @patch.object(ReleaseFromFbcPipeline, "_load_release_notes_template")
    def test_template_applied_when_no_jira_bugs(self, mock_load_template):
        pipeline = self._make_pipeline()
        mock_load_template.return_value = {
            "synopsis": "Logging 6.5.0",
            "topic": "Logging 6.5.0 topic",
            "description": "Logging 6.5.0 description",
            "solution": "Logging 6.5.0 solution",
        }

        release_notes = None
        template = pipeline._load_release_notes_template()
        if template:
            if release_notes is None:
                release_notes = ReleaseNotes(type="RHBA")
            release_notes.synopsis = template["synopsis"]
            release_notes.topic = template["topic"]
            release_notes.description = template["description"]
            release_notes.solution = template["solution"]

        self.assertIsNotNone(release_notes)
        self.assertEqual(release_notes.type, "RHBA")
        self.assertEqual(release_notes.synopsis, "Logging 6.5.0")
        self.assertEqual(release_notes.topic, "Logging 6.5.0 topic")

    @patch.object(ReleaseFromFbcPipeline, "_load_release_notes_template")
    def test_template_preserves_jira_fields(self, mock_load_template):
        pipeline = self._make_pipeline(jira_bugs=["LOG-1234"])
        mock_load_template.return_value = {
            "synopsis": "Logging 6.5.0",
            "topic": "Logging 6.5.0 topic",
            "description": "Logging 6.5.0 description",
            "solution": "Logging 6.5.0 solution",
        }

        release_notes = ReleaseNotes(
            type="RHSA",
            issues=Issues(fixed=[Issue(id="LOG-1234", source="redhat.atlassian.net")]),
        )

        template = pipeline._load_release_notes_template()
        if template:
            release_notes.synopsis = template["synopsis"]
            release_notes.topic = template["topic"]
            release_notes.description = template["description"]
            release_notes.solution = template["solution"]

        self.assertEqual(release_notes.type, "RHSA")
        self.assertEqual(release_notes.synopsis, "Logging 6.5.0")
        self.assertEqual(len(release_notes.issues.fixed), 1)
        self.assertEqual(release_notes.issues.fixed[0].id, "LOG-1234")

    @patch.object(ReleaseFromFbcPipeline, "_load_release_notes_template")
    def test_no_template_no_bugs_returns_none(self, mock_load_template):
        pipeline = self._make_pipeline()
        mock_load_template.return_value = None

        release_notes = None
        template = pipeline._load_release_notes_template()
        if template:
            if release_notes is None:
                release_notes = ReleaseNotes(type="RHBA")

        self.assertIsNone(release_notes)


class TestOcpOptionalMode(unittest.TestCase):
    """Tests for OCP optional-operator mode (--ocp-optional)."""

    def setUp(self):
        self.enterContext(
            patch.object(
                ReleaseFromFbcPipeline,
                '_prepare_assembly',
                new_callable=AsyncMock,
                side_effect=lambda images, fbcs: images,
            )
        )
        # These tests isolate MR/build orchestration; validator integration is covered separately.
        self.enterContext(
            patch("pyartcd.pipelines.release_from_fbc.validate_snapshot_against_rpa", new_callable=AsyncMock)
        )

    def _make_pipeline(
        self, ocp_optional=False, exclude_nvr_components=None, group="openshift-4.22", assembly="4.22.0"
    ):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group=group,
            assembly=assembly,
            fbc_pullspecs=["quay.io/test/fbc:latest" if ocp_optional else "quay.io/test/fbc@sha256:" + "a" * 64],
            create_mr=False,
            ocp_optional=ocp_optional,
            exclude_nvr_components=exclude_nvr_components,
        )
        pipeline.product = "ocp"
        pipeline._load_ignore_patch_version_from_group_config = AsyncMock(return_value=False)
        return pipeline

    def test_ocp_optional_flag_stored(self):
        pipeline = self._make_pipeline(ocp_optional=True)
        self.assertTrue(pipeline.ocp_optional)

    def test_ocp_optional_default_false(self):
        pipeline = self._make_pipeline()
        self.assertFalse(pipeline.ocp_optional)

    @patch('pyartcd.pipelines.release_from_fbc._validate_fbc_related_images', new_callable=AsyncMock)
    def test_ocp_optional_uses_unscoped_related_image_extraction(self, mock_validate):
        """--ocp-optional must not use version-scoped bundle matching."""
        mock_validate.return_value = ["sriov-network-operator-container-4.22.0-1"]
        pipeline = self._make_pipeline(ocp_optional=True, assembly="4.22.0")

        result = asyncio.run(pipeline.validate_fbc_related_images(pipeline.fbc_pullspecs))

        self.assertEqual(result, ["sriov-network-operator-container-4.22.0-1"])
        mock_validate.assert_awaited_once()
        _, kwargs = mock_validate.await_args
        self.assertFalse(kwargs.get('version_scoped', True))
        self.assertIsNone(kwargs.get('assembly'))

    @patch('pyartcd.pipelines.release_from_fbc._validate_fbc_related_images', new_callable=AsyncMock)
    @patch.object(ReleaseFromFbcPipeline, '_load_component_doozer_keys', new_callable=AsyncMock)
    def test_lp_mode_uses_version_scoped_related_image_extraction(self, mock_load, mock_validate):
        mock_validate.return_value = ["op-container-6.4.1-1"]
        pipeline = self._make_pipeline(ocp_optional=False, group="logging-6.4", assembly="6.4.1")
        pipeline.product = "logging"

        result = asyncio.run(pipeline.validate_fbc_related_images(pipeline.fbc_pullspecs))

        self.assertEqual(result, ["op-container-6.4.1-1"])
        mock_validate.assert_awaited_once()
        _, kwargs = mock_validate.await_args
        self.assertTrue(kwargs.get('version_scoped', False))
        self.assertEqual(kwargs.get('assembly'), "6.4.1")

    def test_exclude_nvr_components_stored_as_set(self):
        pipeline = self._make_pipeline(
            ocp_optional=True,
            exclude_nvr_components=["kube-rbac-proxy-container", "other-container"],
        )
        self.assertEqual(pipeline.excluded_components, {"kube-rbac-proxy-container", "other-container"})

    def test_exclude_nvr_components_default_empty_set(self):
        pipeline = self._make_pipeline(ocp_optional=True)
        self.assertEqual(pipeline.excluded_components, set())

    # -- categorize_nvrs tests --

    def test_categorize_ocp_optional_all_included(self):
        """In OCP optional mode, all non-FBC images (including bundles and payload deps) go to extras."""
        pipeline = self._make_pipeline(ocp_optional=True)
        nvrs = [
            "ose-metallb-operator-container-v4.22.0-202605281227.el9",
            "ose-metallb-container-v4.22.0-202605281227.el9",
            "ose-frr-container-v4.22.0-202605281227.el9",
            "kube-rbac-proxy-container-v4.22.0-202605281227.el9",
            "ose-metallb-operator-bundle-container-v4.22.0.202605281227.el9-1",
            "ose-metallb-operator-fbc-4.22.0-20260528170921",
        ]
        result = pipeline.categorize_nvrs(nvrs)

        self.assertEqual(
            result["extras"],
            [
                "ose-metallb-operator-container-v4.22.0-202605281227.el9",
                "ose-metallb-container-v4.22.0-202605281227.el9",
                "ose-frr-container-v4.22.0-202605281227.el9",
                "kube-rbac-proxy-container-v4.22.0-202605281227.el9",
                "ose-metallb-operator-bundle-container-v4.22.0.202605281227.el9-1",
            ],
        )
        self.assertNotIn("metadata", result)
        self.assertEqual(
            result["fbc"],
            [
                "ose-metallb-operator-fbc-4.22.0-20260528170921",
            ],
        )
        self.assertEqual(result["external"], [])

    def test_categorize_ocp_optional_with_exclusion(self):
        """Explicitly excluded components go to external."""
        pipeline = self._make_pipeline(
            ocp_optional=True,
            exclude_nvr_components=["kube-rbac-proxy-container"],
        )
        nvrs = [
            "ose-metallb-operator-container-v4.22.0-202605281227.el9",
            "kube-rbac-proxy-container-v4.22.0-202605281227.el9",
            "ose-metallb-operator-fbc-4.22.0-20260528170921",
        ]
        result = pipeline.categorize_nvrs(nvrs)

        self.assertEqual(
            result["extras"],
            [
                "ose-metallb-operator-container-v4.22.0-202605281227.el9",
            ],
        )
        self.assertEqual(
            result["external"],
            [
                "kube-rbac-proxy-container-v4.22.0-202605281227.el9",
            ],
        )
        self.assertEqual(
            result["fbc"],
            [
                "ose-metallb-operator-fbc-4.22.0-20260528170921",
            ],
        )

    def test_categorize_default_mode_unchanged(self):
        """Default (non-OCP-optional) mode still uses image/fbc/external."""
        pipeline = self._make_pipeline(ocp_optional=False)
        pipeline._group_components = {'ose-metallb-operator-container'}
        nvrs = [
            "ose-metallb-operator-container-v4.22.0-202605281227.el9",
            "ose-metallb-operator-fbc-4.22.0-20260528170921",
        ]
        result = pipeline.categorize_nvrs(nvrs)

        self.assertIn("image", result)
        self.assertIn("fbc", result)
        self.assertNotIn("extras", result)
        self.assertNotIn("metadata", result)

    def test_categorize_bundles_go_to_extras(self):
        """Bundle NVRs go to extras alongside all other non-FBC images."""
        pipeline = self._make_pipeline(ocp_optional=True)
        nvrs = [
            "ose-metallb-operator-bundle-container-v4.22.0.202605281227.el9-1",
            "some-other-bundle-thing-container-v1.0.0-1.el9",
        ]
        result = pipeline.categorize_nvrs(nvrs)
        self.assertNotIn("metadata", result)
        self.assertEqual(len(result["extras"]), 2)

    # -- run() integration tests --

    def test_mismatched_layered_product_group_and_assembly_fail_before_setup(self):
        """Reject the observed Logging mismatch before repository or FBC work."""
        pipeline = self._make_pipeline(ocp_optional=False, group="logging-6.2", assembly="6.5.13")
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline.setup_shipment_repo = AsyncMock()
        pipeline.validate_fbc_related_images = AsyncMock()

        with self.assertRaisesRegex(ValueError, "Assembly '6.5.13' does not belong to group 'logging-6.2'"):
            asyncio.run(pipeline.run())

        pipeline.check_env_vars.assert_not_called()
        pipeline.setup_working_dir.assert_not_called()
        pipeline.setup_shipment_repo.assert_not_awaited()
        pipeline.validate_fbc_related_images.assert_not_awaited()

    @patch('pyartcd.pipelines.release_from_fbc.load_group_config', new_callable=AsyncMock)
    def test_mismatched_layered_product_fbc_fails_before_snapshot(self, load_config):
        """Reject an FBC from another assembly before extracting related images."""
        load_config.return_value = {'product': 'openshift-logging', 'version': '6.2.13'}
        pipeline = self._make_pipeline(ocp_optional=False, group="logging-6.2", assembly="6.2.13")
        pipeline.create_mr = False
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline.validate_fbc_related_images = AsyncMock(return_value=["external-container-v4.18.0-1"])
        pipeline.extract_fbc_nvr = MagicMock(return_value="cluster-logging-operator-fbc-6.2.12-20260910151430.ocp4.16")
        pipeline.create_snapshot = AsyncMock()

        with self.assertRaisesRegex(ValueError, "FBC NVRs do not match assembly '6.2.13'"):
            asyncio.run(pipeline.run())

        pipeline.validate_fbc_related_images.assert_not_awaited()
        pipeline.create_snapshot.assert_not_awaited()

    @parameterized.expand([('nvr',), ('timestamp',)])
    @patch('pyartcd.pipelines.release_from_fbc.load_group_config', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.release_from_fbc._validate_fbc_related_images', new_callable=AsyncMock)
    @patch('pyartcd.pipelines.release_from_fbc.validate_layered_product_fbc_nvrs')
    def test_auto_version_releases_using_recorded_bundles(self, policy, validate_nvrs, validate_related, load_config):
        load_config.return_value = {'product': 'rhacm2', 'version': 'auto', 'image_build_ordering': policy}
        validate_related.return_value = []
        pullspecs = ['quay.io/test/fbc@sha256:' + digit * 64 for digit in ('a', 'b')]
        refreshed = ['quay.io/test/fbc@sha256:' + digit * 64 for digit in ('c', 'd')]
        for refresh in (False, True):
            with self.subTest(refresh=refresh):
                validate_related.reset_mock()
                pipeline = self._make_pipeline(group='acm-5.0', assembly='5.0.1')
                pipeline.fbc_pullspecs = pullspecs
                pipeline.refresh_fbcs = refresh
                pipeline.check_env_vars = MagicMock()
                pipeline.setup_working_dir = MagicMock()
                pipeline._load_component_doozer_keys = AsyncMock()
                pipeline.extract_fbc_nvr = MagicMock(
                    side_effect=[
                        'multiclusterhub-operator-fbc-5.0.0-1.ocp4.22',
                        'multiclusterhub-operator-fbc-5.0.0-1.ocp5.0',
                        'multiclusterhub-operator-fbc-5.0.0-2.ocp4.22',
                        'multiclusterhub-operator-fbc-5.0.0-2.ocp5.0',
                    ]
                )
                pipeline._refresh_fbc_pullspecs = AsyncMock(return_value=refreshed)
                pipeline.create_snapshot = AsyncMock(return_value=_make_snapshot(app='acm-5-0'))
                pipeline._load_release_notes_template = MagicMock(return_value=None)
                pipeline.write_shipment_files_locally = AsyncMock()

                asyncio.run(pipeline.run())

                pipeline._load_ignore_patch_version_from_group_config.assert_not_awaited()
                self.assertEqual(
                    [call.args[0] for call in validate_related.await_args_list],
                    [pullspecs, refreshed] if refresh else [pullspecs],
                )
                for call in validate_related.await_args_list:
                    self.assertTrue(call.kwargs['ignore_patch_version'])
                    self.assertTrue(call.kwargs['version_scoped'])
                    self.assertEqual(call.kwargs['assembly'], '5.0.1')
                shipments = pipeline.write_shipment_files_locally.await_args.args[0]
                self.assertEqual(set(shipments), {'fbc01', 'fbc02'})
                self.assertTrue(all(config.shipment.metadata.assembly == '5.0.1' for config in shipments.values()))
        validate_nvrs.assert_not_called()

    def test_patch_mismatched_fbc_is_accepted_when_group_flag_is_true(self):
        """The group flag lets a same-train FBC reach related-image validation."""
        pipeline = self._make_pipeline(ocp_optional=False, group="logging-6.2", assembly="6.2.13")
        pipeline.create_mr = False
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="openshift-logging")
        pipeline._load_ignore_patch_version_from_group_config = AsyncMock(return_value=True)
        pipeline.validate_fbc_related_images = AsyncMock(side_effect=RuntimeError("reached related-image validation"))
        pipeline.extract_fbc_nvr = MagicMock(return_value="cluster-logging-operator-fbc-6.2.12-20260910151430.ocp4.16")
        pipeline.create_snapshot = AsyncMock()

        with self.assertRaisesRegex(RuntimeError, "reached related-image validation"):
            asyncio.run(pipeline.run())

        pipeline._load_ignore_patch_version_from_group_config.assert_awaited_once()
        self.assertTrue(pipeline._ignore_patch_version)
        pipeline.validate_fbc_related_images.assert_awaited_once()
        pipeline.create_snapshot.assert_not_awaited()

    def test_missing_layered_product_fbc_nvr_fails_before_snapshot(self):
        """Reject a supplied LP FBC whose NVR cannot be determined."""
        pipeline = self._make_pipeline(ocp_optional=False, group="logging-6.2", assembly="6.2.13")
        pipeline.create_mr = False
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="openshift-logging")
        pipeline.validate_fbc_related_images = AsyncMock(return_value=[])
        pipeline.extract_fbc_nvr = MagicMock(return_value=None)
        pipeline.create_snapshot = AsyncMock()

        with self.assertRaisesRegex(ValueError, "Cannot determine the FBC NVR"):
            asyncio.run(pipeline.run())

        pipeline.validate_fbc_related_images.assert_not_awaited()
        pipeline.create_snapshot.assert_not_awaited()

    @patch('pyartcd.pipelines.release_from_fbc.validate_shipment_mr_for_operation', new_callable=AsyncMock)
    def test_active_stage_blocks_before_fbc_processing(self, mock_validate):
        """Reject unsafe layered-product reuse before processing release inputs."""
        mock_validate.side_effect = ShipmentMRActiveStageError("stage pipeline is running")
        pipeline = self._make_pipeline(ocp_optional=False, group="oadp-1.5", assembly="1.5.8")
        pipeline.create_mr = True
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline.setup_shipment_repo = AsyncMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="oadp")
        pipeline._load_layered_product_shipment_mr = MagicMock(
            return_value="https://gitlab.example/project/-/merge_requests/42"
        )
        pipeline.validate_fbc_related_images = AsyncMock()
        pipeline.__dict__['_gitlab'] = MagicMock()

        with self.assertRaisesRegex(ShipmentMRActiveStageError, "stage pipeline is running"):
            asyncio.run(pipeline.run())

        pipeline.validate_fbc_related_images.assert_not_awaited()

    @patch('pyartcd.pipelines.release_from_fbc.validate_shipment_mr_for_operation', new_callable=AsyncMock)
    def test_normal_run_refuses_test_marked_mr_before_fbc_processing(self, mock_validate):
        """Require an explicit operator decision before a test MR can become releasable."""
        test_mr = MagicMock(
            state='opened',
            title='Draft: Test: Shipment for oadp 1.5.8',
            description=f'{_TEST_MR_DESCRIPTION_MARKER}\nDo not release',
        )
        mock_validate.return_value = (test_mr, MagicMock(active_stage=(), prod_attempts=()))
        pipeline = self._make_pipeline(ocp_optional=False, group="oadp-1.5", assembly="1.5.8")
        pipeline.create_mr = True
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline.setup_shipment_repo = AsyncMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="oadp")
        pipeline._load_layered_product_shipment_mr = MagicMock(
            return_value="https://gitlab.example/project/-/merge_requests/42"
        )
        pipeline.validate_fbc_related_images = AsyncMock()
        pipeline.__dict__['_gitlab'] = MagicMock()

        with self.assertRaisesRegex(ShipmentMRValidationError, "marked for testing"):
            asyncio.run(pipeline.run())

        pipeline.validate_fbc_related_images.assert_not_awaited()

    @patch('pyartcd.pipelines.release_from_fbc.validate_shipment_mr_for_operation', new_callable=AsyncMock)
    def test_test_mode_creates_isolated_mr_without_release_asset_updates(self, mock_validate):
        """Create a new draft test MR without reading or updating release state."""
        pipeline = self._make_pipeline(ocp_optional=False, group="oadp-1.5", assembly="1.5.8")
        pipeline.create_mr = True
        pipeline.test_mode = True
        pipeline.release_jira = "OADP-1234"
        pipeline.fbc_pullspecs = []
        pipeline.extra_image_nvrs = ["oadp-container-v1.5.8-1.el9"]
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline.setup_shipment_repo = AsyncMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="oadp")
        pipeline._load_layered_product_shipment_mr = MagicMock()
        pipeline.create_snapshot = AsyncMock(return_value=_make_snapshot(app="oadp-1-5"))
        pipeline.create_shipment_config = MagicMock(return_value=MagicMock())
        pipeline._load_release_notes_template = MagicMock(return_value=None)
        pipeline.create_shipment_mr = AsyncMock(return_value="https://gitlab.example/project/-/merge_requests/43")
        pipeline._update_layered_product_shipment_mr = AsyncMock()
        pipeline.set_shipment_mr_ready = AsyncMock()

        with patch('pyartcd.pipelines.release_from_fbc.is_nvr_embargoed', return_value=False):
            asyncio.run(pipeline.run())

        pipeline._load_layered_product_shipment_mr.assert_not_called()
        mock_validate.assert_not_awaited()
        pipeline.create_shipment_mr.assert_awaited_once()
        pipeline._update_layered_product_shipment_mr.assert_not_awaited()
        pipeline.runtime.new_jira_client.assert_not_called()

    @patch('pyartcd.pipelines.release_from_fbc.validate_shipment_mr_for_operation', new_callable=AsyncMock)
    def test_refresh_failure_leaves_reused_mr_unchanged(self, mock_validate):
        """A refresh failure should occur before snapshots or shipment MR mutations."""
        existing_mr = MagicMock(state='opened', title='Shipment for oadp 1.5.8', description='')
        mock_validate.return_value = (existing_mr, MagicMock(active_stage=(), prod_attempts=()))
        pipeline = self._make_pipeline(ocp_optional=False, group="oadp-1.5", assembly="1.5.8")
        pipeline.create_mr = True
        pipeline.refresh_fbcs = True
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline.setup_shipment_repo = AsyncMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="oadp")
        pipeline._load_layered_product_shipment_mr = MagicMock(
            return_value="https://gitlab.example/project/-/merge_requests/42"
        )
        pipeline.extract_fbc_nvr = MagicMock(return_value="oadp-operator-fbc-1.5.8-1.ocp4.20")
        pipeline._load_ignore_patch_version_from_group_config = AsyncMock(return_value=False)
        pipeline.validate_fbc_related_images = AsyncMock(return_value=["oadp-operator-container-1.5.8-1"])
        pipeline._refresh_fbc_pullspecs = AsyncMock(side_effect=RuntimeError("target build failed"))
        pipeline.create_snapshot = AsyncMock()
        pipeline.create_shipment_mr = AsyncMock()
        pipeline.set_shipment_mr_ready = AsyncMock()
        pipeline.__dict__['_gitlab'] = MagicMock()

        with self.assertRaisesRegex(RuntimeError, "target build failed"):
            asyncio.run(pipeline.run())

        pipeline.create_snapshot.assert_not_awaited()
        pipeline.create_shipment_mr.assert_not_awaited()
        pipeline.set_shipment_mr_ready.assert_not_awaited()
        existing_mr.save.assert_not_called()

    @patch('pyartcd.pipelines.release_from_fbc.validate_shipment_mr_for_operation', new_callable=AsyncMock)
    def test_refreshed_fbc_validation_failure_leaves_reused_mr_unchanged(self, mock_validate):
        """Refreshed FBC validation should fail before snapshots or shipment MR mutations."""
        existing_mr = MagicMock(state='opened', title='Shipment for oadp 1.5.8', description='')
        mock_validate.return_value = (existing_mr, MagicMock(active_stage=(), prod_attempts=()))
        pipeline = self._make_pipeline(ocp_optional=False, group="oadp-1.5", assembly="1.5.8")
        pipeline.create_mr = True
        pipeline.refresh_fbcs = True
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline.setup_shipment_repo = AsyncMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="oadp")
        pipeline._load_layered_product_shipment_mr = MagicMock(
            return_value="https://gitlab.example/project/-/merge_requests/42"
        )
        pipeline.extract_fbc_nvr = MagicMock(
            side_effect=[
                "oadp-operator-fbc-1.5.8-1.ocp4.20",
                "oadp-operator-fbc-1.5.8-2.ocp4.20",
            ]
        )
        pipeline._load_ignore_patch_version_from_group_config = AsyncMock(return_value=True)
        pipeline.validate_fbc_related_images = AsyncMock(
            side_effect=[
                ["oadp-operator-container-1.5.8-1"],
                RuntimeError("replacement related-image validation failed"),
            ]
        )
        pipeline._refresh_fbc_pullspecs = AsyncMock(return_value=["quay.io/test/fbc@sha256:" + "b" * 64])
        pipeline.create_snapshot = AsyncMock()
        pipeline.create_shipment_mr = AsyncMock()
        pipeline.set_shipment_mr_ready = AsyncMock()
        pipeline.__dict__['_gitlab'] = MagicMock()

        with self.assertRaisesRegex(RuntimeError, "replacement related-image validation failed"):
            asyncio.run(pipeline.run())

        pipeline._load_ignore_patch_version_from_group_config.assert_awaited_once()
        self.assertTrue(pipeline._ignore_patch_version)
        self.assertEqual(pipeline.validate_fbc_related_images.await_count, 2)
        pipeline.create_snapshot.assert_not_awaited()
        pipeline.create_shipment_mr.assert_not_awaited()
        pipeline.set_shipment_mr_ready.assert_not_awaited()
        existing_mr.save.assert_not_called()

    @patch('pyartcd.pipelines.release_from_fbc.validate_shipment_mr_for_operation', new_callable=AsyncMock)
    def test_force_closes_open_previous_mr_before_replacement(self, mock_validate):
        """Close an open stage-only MR before direct release creates its replacement."""
        previous_mr = MagicMock(
            state='opened',
            title='Shipment for oadp 1.5.8',
            labels=['stage-release-success', 'reviewed'],
        )
        ci_state = MagicMock(active_stage=('stage pipeline is running',), prod_attempts=())
        mock_validate.return_value = (previous_mr, ci_state)
        pipeline = self._make_pipeline(ocp_optional=False, group="oadp-1.5", assembly="1.5.8")
        pipeline.create_mr = True
        pipeline.force = True
        pipeline.job_url = "https://jenkins.example.com/job/release-from-fbc/24/"
        pipeline.fbc_pullspecs = []
        pipeline.extra_image_nvrs = ["oadp-container-v1.5.8-1.el9"]
        pipeline._configured_shipment_mr_url = "https://gitlab.example/project/-/merge_requests/42"
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline.setup_shipment_repo = AsyncMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="oadp")
        pipeline._load_layered_product_shipment_mr = MagicMock(
            return_value="https://gitlab.example/project/-/merge_requests/42"
        )
        pipeline.create_snapshot = AsyncMock(return_value=_make_snapshot(app="oadp-1-5"))
        pipeline.create_shipment_config = MagicMock(return_value=MagicMock())
        pipeline._load_release_notes_template = MagicMock(return_value=None)
        pipeline._verify_layered_product_shipment_mr = AsyncMock()
        operation_order = []
        pipeline.create_shipment_mr = AsyncMock(
            side_effect=lambda *_, **__: (
                operation_order.append('create') or "https://gitlab.example/project/-/merge_requests/43"
            )
        )
        pipeline._update_layered_product_shipment_mr = AsyncMock(
            side_effect=lambda _: operation_order.append('pointer')
        )
        pipeline.set_shipment_mr_ready = AsyncMock()
        pipeline.__dict__['_gitlab'] = MagicMock()
        previous_mr.save.side_effect = lambda: operation_order.append('close')
        pipeline._gitlab.add_mr_comment.side_effect = lambda *_: operation_order.append('comment')

        with patch('pyartcd.pipelines.release_from_fbc.is_nvr_embargoed', return_value=False):
            asyncio.run(pipeline.run())

        self.assertEqual(previous_mr.title, 'Shipment for oadp 1.5.8')
        self.assertEqual(previous_mr.labels, ['stage-release-success', 'reviewed'])
        self.assertEqual(previous_mr.state_event, 'close')
        previous_mr.save.assert_called_once_with()
        self.assertEqual(mock_validate.await_count, 3)
        pipeline.create_shipment_mr.assert_awaited_once()
        pipeline._update_layered_product_shipment_mr.assert_awaited_once_with(
            "https://gitlab.example/project/-/merge_requests/43"
        )
        self.assertEqual(operation_order, ['close', 'create', 'pointer', 'comment'])
        comment_url, comment_body = pipeline._gitlab.add_mr_comment.call_args.args
        self.assertEqual(comment_url, "https://gitlab.example/project/-/merge_requests/42")
        self.assertIn("merge_requests/43", comment_body)
        self.assertIn("release-from-fbc run", comment_body)

    def test_extra_image_nvrs_merged_into_extras_key(self):
        """In OCP optional mode, extra_image_nvrs should merge into 'extras', not 'image'."""
        pipeline = self._make_pipeline(ocp_optional=True)
        pipeline.extra_image_nvrs = ["extra-operator-container-v4.22.0-1.el9.p2"]
        pipeline.fbc_pullspecs = []
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="ocp")
        pipeline._load_release_notes_template = MagicMock(return_value=None)
        pipeline.create_snapshot = AsyncMock(return_value=_make_snapshot(app="openshift-4-22"))
        pipeline.create_shipment_config = MagicMock(return_value=MagicMock())
        pipeline.write_shipment_files_locally = AsyncMock()

        asyncio.run(pipeline.run())

        snapshot_call_args = pipeline.create_snapshot.call_args[0][0]
        self.assertIn("extra-operator-container-v4.22.0-1.el9.p2", snapshot_call_args)

        config_call_args = pipeline.create_shipment_config.call_args
        self.assertEqual(config_call_args[0][0], "extras")

    # -- create_shipment_config tests --

    def test_create_shipment_config_extras_with_release_notes(self):
        """extras kind should include release notes when provided."""
        pipeline = self._make_pipeline(ocp_optional=True)
        snapshot = _make_snapshot(app="openshift-4-22")
        release_notes = ReleaseNotes(type="RHBA", synopsis="test")
        config = pipeline.create_shipment_config("extras", snapshot, release_notes=release_notes)

        self.assertIsNotNone(config.shipment.data)
        self.assertEqual(config.shipment.data.releaseNotes.type, "RHBA")
        self.assertFalse(config.shipment.metadata.fbc)

    def test_create_shipment_config_extras_openshift_minimal_notes(self):
        """extras kind for openshift-* group gets minimal release notes automatically."""
        pipeline = self._make_pipeline(ocp_optional=True)
        snapshot = _make_snapshot(app="openshift-4-22")
        config = pipeline.create_shipment_config("extras", snapshot)

        self.assertIsNotNone(config.shipment.data)
        self.assertEqual(config.shipment.data.releaseNotes.type, "RHBA")
        self.assertIn("extras", config.shipment.data.releaseNotes.synopsis)

    def test_create_shipment_config_extras_no_notes_for_non_openshift(self):
        """OCP optional mode does not add LP assembly tags or release notes."""
        pipeline = self._make_pipeline(ocp_optional=True, group="oadp-1.4", assembly="1.4.5")
        pipeline.product = "oadp"
        snapshot = _make_snapshot(app="oadp-1-4")
        config = pipeline.create_shipment_config("extras", snapshot)

        self.assertIsNone(config.shipment.data)
        self.assertFalse(config.shipment.metadata.fbc)

    def test_create_shipment_config_fbc_still_works(self):
        """fbc kind in OCP optional mode should still set fbc=True and no data."""
        pipeline = self._make_pipeline(ocp_optional=True)
        snapshot = _make_snapshot(app="fbc-openshift-4-22")
        config = pipeline.create_shipment_config("fbc", snapshot)

        self.assertTrue(config.shipment.metadata.fbc)
        self.assertIsNone(config.shipment.data)

    # -- _get_main_ocp_shipment_url tests --

    def test_get_main_ocp_shipment_url_found(self):
        """Should return URL when releases.yml has shipment.url for the assembly."""
        pipeline = self._make_pipeline(ocp_optional=True, assembly="rc.5")
        releases_yml = {
            "releases": {
                "rc.5": {
                    "assembly": {
                        "group": {
                            "shipment": {
                                "url": "https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data/-/merge_requests/549"
                            }
                        }
                    }
                }
            }
        }
        import yaml as stdlib_yaml

        pipeline.get_file_from_branch = MagicMock(return_value=stdlib_yaml.dump(releases_yml).encode())
        result = pipeline._get_main_ocp_shipment_url()
        self.assertEqual(
            result,
            "https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data/-/merge_requests/549",
        )

    def test_get_main_ocp_shipment_url_found_override_suffix(self):
        """Should return URL when releases.yml uses 'shipment!' override marker."""
        pipeline = self._make_pipeline(ocp_optional=True, assembly="4.22.0")
        releases_yml = {
            "releases": {
                "4.22.0": {
                    "assembly": {
                        "group": {
                            "shipment!": {
                                "url": "https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data/-/merge_requests/562"
                            }
                        }
                    }
                }
            }
        }
        import yaml as stdlib_yaml

        pipeline.get_file_from_branch = MagicMock(return_value=stdlib_yaml.dump(releases_yml).encode())
        result = pipeline._get_main_ocp_shipment_url()
        self.assertEqual(
            result,
            "https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data/-/merge_requests/562",
        )

    def test_get_main_ocp_shipment_url_missing(self):
        """Should return None when assembly exists but has no shipment URL."""
        pipeline = self._make_pipeline(ocp_optional=True, assembly="rc.5")
        releases_yml = {"releases": {"rc.5": {"assembly": {"group": {"release_jira": "ART-12345"}}}}}
        import yaml as stdlib_yaml

        pipeline.get_file_from_branch = MagicMock(return_value=stdlib_yaml.dump(releases_yml).encode())
        result = pipeline._get_main_ocp_shipment_url()
        self.assertIsNone(result)

    def test_get_main_ocp_shipment_url_error(self):
        """Should return None and log warning on fetch failure."""
        pipeline = self._make_pipeline(ocp_optional=True)
        pipeline.get_file_from_branch = MagicMock(side_effect=ValueError("GitHub auth failed"))
        result = pipeline._get_main_ocp_shipment_url()
        self.assertIsNone(result)

    # -- MR dependency wiring in run() --

    def test_mr_dependency_set_in_ocp_optional_run(self):
        """run() should call _set_shipment_mr_dependency when ocp_optional and MR created."""
        pipeline = self._make_pipeline(ocp_optional=True)
        pipeline.create_mr = True
        pipeline.fbc_pullspecs = []
        pipeline.extra_image_nvrs = ["extra-op-container-v4.22.0-1.el9.p2"]
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline.setup_shipment_repo = AsyncMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="ocp")
        pipeline._load_release_notes_template = MagicMock(return_value=None)
        pipeline.create_snapshot = AsyncMock(return_value=_make_snapshot(app="openshift-4-22"))
        pipeline.create_shipment_config = MagicMock(return_value=MagicMock())
        pipeline.create_shipment_mr = AsyncMock(return_value="https://gitlab.example.com/g/p/-/merge_requests/100")
        pipeline.shipment_mr_url = "https://gitlab.example.com/g/p/-/merge_requests/100"
        pipeline._get_main_ocp_shipment_url = MagicMock(
            return_value="https://gitlab.example.com/g/p/-/merge_requests/50"
        )
        pipeline._set_shipment_mr_dependency = AsyncMock()
        pipeline.set_shipment_mr_ready = AsyncMock()

        asyncio.run(pipeline.run())

        pipeline._get_main_ocp_shipment_url.assert_called_once()
        pipeline._set_shipment_mr_dependency.assert_awaited_once_with(
            "https://gitlab.example.com/g/p/-/merge_requests/50"
        )

    def test_mr_dependency_not_set_for_default_mode(self):
        """run() should NOT call _set_shipment_mr_dependency in default (non-ocp-optional) mode."""
        pipeline = self._make_pipeline(ocp_optional=False, group="oadp-1.5", assembly="1.5.0")
        pipeline.product = "oadp"
        pipeline.create_mr = True
        pipeline.fbc_pullspecs = []
        pipeline.extra_image_nvrs = ["oadp-container-v1.5.0-1.el9.p2"]
        pipeline.check_env_vars = MagicMock()
        pipeline.setup_working_dir = MagicMock()
        pipeline.setup_shipment_repo = AsyncMock()
        pipeline._load_layered_product_shipment_mr = MagicMock(return_value=None)
        pipeline._update_layered_product_shipment_mr = AsyncMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="oadp")
        pipeline._load_release_notes_template = MagicMock(return_value=None)
        pipeline.create_snapshot = AsyncMock(return_value=_make_snapshot(app="oadp-1-5"))
        pipeline.create_shipment_config = MagicMock(return_value=MagicMock())
        pipeline.create_shipment_mr = AsyncMock(return_value="https://gitlab.example.com/g/p/-/merge_requests/200")
        pipeline.shipment_mr_url = "https://gitlab.example.com/g/p/-/merge_requests/200"
        pipeline._get_main_ocp_shipment_url = MagicMock()
        pipeline._set_shipment_mr_dependency = AsyncMock()
        pipeline.set_shipment_mr_ready = AsyncMock()

        asyncio.run(pipeline.run())

        pipeline._get_main_ocp_shipment_url.assert_not_called()
        pipeline._set_shipment_mr_dependency.assert_not_awaited()


class TestResolveSingleImageKey(unittest.TestCase):
    """Tests for _resolve_single_image_key."""

    def _make_pipeline(self, fbc_pullspecs=None, extra_image_nvrs=None):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="logging-6.5",
            assembly="6.5.1",
            fbc_pullspecs=fbc_pullspecs or [],
            extra_image_nvrs=extra_image_nvrs,
            create_mr=False,
        )
        return pipeline

    def test_single_fbc_operator_returns_key(self):
        pipeline = self._make_pipeline(fbc_pullspecs=["quay.io/test/fbc:latest"])
        pipeline._fbc_operator_keys = ["cluster-logging-operator"]
        result = asyncio.run(pipeline._resolve_single_image_key())
        self.assertEqual(result, "cluster-logging-operator")

    def test_multiple_fbc_operators_returns_none(self):
        pipeline = self._make_pipeline(fbc_pullspecs=["quay.io/a:v1", "quay.io/b:v2"])
        pipeline._fbc_operator_keys = ["operator-a", "operator-b"]
        result = asyncio.run(pipeline._resolve_single_image_key())
        self.assertIsNone(result)

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_single_extra_nvr_resolves_via_doozer(self, mock_cmd):
        """Single extra NVR resolves component to doozer key via images:print."""
        mock_cmd.return_value = (0, "oadp-velero-container: oadp-velero: \n", "")
        pipeline = self._make_pipeline(extra_image_nvrs=["oadp-velero-container-1.4.5-1.el9"])
        result = asyncio.run(pipeline._resolve_single_image_key())
        self.assertEqual(result, "oadp-velero")

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_single_extra_nvr_no_container_suffix(self, mock_cmd):
        """Extra NVR without -container suffix is resolved via doozer lookup."""
        mock_cmd.return_value = (0, "my-custom-build: my-custom-image: \n", "")
        pipeline = self._make_pipeline(extra_image_nvrs=["my-custom-build-1.0.0-1.el9"])
        result = asyncio.run(pipeline._resolve_single_image_key())
        self.assertEqual(result, "my-custom-image")

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_single_extra_nvr_unresolvable_returns_none(self, mock_cmd):
        """When doozer cannot resolve the component, returns None for group fallback."""
        mock_cmd.return_value = (0, "other-component: other-image: \n", "")
        pipeline = self._make_pipeline(extra_image_nvrs=["unknown-component-1.0.0-1.el9"])
        result = asyncio.run(pipeline._resolve_single_image_key())
        self.assertIsNone(result)

    def test_multiple_extra_nvrs_returns_none(self):
        pipeline = self._make_pipeline(extra_image_nvrs=["foo-container-1.0-1.el9", "bar-container-2.0-1.el9"])
        result = asyncio.run(pipeline._resolve_single_image_key())
        self.assertIsNone(result)

    def test_both_fbc_and_extras_returns_none(self):
        pipeline = self._make_pipeline(
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            extra_image_nvrs=["foo-container-1.0-1.el9"],
        )
        pipeline._fbc_operator_keys = ["my-operator"]
        result = asyncio.run(pipeline._resolve_single_image_key())
        self.assertIsNone(result)

    def test_unknown_fbc_keys_filtered_out(self):
        pipeline = self._make_pipeline(fbc_pullspecs=["quay.io/test/fbc:latest"])
        pipeline._fbc_operator_keys = ["UNKNOWN-12345678", "cluster-logging-operator"]
        result = asyncio.run(pipeline._resolve_single_image_key())
        self.assertEqual(result, "cluster-logging-operator")

    def test_only_unknown_fbc_keys_returns_none(self):
        pipeline = self._make_pipeline(fbc_pullspecs=["quay.io/test/fbc:latest"])
        pipeline._fbc_operator_keys = ["UNKNOWN-12345678"]
        result = asyncio.run(pipeline._resolve_single_image_key())
        self.assertIsNone(result)

    def test_no_fbc_no_extras_returns_none(self):
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._resolve_single_image_key())
        self.assertIsNone(result)


class TestLoadMrApproversFromImageConfig(unittest.TestCase):
    """Tests for _load_mr_approvers_from_image_config."""

    def _make_pipeline(self):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="logging-6.5",
            assembly="6.5.1",
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            create_mr=False,
        )
        return pipeline

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_valid_dict_returned(self, mock_cmd):
        mock_cmd.return_value = (0, "images:\n  my-operator:\n    QE:\n    - user1\n    - user2\nrpms: {}\n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_image_config("my-operator"))
        self.assertEqual(result, {"QE": ["user1", "user2"]})
        mock_cmd.assert_called_once()
        cmd_args = mock_cmd.call_args[0][0]
        self.assertIn("-i", cmd_args)
        self.assertIn("my-operator", cmd_args)
        self.assertIn("mr_approvers", cmd_args)
        self.assertIn("--yaml", cmd_args)

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_non_dict_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "images:\n  my-operator:\n  - user1\n  - user2\nrpms: {}\n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_image_config("my-operator"))
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_none_output_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "images:\n  my-operator: null\nrpms: {}\n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_image_config("my-operator"))
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_missing_key_in_envelope_returns_empty(self, mock_cmd):
        """When the requested doozer key is absent from the images envelope, returns empty."""
        mock_cmd.return_value = (0, "images:\n  other-operator:\n    QE:\n    - user1\nrpms: {}\n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_image_config("my-operator"))
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_empty_output_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "  \n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_image_config("my-operator"))
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_empty_dict_returns_empty(self, mock_cmd):
        mock_cmd.return_value = (0, "images:\n  my-operator: {}\nrpms: {}\n", "")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_image_config("my-operator"))
        self.assertEqual(result, {})

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_exception_returns_empty(self, mock_cmd):
        mock_cmd.side_effect = RuntimeError("doozer failed")
        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline._load_mr_approvers_from_image_config("my-operator"))
        self.assertEqual(result, {})


class TestCreateShipmentMrImageConfigApprovers(unittest.TestCase):
    """Tests for image-config-first approver resolution in create_shipment_mr."""

    def _make_pipeline(self, dry_run=False, fbc_pullspecs=None, extra_image_nvrs=None):
        runtime = MagicMock()
        runtime.dry_run = dry_run
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {"gitlab_url": "https://gitlab.example.com"}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="logging-6.5",
            assembly="6.5.1",
            fbc_pullspecs=fbc_pullspecs or ["quay.io/test/fbc:latest"],
            extra_image_nvrs=extra_image_nvrs,
            create_mr=True,
        )
        pipeline.product = "logging"
        pipeline.shipment_data_repo = AsyncMock()
        pipeline.shipment_data_repo_push_url = "https://gitlab.example.com/user/ocp-shipment-data.git"
        pipeline.shipment_data_repo_pull_url = "https://gitlab.example.com/org/ocp-shipment-data.git"
        return pipeline

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_image_config_approvers_override_group(self, mock_cmd):
        """When image config has mr_approvers, group.yml is not consulted."""
        # First call: _load_mr_approvers_from_image_config (returns valid config)
        # Second call would be group config but should not happen
        mock_cmd.return_value = (
            0,
            "images:\n  cluster-logging-operator:\n    Release:\n    - release_user\nrpms: {}\n",
            "",
        )

        pipeline = self._make_pipeline(dry_run=False)
        pipeline._fbc_operator_keys = ["cluster-logging-operator"]
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/repo/-/merge_requests/10"
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        pipeline.__dict__["_gitlab"] = mock_gitlab

        asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        mock_gitlab.set_mr_approval_rules.assert_awaited_once_with(
            "https://gitlab.example.com/org/repo/-/merge_requests/10",
            {"Release": ["release_user"]},
        )

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_falls_back_to_group_when_image_config_empty(self, mock_cmd):
        """When image config has no mr_approvers, falls back to group.yml."""
        call_count = [0]

        async def mock_gather(cmd):
            call_count[0] += 1
            if "config:print" in cmd:
                return (0, "images:\n  cluster-logging-operator: null\nrpms: {}\n", "")
            elif "config:read-group" in cmd:
                return (0, "QE:\n- group_user\n", "")
            return (0, "", "")

        mock_cmd.side_effect = mock_gather

        pipeline = self._make_pipeline(dry_run=False)
        pipeline._fbc_operator_keys = ["cluster-logging-operator"]
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/repo/-/merge_requests/11"
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        pipeline.__dict__["_gitlab"] = mock_gitlab

        asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        mock_gitlab.set_mr_approval_rules.assert_awaited_once_with(
            "https://gitlab.example.com/org/repo/-/merge_requests/11",
            {"QE": ["group_user"]},
        )

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_ambiguous_falls_back_to_group(self, mock_cmd):
        """When both fbc_pullspecs and extra_image_nvrs are present, falls back to group."""
        mock_cmd.return_value = (0, "QE:\n- group_user\n", "")

        pipeline = self._make_pipeline(
            dry_run=False,
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            extra_image_nvrs=["foo-container-1.0-1.el9"],
        )
        pipeline._fbc_operator_keys = ["my-operator"]
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/repo/-/merge_requests/12"
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        pipeline.__dict__["_gitlab"] = mock_gitlab

        asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        # Should use group config since it's ambiguous
        mock_gitlab.set_mr_approval_rules.assert_awaited_once_with(
            "https://gitlab.example.com/org/repo/-/merge_requests/12",
            {"QE": ["group_user"]},
        )

    @patch("pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async")
    def test_extras_only_resolves_image_config_approvers(self, mock_cmd):
        """When only extra NVRs are provided, resolves doozer key and uses image config approvers."""

        async def mock_gather(cmd):
            if "images:print" in cmd:
                return (0, "oadp-velero-container: oadp-velero: \n", "")
            elif "config:print" in cmd:
                return (0, "images:\n  oadp-velero:\n    QE:\n    - image_user\nrpms: {}\n", "")
            elif "config:read-group" in cmd:
                return (0, "QE:\n- group_user\n", "")
            return (0, "", "")

        mock_cmd.side_effect = mock_gather

        pipeline = self._make_pipeline(
            dry_run=False,
            fbc_pullspecs=[],
            extra_image_nvrs=["oadp-velero-container-1.4.5-1.el9"],
        )
        pipeline.update_shipment_data = AsyncMock(return_value=True)

        mock_source_project = MagicMock()
        mock_mr = MagicMock()
        mock_mr.web_url = "https://gitlab.example.com/org/repo/-/merge_requests/13"
        mock_source_project.mergerequests.create.return_value = mock_mr
        pipeline._get_gitlab_project = MagicMock(return_value=mock_source_project)

        mock_gitlab = MagicMock()
        mock_gitlab.set_mr_approval_rules = AsyncMock()
        pipeline.__dict__["_gitlab"] = mock_gitlab

        asyncio.run(pipeline.create_shipment_mr({}, env="prod"))

        mock_gitlab.set_mr_approval_rules.assert_awaited_once_with(
            "https://gitlab.example.com/org/repo/-/merge_requests/13",
            {"QE": ["image_user"]},
        )


class TestWriteShipmentFileOcpVersion(unittest.IsolatedAsyncioTestCase):
    """Tests for OCP version inclusion in FBC shipment file names."""

    def _make_pipeline(self):
        runtime = MagicMock()
        runtime.dry_run = False
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}

        pipeline = ReleaseFromFbcPipeline(
            runtime=runtime,
            group="logging-6.5",
            assembly="6.5.2",
            fbc_pullspecs=["quay.io/test/fbc:latest"],
            create_mr=False,
        )
        pipeline.product = "logging"
        return pipeline

    def _make_shipment_config(self):
        config = MagicMock()
        config.shipment.metadata.product = "logging"
        config.shipment.metadata.group = "logging-6-5"
        config.shipment.metadata.application = "logging-6-5"
        config.model_dump.return_value = {}
        return config

    async def test_fbc_filename_includes_ocp_version_for_lp(self):
        """FBC shipment filename includes ocp version when _fbc_ocp_versions is populated."""
        pipeline = self._make_pipeline()
        pipeline._fbc_ocp_versions = {"fbc01": "4.19"}
        pipeline.shipment_data_repo = AsyncMock()
        pipeline.shipment_data_repo._directory = MagicMock()
        pipeline.shipment_data_repo._directory.__truediv__ = MagicMock(return_value=MagicMock())

        result = await pipeline._write_shipment_file("fbc01", self._make_shipment_config(), "prod", "202608170101")

        self.assertIn("ocp4.19", result)
        self.assertIn("6.5.2.fbc.ocp4.19.202608170101", result)

    async def test_fbc_filename_fallback_without_ocp_version(self):
        """FBC shipment filename falls back to counter-only when no OCP version is available (OCP FBCs)."""
        pipeline = self._make_pipeline()
        pipeline._fbc_ocp_versions = {}
        pipeline.shipment_data_repo = AsyncMock()
        pipeline.shipment_data_repo._directory = MagicMock()
        pipeline.shipment_data_repo._directory.__truediv__ = MagicMock(return_value=MagicMock())

        result = await pipeline._write_shipment_file("fbc01", self._make_shipment_config(), "prod", "202608170101")

        self.assertNotIn("ocp", result)
        self.assertIn("6.5.2.fbc.202608170101", result)


if __name__ == "__main__":
    unittest.main()
