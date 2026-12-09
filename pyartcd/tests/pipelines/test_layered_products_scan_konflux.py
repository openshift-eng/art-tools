import hashlib
import json
import os
import re
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import yaml
from artcommonlib.build_visibility import KONFLUX_PUBLIC_IMAGE_PATTERNS, BuildVisibility
from artcommonlib.konflux.konflux_build_record import (
    KonfluxBuildOutcome,
    KonfluxBuildRecord,
    KonfluxBundleBuildRecord,
    KonfluxFbcBuildRecord,
)
from pyartcd.pipelines.layered_products_scan_konflux import LayeredProductsScanPipeline
from pyartcd.runtime import Runtime


def _make_operator(name: str = 'oadp-operator', nvr: str = 'oadp-operator-1.5-1') -> MagicMock:
    op = MagicMock(spec=KonfluxBuildRecord)
    op.name = name
    op.nvr = nvr
    return op


def _recovered_annotation(name):
    suffix = hashlib.sha256(name.encode()).hexdigest()[:12]
    return {f'art.openshift.io/recovered-{suffix}': name}


def _make_bundle(
    name: str = 'oadp-operator-bundle',
    nvr: str = 'oadp-operator-bundle-1.5-1',
    outcome: KonfluxBuildOutcome = KonfluxBuildOutcome.SUCCESS,
    operator_nvr: str = 'oadp-operator-1.5-1',
) -> MagicMock:
    bundle = MagicMock(spec=KonfluxBundleBuildRecord)
    bundle.name = name
    bundle.nvr = nvr
    bundle.outcome = outcome
    bundle.operator_nvr = operator_nvr
    return bundle


def _make_fbc(
    name: str = 'oadp-operator-fbc',
    nvr: str = 'oadp-operator-fbc-1.5-1',
    outcome: KonfluxBuildOutcome = KonfluxBuildOutcome.SUCCESS,
) -> MagicMock:
    fbc = MagicMock(spec=KonfluxFbcBuildRecord)
    fbc.name = name
    fbc.nvr = nvr
    fbc.outcome = outcome
    return fbc


class TestLayeredProductsScanPipeline(unittest.IsolatedAsyncioTestCase):
    """Tests for source-change detection (the original scan-sources flow).

    The scan_for_missing_bundles_fbcs step is mocked out here because these
    tests focus exclusively on the source-change scan and build triggers.
    """

    def setUp(self):
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = True
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()

        # Mock scan_for_missing_bundles_fbcs so these source-change-focused
        # tests don't need to set up KonfluxDb / doozer operator-list mocks.
        self._scan_patcher = patch.object(
            LayeredProductsScanPipeline, 'scan_for_missing_bundles_fbcs', new_callable=AsyncMock
        )
        self._scan_patcher.start()
        self.addCleanup(self._scan_patcher.stop)

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
    @patch('pyartcd.pipelines.layered_products_scan_konflux.exectools.cmd_gather_async')
    async def test_get_changes_passes_cutoff_override_or_uses_doozer_default(self, mock_cmd_gather):
        mock_cmd_gather.return_value = (0, yaml.safe_dump({'images': [], 'rpms': []}), '')
        for cutoff in [None, '2026-11-16', '2026-11-16T09:00:00-05:00']:
            with self.subTest(cutoff=cutoff):
                pipeline = LayeredProductsScanPipeline(
                    runtime=self.runtime,
                    group='oadp-1.5',
                    data_path='https://github.com/openshift-eng/ocp-build-data',
                    assembly='stream',
                    data_gitref='',
                    image_list='',
                    rebuild_before=cutoff,
                )
                await pipeline.get_changes()
                cmd = mock_cmd_gather.call_args.args[0]
                cutoff_args = [arg for arg in cmd if arg.startswith('--rebuild-before=')]
                self.assertEqual(cutoff_args, [] if cutoff is None else [f'--rebuild-before={cutoff}'])

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
    @patch('pyartcd.pipelines.layered_products_scan_konflux.jenkins')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.exectools.cmd_gather_async')
    async def test_no_changes_detected(self, mock_cmd_gather, mock_jenkins):
        scan_output = yaml.dump({'images': [], 'rpms': []})
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.4',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()
        mock_jenkins.start_layered_products.assert_not_called()

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
    @patch('pyartcd.pipelines.layered_products_scan_konflux.jenkins')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.exectools.cmd_gather_async')
    async def test_changed_images_trigger_build(self, mock_cmd_gather, mock_jenkins):
        self.runtime.dry_run = False

        scan_output = yaml.dump(
            {
                'images': [
                    {'name': 'oadp-velero-restic-restore-helper', 'changed': True},
                    {'name': 'oadp-operator', 'changed': True},
                ],
                'rpms': [],
            }
        )
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.4',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        mock_jenkins.start_layered_products.assert_called_once_with(
            group='oadp-1.4',
            assembly='stream',
            image_list=['oadp-velero-restic-restore-helper', 'oadp-operator'],
        )

    def test_tekton_changed_images_trigger_generic_build_pipeline(self):
        self.runtime.dry_run = False
        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='quay-3.16',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )
        pipeline.changes = {'images': ['quay-operator']}
        pipeline.report = {'images': [{'name': 'quay-operator', 'changed': True}]}

        with (
            patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True),
            patch(
                'pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run',
                return_value='build-layered-products-quay-3-16-test',
            ) as mock_start_pipeline_run,
            patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun'),
        ):
            pipeline.handle_source_changes()

        mock_start_pipeline_run.assert_called_once_with(
            pipeline_name='build-layered-products',
            params={
                'group': 'quay-3.16',
                'assembly': 'stream',
                'image-list': 'quay-operator',
            },
        )

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
    @patch('pyartcd.pipelines.layered_products_scan_konflux.jenkins')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.exectools.cmd_gather_async')
    async def test_images_with_disabled_dependency_are_filtered(self, mock_cmd_gather, mock_jenkins):
        """When an image has has_disabled_dependency flag, it should be excluded from the build trigger."""
        self.runtime.dry_run = False

        scan_output = yaml.dump(
            {
                'images': [
                    {'name': 'oadp-velero-restic-restore-helper', 'changed': True},
                    {'name': 'oadp-operator', 'changed': True, 'has_disabled_dependency': True},
                ],
                'rpms': [],
            }
        )
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.4',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        mock_jenkins.start_layered_products.assert_called_once_with(
            group='oadp-1.4',
            assembly='stream',
            image_list=['oadp-velero-restic-restore-helper'],
        )

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
    @patch('pyartcd.pipelines.layered_products_scan_konflux.jenkins')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.exectools.cmd_gather_async')
    async def test_all_images_have_disabled_dependency(self, mock_cmd_gather, mock_jenkins):
        """When all changed images have disabled dependencies, no build should be triggered."""
        self.runtime.dry_run = False

        scan_output = yaml.dump(
            {
                'images': [
                    {'name': 'oadp-operator', 'changed': True, 'has_disabled_dependency': True},
                ],
                'rpms': [],
            }
        )
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.4',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        mock_jenkins.start_layered_products.assert_not_called()

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
    @patch('pyartcd.pipelines.layered_products_scan_konflux.jenkins')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.exectools.cmd_gather_async')
    async def test_report_stored_for_filtering(self, mock_cmd_gather, mock_jenkins):
        """Verify that the raw report is stored for use in handle_source_changes."""
        scan_output = yaml.dump(
            {
                'images': [
                    {'name': 'test-image', 'changed': True},
                ],
                'rpms': [],
            }
        )
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.4',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        self.assertIn('images', pipeline.report)
        self.assertEqual(len(pipeline.report['images']), 1)
        self.assertEqual(pipeline.report['images'][0]['name'], 'test-image')


class TestScanForMissingBundlesFbcs(unittest.IsolatedAsyncioTestCase):
    """Tests for the scan-operator logic integrated into the LP scan pipeline."""

    def setUp(self):
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = True
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()

        # Mock KonfluxDb to prevent real BigQuery connections
        patcher = patch('pyartcd.pipelines.layered_products_scan_konflux.KonfluxDb')
        patcher.start()
        self.addCleanup(patcher.stop)

        # Mock load_group_config so load_ocp_target_versions doesn't try
        # to run doozer (which re-raises on failure after Fix 2).
        config_patcher = patch(
            'pyartcd.pipelines.layered_products_scan_konflux.load_group_config',
            new_callable=AsyncMock,
            return_value={},
        )
        config_patcher.start()
        self.addCleanup(config_patcher.stop)

    def _make_pipeline(self, group='oadp-1.5', assembly='stream'):
        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group=group,
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly=assembly,
            data_gitref='',
            image_list='',
        )
        pipeline.el_targets_by_image = {'oadp-operator': 'el9'}
        return pipeline

    async def test_scan_uses_current_metadata_target_instead_of_operand_history(self):
        pipeline = self._make_pipeline()
        pipeline.private_fixes_enabled = True
        info = {
            'operators': {'oadp-operator': {'bundle_name': 'bundle', 'delivery_repo': 'oadp/bundle'}},
            'el_targets': {'oadp-operator': 'el9', 'oadp-agent': 'el10'},
        }
        with patch(
            'pyartcd.pipelines.layered_products_scan_konflux.exectools.cmd_gather_async',
            new=AsyncMock(return_value=(0, json.dumps(info), '')),
        ) as cmd:
            self.assertEqual(await pipeline.load_operator_names(), {'oadp-operator'})
        self.assertIn('scan-info', cmd.await_args.args[0])
        old_operand = KonfluxBuildRecord(name='oadp-agent', group=pipeline.group, el_target='el8')
        current = KonfluxBuildRecord(nvr='oadp-agent-1.5-2.p3', el_target='el10')
        db = MagicMock(get_latest_build=AsyncMock(return_value=current))
        self.assertIs(await pipeline._latest_stream_build(db, old_operand), current)
        self.assertEqual(db.get_latest_build.await_args.kwargs['el_target'], 'el10')
        await pipeline.get_latest_operator_builds(db, {'oadp-operator'})
        self.assertEqual(db.get_latest_build.await_args.kwargs['el_target'], 'el9')

    async def test_missing_public_operand_history_does_not_block_a_private_operator(self):
        pipeline = self._make_pipeline()
        public_operator = KonfluxBuildRecord(name='oadp-operator', nvr='oadp-operator-1.5-1.p2')
        private_operator = KonfluxBuildRecord(name='oadp-operator', nvr='oadp-operator-1.5-2.p3')
        public_bundle = KonfluxBundleBuildRecord(operand_nvrs=['oadp-agent-1.5-1.p2'])
        pipeline._latest_stream_build = AsyncMock(return_value=public_operator)
        pipeline.check_bundle_exists = AsyncMock(side_effect=[public_bundle, None])
        pipeline._has_pending_stream_bundle = AsyncMock(return_value=False)
        db = MagicMock(get_build_records_by_nvrs=AsyncMock(return_value=[None]))
        await pipeline.check_stream_operator(db, MagicMock(), MagicMock(), private_operator)
        self.assertEqual(pipeline.operators_without_bundles, [private_operator])
        self.assertFalse(db.get_build_records_by_nvrs.await_args.kwargs['strict'])

    async def test_pending_public_bundle_does_not_suppress_private_reconciliation(self):
        pipeline = self._make_pipeline()
        public = KonfluxBuildRecord(name='oadp-operator', nvr='oadp-operator-1.5-1.p2')
        private = KonfluxBuildRecord(name='oadp-operator', nvr='oadp-operator-1.5-2.p3')
        pipeline._latest_stream_build = AsyncMock(return_value=public)
        pipeline.check_bundle_exists = AsyncMock(return_value=None)
        pipeline._has_pending_stream_bundle = AsyncMock(side_effect=[True, False])
        await pipeline.check_stream_operator(MagicMock(), MagicMock(), MagicMock(), private)
        self.assertEqual(pipeline.operators_without_bundles, [private])
        self.assertEqual(
            [c.kwargs['visibility'] for c in pipeline.check_bundle_exists.await_args_list],
            [BuildVisibility.PUBLIC, BuildVisibility.PRIVATE],
        )

    async def test_wrong_repository_fbc_success_does_not_leave_attempt_pending(self):
        for targets in ([], ['4.18']):
            for outcome in (None, KonfluxBuildOutcome.SUCCESS, KonfluxBuildOutcome.BUILD_ERROR):
                with self.subTest(targets=targets, terminal=outcome):
                    pipeline = self._make_pipeline()
                    pipeline.private_fixes_enabled = True
                    pipeline.ocp_target_versions = targets
                    operator = KonfluxBuildRecord(name='oadp-operator', nvr='oadp-operator-1.5-1.p2')
                    bundle = KonfluxBundleBuildRecord(nvr='bundle-1.5.1.p3-1')
                    pending = KonfluxFbcBuildRecord(
                        nvr='oadp-fbc-1.5-1.ocp4.18', build_id='attempt', outcome=KonfluxBuildOutcome.PENDING
                    )
                    terminal = KonfluxFbcBuildRecord(
                        nvr=pending.nvr, build_id=pending.build_id, outcome=outcome or KonfluxBuildOutcome.SUCCESS
                    )

                    async def search(where, **kwargs):
                        if where.get('outcome') is KonfluxBuildOutcome.PENDING:
                            yield pending
                        elif where.get('build_id') == pending.build_id and outcome is not None:
                            yield terminal

                    db = MagicMock(search_builds_by_fields=MagicMock(side_effect=search))
                    result = await pipeline.check_fbc_exists(db, operator, bundle)
                    expected = pending if outcome is None else None
                    if not targets and outcome is KonfluxBuildOutcome.BUILD_ERROR:
                        expected = terminal
                    self.assertIs(result, expected)
                    if targets:
                        self.assertEqual(
                            pipeline.fbc_rebuild_targets_by_operator[operator.nvr],
                            {'4.18'} if outcome is not None else set(),
                        )

    async def test_stream_reconciles_private_operand_with_existing_public_catalog(self):
        pipeline = self._make_pipeline()
        pipeline.private_fixes_enabled = True
        operator = KonfluxBuildRecord(name="oadp-operator", nvr="oadp-operator-1.5-1.p2")
        public_bundle = KonfluxBundleBuildRecord(
            nvr="oadp-operator-bundle-1.5.1.p2-1",
            operator_nvr=operator.nvr,
            operand_nvrs=["oadp-agent-1.5-1.p2"],
        )
        pipeline.check_bundle_exists = AsyncMock(side_effect=[public_bundle, None])
        pipeline.check_fbc_exists = AsyncMock(return_value=KonfluxFbcBuildRecord())
        pipeline._latest_stream_operands = AsyncMock(side_effect=[{"oadp-agent-1.5-1.p2"}, {"oadp-agent-1.5-2.p3"}])

        operator_db = MagicMock(get_latest_build=AsyncMock(return_value=operator))
        await pipeline.check_stream_operator(operator_db, MagicMock(), MagicMock(), operator)

        self.assertEqual(
            operator_db.get_latest_build.await_args.kwargs["extra_patterns"], KONFLUX_PUBLIC_IMAGE_PATTERNS
        )
        self.assertEqual(pipeline.operators_without_bundles, [operator])
        self.assertEqual(
            [call.kwargs["visibility"] for call in pipeline.check_bundle_exists.await_args_list],
            [BuildVisibility.PUBLIC, BuildVisibility.PRIVATE],
        )

    async def test_private_bundle_discovery_uses_visibility_in_art_images(self):
        pipeline = self._make_pipeline()
        operator = KonfluxBuildRecord(name="oadp-operator", nvr="oadp-operator-1.5-1.p2")
        bundle = KonfluxBundleBuildRecord(
            version="1.5.1.p3",
            release="1",
            operator_nvr=operator.nvr,
            image_pullspec="quay.io/redhat-user-workloads/ocp-art-tenant/art-images@sha256:private",
        )

        async def latest(**kwargs):
            return (
                bundle
                if all(
                    re.search(pattern, getattr(bundle, field)) for field, pattern in kwargs["extra_patterns"].items()
                )
                else None
            )

        db = MagicMock(get_latest_build=AsyncMock(side_effect=latest))
        self.assertIs(await pipeline.check_bundle_exists(db, operator, BuildVisibility.PRIVATE), bundle)
        self.assertNotIn("image_pullspec", db.get_latest_build.await_args.kwargs["extra_patterns"])

    async def test_stream_replacement_waits_only_for_a_matching_active_attempt(self):
        pipeline = self._make_pipeline()
        operator = KonfluxBuildRecord(name="oadp-operator", nvr="oadp-operator-1.5-1.p2")
        public_operand = "oadp-agent-1.5-1.p2"
        old_private_operand = "oadp-agent-1.5-2.p3"
        newest_operand = "oadp-agent-1.5-3.p3"
        public = KonfluxBundleBuildRecord(nvr="bundle-1.5.1.p2-1", operand_nvrs=[public_operand])
        private = KonfluxBundleBuildRecord(
            nvr="bundle-1.5.1.p3-1",
            operand_nvrs=[old_private_operand],
            start_time=datetime.now(timezone.utc) - timedelta(hours=1),
        )
        pending = KonfluxBundleBuildRecord(
            nvr="bundle-1.5.1.p3-2",
            outcome=KonfluxBuildOutcome.PENDING,
            operator_nvr=operator.nvr,
            build_id="pending-attempt",
        )
        bundle_db = MagicMock()
        operator_db = MagicMock(get_latest_build=AsyncMock(return_value=operator))

        for operands, terminal, should_queue in (
            ([newest_operand], None, False),
            ([old_private_operand], None, True),
            ([newest_operand], KonfluxBuildOutcome.BUILD_ERROR, True),
        ):
            with self.subTest(operands=operands, terminal=terminal):
                pending.operand_nvrs = operands

                async def search_builds(where, start_search, **_):
                    self.assertEqual(start_search, private.start_time)
                    self.assertEqual(where["operator_nvr"], operator.nvr)
                    if where.get("outcome") == KonfluxBuildOutcome.PENDING:
                        yield pending
                    else:
                        self.assertEqual(where["build_id"], pending.build_id)
                        if terminal:
                            yield KonfluxBundleBuildRecord(nvr=pending.nvr, outcome=terminal)

                bundle_db.search_builds_by_fields.side_effect = search_builds
                pipeline.check_bundle_exists = AsyncMock(side_effect=[public, private])
                pipeline.check_fbc_exists = AsyncMock(return_value=KonfluxFbcBuildRecord())
                pipeline._latest_stream_operands = AsyncMock(side_effect=[{public_operand}, {newest_operand}])
                pipeline.operators_without_bundles.clear()

                await pipeline.check_stream_operator(operator_db, bundle_db, MagicMock(), operator)

                self.assertEqual(pipeline.operators_without_bundles, [operator] if should_queue else [])

    async def test_no_operators_found(self):
        """When no operators are found, the scan should return without triggering builds."""
        pipeline = self._make_pipeline()

        with patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value=set()):
            await pipeline.scan_for_missing_bundles_fbcs()

        self.assertEqual(pipeline.operators_without_bundles, [])
        self.assertEqual(pipeline.operators_without_fbcs, [])

    async def test_records_operator_applicability_on_tekton_scans(self):
        self.runtime.dry_run = False
        for names, expected in ((set(), 'false'), ({'oadp-operator'}, 'true')):
            pipeline = self._make_pipeline()
            with (
                self.subTest(names=names),
                patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value=names),
                patch.object(pipeline, '_init_stage_release_check', new_callable=AsyncMock),
                patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[]),
                patch('pyartcd.tekton.is_tekton_context', return_value=True),
                patch('pyartcd.tekton.annotate_current_pipelinerun') as annotate,
            ):
                await pipeline.scan_for_missing_bundles_fbcs()
                annotate.assert_called_once_with({'art.openshift.io/has-olm-operators': expected})

    async def test_failed_operator_discovery_leaves_applicability_unset(self):
        self.runtime.dry_run = False
        pipeline = self._make_pipeline()
        with (
            patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, side_effect=RuntimeError('doozer')),
            patch('pyartcd.tekton.is_tekton_context', return_value=True),
            patch('pyartcd.tekton.annotate_current_pipelinerun') as annotate,
            self.assertRaisesRegex(RuntimeError, 'doozer'),
        ):
            await pipeline.scan_for_missing_bundles_fbcs()
        annotate.assert_not_called()

    async def test_no_successful_builds_found(self):
        """When operators exist but none have successful builds, nothing is triggered."""
        pipeline = self._make_pipeline()

        with (
            patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value={'oadp-operator'}),
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[]),
        ):
            await pipeline.scan_for_missing_bundles_fbcs()

        self.assertEqual(pipeline.operators_without_bundles, [])
        self.assertEqual(pipeline.operators_without_fbcs, [])

    async def test_missing_bundle_triggers_build(self):
        """Operator with no bundle should be added to operators_without_bundles."""
        pipeline = self._make_pipeline()
        operator = _make_operator()

        with (
            patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value={'oadp-operator'}),
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[operator]),
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=None),
            patch.object(pipeline, 'trigger_bundle_builds') as mock_trigger,
        ):
            await pipeline.scan_for_missing_bundles_fbcs()

        self.assertIn(operator, pipeline.operators_without_bundles)
        mock_trigger.assert_called_once_with([operator])

    async def test_failed_bundle_triggers_build(self):
        """Operator with failed bundle should be added to operators_without_bundles."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        failed_bundle = _make_bundle(outcome=KonfluxBuildOutcome.FAILURE)

        with (
            patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value={'oadp-operator'}),
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[operator]),
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=failed_bundle),
            patch.object(pipeline, 'trigger_bundle_builds') as mock_trigger,
        ):
            await pipeline.scan_for_missing_bundles_fbcs()

        self.assertIn(operator, pipeline.operators_without_bundles)
        mock_trigger.assert_called_once()

    async def test_missing_fbc_triggers_build(self):
        """Operator with successful bundle but missing FBC should trigger FBC build."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        bundle = _make_bundle()

        with (
            patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value={'oadp-operator'}),
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[operator]),
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=bundle),
            patch.object(pipeline, 'check_fbc_exists', new_callable=AsyncMock, return_value=None),
            patch.object(pipeline, 'trigger_fbc_builds') as mock_trigger_fbc,
        ):
            await pipeline.scan_for_missing_bundles_fbcs()

        self.assertNotIn(operator, pipeline.operators_without_bundles)
        self.assertIn(operator, pipeline.operators_without_fbcs)
        mock_trigger_fbc.assert_called_once_with([operator])

    async def test_all_bundles_and_fbcs_exist(self):
        """When all operators have bundles and FBCs, no builds are triggered."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        bundle = _make_bundle()
        fbc = _make_fbc()

        with (
            patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value={'oadp-operator'}),
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[operator]),
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=bundle),
            patch.object(pipeline, 'check_fbc_exists', new_callable=AsyncMock, return_value=fbc),
            patch.object(pipeline, 'trigger_bundle_builds') as mock_trigger_bundle,
            patch.object(pipeline, 'trigger_fbc_builds') as mock_trigger_fbc,
        ):
            await pipeline.scan_for_missing_bundles_fbcs()

        self.assertEqual(pipeline.operators_without_bundles, [])
        self.assertEqual(pipeline.operators_without_fbcs, [])
        mock_trigger_bundle.assert_not_called()
        mock_trigger_fbc.assert_not_called()

    async def test_pending_bundle_skipped(self):
        """Operator with pending bundle should not trigger any action."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        pending_bundle = _make_bundle(outcome=KonfluxBuildOutcome.PENDING)

        with (
            patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value={'oadp-operator'}),
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[operator]),
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=pending_bundle),
            patch.object(pipeline, 'trigger_bundle_builds') as mock_trigger_bundle,
            patch.object(pipeline, 'trigger_fbc_builds') as mock_trigger_fbc,
        ):
            await pipeline.scan_for_missing_bundles_fbcs()

        self.assertEqual(pipeline.operators_without_bundles, [])
        self.assertEqual(pipeline.operators_without_fbcs, [])
        mock_trigger_bundle.assert_not_called()
        mock_trigger_fbc.assert_not_called()

    async def test_version_extraction(self):
        """Version should be extracted correctly from group name."""
        pipeline = self._make_pipeline(group='oadp-1.5')
        self.assertEqual(pipeline.version, '1.5')

        pipeline2 = self._make_pipeline(group='logging-6.7')
        self.assertEqual(pipeline2.version, '6.7')

        pipeline3 = self._make_pipeline(group='quay-3.16')
        self.assertEqual(pipeline3.version, '3.16')

    async def test_trigger_errors_raise_runtime_error(self):
        """If triggering builds fails, a RuntimeError should be raised."""
        pipeline = self._make_pipeline()
        operator = _make_operator()

        with (
            patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value={'oadp-operator'}),
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[operator]),
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=None),
            patch.object(pipeline, 'trigger_bundle_builds', side_effect=RuntimeError('Jenkins failure')),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                await pipeline.scan_for_missing_bundles_fbcs()
            self.assertIn('Jenkins failure', str(ctx.exception))

    async def test_check_operator_exceptions_are_collected_and_raised(self):
        """Exceptions from check_operator (e.g. BigQuery errors) must not be silently swallowed."""
        pipeline = self._make_pipeline()
        operator = _make_operator()

        with (
            patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value={'oadp-operator'}),
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[operator]),
            patch.object(
                pipeline, 'check_operator', new_callable=AsyncMock, side_effect=RuntimeError('BigQuery timeout')
            ),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                await pipeline.scan_for_missing_bundles_fbcs()
            self.assertIn('BigQuery timeout', str(ctx.exception))

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_ocp_target_versions_loaded(self, mock_load_group_config):
        """OCP_TARGET_VERSIONS should be loaded from group config and stored on the pipeline."""
        mock_load_group_config.return_value = {'OCP_TARGET_VERSIONS': ['4.14', '4.15']}
        pipeline = self._make_pipeline()

        await pipeline.load_ocp_target_versions()

        self.assertEqual(pipeline.ocp_target_versions, ['4.14', '4.15'])

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_version_prefer_group_config_over_group_name(self, mock_load_group_config):
        """group.yml version must win over MAJOR.MINOR from the group name (FBC NVR source)."""
        mock_load_group_config.return_value = {'version': '1.4.4', 'OCP_TARGET_VERSIONS': ['4.19']}
        pipeline = self._make_pipeline(group='kueue-1.4')
        self.assertEqual(pipeline.version, '1.4')  # provisional from group name

        await pipeline.load_ocp_target_versions()

        self.assertEqual(pipeline.version, '1.4.4')
        self.assertEqual(pipeline.ocp_target_versions, ['4.19'])

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_auto_version_from_group_name(self, mock_load_group_config):
        for policy, group in ((policy, group) for policy in ('nvr', 'timestamp') for group in ('acm-5.1', 'mce-5.1')):
            mock_load_group_config.return_value = {
                'version': 'auto',
                'image_build_ordering': policy,
                'OCP_TARGET_VERSIONS': ['4.22'],
            }
            with self.subTest(group=group, policy=policy):
                pipeline = self._make_pipeline(group=group)

                await pipeline.load_ocp_target_versions()

                self.assertEqual(pipeline.version, '5.1.0')
                self.assertEqual(pipeline.ocp_target_versions, ['4.22'])

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_auto_version_without_group_version_raises(self, mock_load_group_config):
        mock_load_group_config.return_value = {'version': 'auto'}
        pipeline = self._make_pipeline(group='acm-invalid')

        with self.assertRaisesRegex(ValueError, "Cannot resolve version 'auto'.*MAJOR.MINOR"):
            await pipeline.load_ocp_target_versions()

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_version_fallback_to_group_name(self, mock_load_group_config):
        """When group.yml omits version, keep MAJOR.MINOR derived from the group name."""
        mock_load_group_config.return_value = {'OCP_TARGET_VERSIONS': ['4.14']}
        pipeline = self._make_pipeline(group='oadp-1.5')
        self.assertEqual(pipeline.version, '1.5')

        await pipeline.load_ocp_target_versions()

        self.assertEqual(pipeline.version, '1.5')

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_ocp_target_versions_not_set(self, mock_load_group_config):
        """When OCP_TARGET_VERSIONS is not in group config, ocp_target_versions should be empty."""
        mock_load_group_config.return_value = {'some_other_key': 'value'}
        pipeline = self._make_pipeline()

        await pipeline.load_ocp_target_versions()

        self.assertEqual(pipeline.ocp_target_versions, [])

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_ocp_target_versions_load_failure_raises(self, mock_load_group_config):
        """If loading group config fails, the exception should propagate."""
        mock_load_group_config.side_effect = RuntimeError('doozer failed')
        pipeline = self._make_pipeline()

        with self.assertRaises(RuntimeError) as ctx:
            await pipeline.load_ocp_target_versions()
        self.assertIn('doozer failed', str(ctx.exception))

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_ocp_target_versions_string_wrapped_in_list(self, mock_load_group_config):
        """A bare string OCP_TARGET_VERSIONS should be wrapped in a list."""
        mock_load_group_config.return_value = {'OCP_TARGET_VERSIONS': '4.14'}
        pipeline = self._make_pipeline()

        await pipeline.load_ocp_target_versions()

        self.assertEqual(pipeline.ocp_target_versions, ['4.14'])

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_ocp_target_versions_invalid_entries_filtered(self, mock_load_group_config):
        """Invalid OCP_TARGET_VERSIONS entries should be filtered out."""
        mock_load_group_config.return_value = {'OCP_TARGET_VERSIONS': ['4.14', 'bad', '4.15', '4.14.1', '', '5.0']}
        pipeline = self._make_pipeline()

        await pipeline.load_ocp_target_versions()

        self.assertEqual(pipeline.ocp_target_versions, ['4.14', '4.15', '5.0'])

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_scan_loads_ocp_target_versions(self, mock_load_group_config):
        """scan_for_missing_bundles_fbcs should call load_ocp_target_versions."""
        mock_load_group_config.return_value = {'version': '1.5.8', 'OCP_TARGET_VERSIONS': ['4.14']}
        pipeline = self._make_pipeline()

        with (
            patch.object(pipeline, 'load_operator_names', new_callable=AsyncMock, return_value={'oadp-operator'}),
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[]),
        ):
            await pipeline.scan_for_missing_bundles_fbcs()

        self.assertEqual(pipeline.ocp_target_versions, ['4.14'])
        self.assertEqual(pipeline.version, '1.5.8')


class TestDeduplication(unittest.IsolatedAsyncioTestCase):
    """Tests for the deduplication logic: operators already being rebuilt
    due to source changes should be skipped in the bundle/FBC scan."""

    def setUp(self):
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = True
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()

        # Mock KonfluxDb to prevent real BigQuery connections
        patcher = patch('pyartcd.pipelines.layered_products_scan_konflux.KonfluxDb')
        patcher.start()
        self.addCleanup(patcher.stop)

        # Mock load_group_config so load_ocp_target_versions doesn't try
        # to run doozer (which re-raises on failure after Fix 2).
        config_patcher = patch(
            'pyartcd.pipelines.layered_products_scan_konflux.load_group_config',
            new_callable=AsyncMock,
            return_value={},
        )
        config_patcher.start()
        self.addCleanup(config_patcher.stop)

    def _make_pipeline(self, group='oadp-1.5'):
        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group=group,
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )
        return pipeline

    async def test_operator_already_rebuilding_is_skipped(self):
        """An operator whose name appears in rebuilding_images should be skipped."""
        pipeline = self._make_pipeline()
        pipeline.rebuilding_images = ['oadp-operator']

        operator = _make_operator(name='oadp-operator')

        mock_bundle_db = MagicMock()
        mock_fbc_db = MagicMock()

        await pipeline.check_operator(mock_bundle_db, mock_fbc_db, operator)

        self.assertNotIn(operator, pipeline.operators_without_bundles)
        self.assertNotIn(operator, pipeline.operators_without_fbcs)

    async def test_non_rebuilding_operator_is_checked(self):
        """Operators NOT in rebuilding_images should still be checked for bundles/FBCs."""
        pipeline = self._make_pipeline()
        pipeline.rebuilding_images = ['some-other-image']

        operator = _make_operator(name='oadp-operator')

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=None),
        ):
            mock_bundle_db = MagicMock()
            mock_fbc_db = MagicMock()
            await pipeline.check_operator(mock_bundle_db, mock_fbc_db, operator)

        self.assertIn(operator, pipeline.operators_without_bundles)

    async def test_handle_source_changes_sets_rebuilding_images(self):
        """handle_source_changes should populate rebuilding_images for dedup."""
        pipeline = self._make_pipeline()
        pipeline.changes = {'images': ['oadp-operator', 'oadp-velero']}
        pipeline.report = {
            'images': [
                {'name': 'oadp-operator', 'changed': True},
                {'name': 'oadp-velero', 'changed': True},
            ]
        }

        pipeline.handle_source_changes()

        self.assertEqual(pipeline.rebuilding_images, ['oadp-operator', 'oadp-velero'])

    async def test_handle_source_changes_excludes_disabled_from_rebuilding(self):
        """Images with has_disabled_dependency should not be in rebuilding_images."""
        pipeline = self._make_pipeline()
        pipeline.changes = {'images': ['oadp-operator', 'oadp-velero']}
        pipeline.report = {
            'images': [
                {'name': 'oadp-operator', 'changed': True},
                {'name': 'oadp-velero', 'changed': True, 'has_disabled_dependency': True},
            ]
        }

        pipeline.handle_source_changes()

        self.assertEqual(pipeline.rebuilding_images, ['oadp-operator'])

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
    @patch('pyartcd.pipelines.layered_products_scan_konflux.KonfluxDb')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.jenkins')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.exectools.cmd_gather_async')
    async def test_full_run_dedup_integration(self, mock_cmd_gather, mock_jenkins, mock_konflux_db):
        """Integration test: operator changed by source scan should be skipped in bundle/FBC scan."""
        self.runtime.dry_run = True

        # scan-sources returns oadp-operator as changed
        scan_output = yaml.dump(
            {
                'images': [
                    {'name': 'oadp-operator', 'changed': True},
                    {'name': 'oadp-velero', 'changed': True},
                ],
                'rpms': [],
            }
        )

        # load_operator_names returns both operators
        operator_list_output = 'oadp-operator\toadp-operator-bundle\noadp-velero\toadp-velero-bundle'

        mock_cmd_gather.side_effect = [
            (0, scan_output, ''),  # scan-sources
            (0, operator_list_output, ''),  # olm-bundle:list-olm-operators
        ]

        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.5',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        # Mock operator build queries to return builds for both operators
        op1 = _make_operator(name='oadp-operator', nvr='oadp-operator-1.5-1')
        op2 = _make_operator(name='oadp-velero', nvr='oadp-velero-1.5-1')

        with (
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[op1, op2]),
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=None),
            patch.object(pipeline, 'trigger_bundle_builds') as mock_trigger_bundle,
        ):
            await pipeline.run()

        # Both operators have source changes, so both should be skipped in bundle/FBC check
        self.assertEqual(pipeline.rebuilding_images, ['oadp-operator', 'oadp-velero'])
        # Neither should be in operators_without_bundles (dedup kicked in)
        self.assertEqual(pipeline.operators_without_bundles, [])
        mock_trigger_bundle.assert_not_called()


class TestCheckOperator(unittest.IsolatedAsyncioTestCase):
    """Tests for the check_operator method decision tree."""

    def setUp(self):
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = True
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()

        # Mock KonfluxDb to prevent real BigQuery connections
        patcher = patch('pyartcd.pipelines.layered_products_scan_konflux.KonfluxDb')
        patcher.start()
        self.addCleanup(patcher.stop)

    def _make_pipeline(self):
        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.5',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )
        return pipeline

    async def test_check_operator_missing_bundle(self):
        """Operator with no bundle should be added to operators_without_bundles."""
        pipeline = self._make_pipeline()
        operator = _make_operator()

        with patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=None):
            await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        self.assertIn(operator, pipeline.operators_without_bundles)
        self.assertNotIn(operator, pipeline.operators_without_fbcs)

    async def test_check_operator_failed_bundle(self):
        """Operator with failed bundle should be added to operators_without_bundles."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        failed_bundle = _make_bundle(outcome=KonfluxBuildOutcome.FAILURE)

        with patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=failed_bundle):
            await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        self.assertIn(operator, pipeline.operators_without_bundles)

    async def test_check_operator_success_bundle_missing_fbc(self):
        """Operator with successful bundle but no FBC should be added to operators_without_fbcs."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        bundle = _make_bundle()
        bundle_db = MagicMock(name='bundle_db')
        fbc_db = MagicMock(name='fbc_db')

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=bundle) as mock_bundle,
            patch.object(pipeline, 'check_fbc_exists', new_callable=AsyncMock, return_value=None) as mock_fbc,
        ):
            await pipeline.check_operator(bundle_db, fbc_db, operator)

        self.assertNotIn(operator, pipeline.operators_without_bundles)
        self.assertIn(operator, pipeline.operators_without_fbcs)
        self.assertIs(pipeline.bundles_by_operator[operator.nvr], bundle)
        mock_bundle.assert_awaited_once_with(bundle_db, operator)
        # The FBC existence check must receive the FBC DB, the operator, and the successful bundle.
        mock_fbc.assert_awaited_once_with(fbc_db, operator, bundle)

    async def test_check_operator_flags_operator_when_fbc_check_raises_with_confirmed_targets(self):
        """If the FBC check raises after confirming targets, the operator is still queued."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        bundle = _make_bundle()
        # Simulate _check_fbc_per_version having confirmed a target before raising.
        pipeline.fbc_rebuild_targets_by_operator = {operator.nvr: {'4.14'}}

        async def boom(*args, **kwargs):
            raise RuntimeError('db boom')

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=bundle),
            patch.object(pipeline, 'check_fbc_exists', side_effect=boom),
        ):
            with self.assertRaises(RuntimeError):
                await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        # Confirmed rebuild work is preserved and the error still propagates.
        self.assertIn(operator, pipeline.operators_without_fbcs)

    async def test_check_operator_reraises_without_flagging_when_no_confirmed_targets(self):
        """A single-check FBC error with no recorded targets propagates without queuing."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        bundle = _make_bundle()

        async def boom(*args, **kwargs):
            raise RuntimeError('db boom')

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=bundle),
            patch.object(pipeline, 'check_fbc_exists', side_effect=boom),
        ):
            with self.assertRaises(RuntimeError):
                await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        self.assertNotIn(operator, pipeline.operators_without_fbcs)

    async def test_check_operator_success_bundle_and_fbc(self):
        """Operator with both bundle and FBC should not be tracked."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        bundle = _make_bundle()
        fbc = _make_fbc()
        bundle_db = MagicMock(name='bundle_db')
        fbc_db = MagicMock(name='fbc_db')

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=bundle) as mock_bundle,
            patch.object(pipeline, 'check_fbc_exists', new_callable=AsyncMock, return_value=fbc) as mock_fbc,
        ):
            await pipeline.check_operator(bundle_db, fbc_db, operator)

        self.assertNotIn(operator, pipeline.operators_without_bundles)
        self.assertNotIn(operator, pipeline.operators_without_fbcs)
        mock_bundle.assert_awaited_once_with(bundle_db, operator)
        # The FBC existence check must receive the FBC DB, the operator, and the successful bundle.
        mock_fbc.assert_awaited_once_with(fbc_db, operator, bundle)

    async def test_check_operator_pending_bundle_skipped(self):
        """Operator with pending bundle should not trigger any action."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        pending_bundle = _make_bundle(outcome=KonfluxBuildOutcome.PENDING)

        with patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=pending_bundle):
            await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        self.assertEqual(len(pipeline.operators_without_bundles), 0)
        self.assertEqual(len(pipeline.operators_without_fbcs), 0)

    async def test_check_operator_failed_fbc(self):
        """Operator with failed FBC should be added to operators_without_fbcs."""
        pipeline = self._make_pipeline()
        operator = _make_operator()
        bundle = _make_bundle()
        failed_fbc = _make_fbc(outcome=KonfluxBuildOutcome.FAILURE)

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=bundle),
            patch.object(pipeline, 'check_fbc_exists', new_callable=AsyncMock, return_value=failed_fbc),
        ):
            await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        self.assertIn(operator, pipeline.operators_without_fbcs)


class TestTriggerBuilds(unittest.TestCase):
    """Tests for trigger_bundle_builds and trigger_fbc_builds methods."""

    def setUp(self):
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = False
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()

        # Mock KonfluxDb to prevent real BigQuery connections
        patcher = patch('pyartcd.pipelines.layered_products_scan_konflux.KonfluxDb')
        patcher.start()
        self.addCleanup(patcher.stop)

    def _make_pipeline(self):
        pipeline = LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.5',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )
        return pipeline

    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun')
    @patch(
        'pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run',
        return_value='olm-bundle-konflux-oadp-1-5-abc',
    )
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True)
    def test_trigger_bundle_builds_tekton(self, _mock_ctx, mock_start, mock_annotate):
        pipeline = self._make_pipeline()
        operators = [_make_operator(nvr='op-1'), _make_operator(nvr='op-2')]

        pipeline.trigger_bundle_builds(operators)

        mock_start.assert_called_once_with(
            pipeline_name='olm-bundle-konflux',
            params={
                'version': '1.5',
                'assembly': 'stream',
                'group': 'oadp-1.5',
                'operator-nvrs': 'op-1,op-2',
                'data-path': 'https://github.com/openshift-eng/ocp-build-data',
                'data-gitref': '',
                'dry-run': 'false',
            },
            parent_run=None,
            rebuilt_from=None,
            use_current_parent=False,
        )
        mock_annotate.assert_called_once_with(_recovered_annotation('olm-bundle-konflux-oadp-1-5-abc'))

    def test_trigger_fbc_builds_no_target_versions_raises(self):
        """When ocp_target_versions is empty, trigger_fbc_builds raises RuntimeError."""
        pipeline = self._make_pipeline()
        operators = [_make_operator(nvr='op-1')]

        with self.assertRaises(RuntimeError) as ctx:
            pipeline.trigger_fbc_builds(operators)
        self.assertIn('No OCP_TARGET_VERSIONS configured', str(ctx.exception))

    @patch('pyartcd.pipelines.layered_products_scan_konflux.jenkins.start_olm_bundle_konflux')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=False)
    def test_trigger_bundle_builds_jenkins(self, _mock_ctx, mock_jenkins_start):
        pipeline = self._make_pipeline()
        operators = [_make_operator(nvr='op-1'), _make_operator(nvr='op-2')]

        pipeline.trigger_bundle_builds(operators)

        mock_jenkins_start.assert_called_once_with(
            build_version='1.5',
            assembly='stream',
            operator_nvrs=['op-1', 'op-2'],
            group='oadp-1.5',
            doozer_data_path='https://github.com/openshift-eng/ocp-build-data',
            doozer_data_gitref='',
            force_release=False,
        )

    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True)
    def test_trigger_fbc_builds_tekton_multiple_target_versions(self, _mock_ctx, mock_start, mock_annotate):
        """With multiple OCP target versions, a separate PipelineRun is created for each."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15', '4.16']
        operators = [_make_operator(nvr='op-1')]
        pipeline.fbc_rebuild_targets_by_operator = {'op-1': {'4.14', '4.15', '4.16'}}

        mock_start.side_effect = [
            'build-fbc-oadp-1-5-v414',
            'build-fbc-oadp-1-5-v415',
            'build-fbc-oadp-1-5-v416',
        ]

        pipeline.trigger_fbc_builds(operators)

        self.assertEqual(mock_start.call_count, 3)
        for i, tv in enumerate(['4.14', '4.15', '4.16']):
            call_params = mock_start.call_args_list[i].kwargs['params']
            self.assertEqual(call_params['ocp-target-version'], tv)
            self.assertEqual(call_params['force'], 'true')

        self.assertEqual(mock_annotate.call_count, 3)
        mock_annotate.assert_any_call(_recovered_annotation('build-fbc-oadp-1-5-v414'))
        mock_annotate.assert_any_call(_recovered_annotation('build-fbc-oadp-1-5-v415'))
        mock_annotate.assert_any_call(_recovered_annotation('build-fbc-oadp-1-5-v416'))

    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun')
    @patch(
        'pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run',
        return_value='build-fbc-oadp-1-5-v414',
    )
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True)
    def test_trigger_fbc_builds_tekton_single_target_version(self, _mock_ctx, mock_start, mock_annotate):
        """With a single OCP target version, one PipelineRun is created with ocp-target-version."""
        pipeline = self._make_pipeline()
        # Simulate post-load_ocp_target_versions state (group.yml version, not group-name MAJOR.MINOR)
        pipeline.version = '1.5.8'
        pipeline.ocp_target_versions = ['4.14']
        operators = [_make_operator(nvr='op-1')]
        pipeline.fbc_rebuild_targets_by_operator = {'op-1': {'4.14'}}

        pipeline.trigger_fbc_builds(operators)

        mock_start.assert_called_once_with(
            pipeline_name='build-fbc',
            params={
                'version': '1.5.8',
                'assembly': 'stream',
                'group': 'oadp-1.5',
                'operator-nvrs': 'op-1',
                'data-path': 'https://github.com/openshift-eng/ocp-build-data',
                'data-gitref': '',
                'dry-run': 'false',
                'ocp-target-version': '4.14',
                'force': 'true',
            },
            parent_run=None,
            rebuilt_from=None,
            use_current_parent=False,
        )
        mock_annotate.assert_called_once_with(_recovered_annotation('build-fbc-oadp-1-5-v414'))

    def test_trigger_fbc_builds_jenkins_no_target_versions_raises(self):
        """Jenkins fallback: no target versions raises RuntimeError."""
        pipeline = self._make_pipeline()
        operators = [_make_operator(nvr='op-1')]

        with self.assertRaises(RuntimeError) as ctx:
            pipeline.trigger_fbc_builds(operators)
        self.assertIn('No OCP_TARGET_VERSIONS configured', str(ctx.exception))

    @patch('pyartcd.pipelines.layered_products_scan_konflux.jenkins.start_build_fbc')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=False)
    def test_trigger_fbc_builds_jenkins_multiple_target_versions(self, _mock_ctx, mock_jenkins_start):
        """Jenkins fallback: with target versions triggers one build-fbc per version."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']
        operators = [_make_operator(nvr='op-1')]
        pipeline.fbc_rebuild_targets_by_operator = {'op-1': {'4.14', '4.15'}}

        pipeline.trigger_fbc_builds(operators)

        self.assertEqual(mock_jenkins_start.call_count, 2)
        mock_jenkins_start.assert_any_call(
            version='1.5',
            assembly='stream',
            operator_nvrs=['op-1'],
            dry_run=False,
            group='oadp-1.5',
            ocp_target_version='4.14',
            force_build=True,
        )
        mock_jenkins_start.assert_any_call(
            version='1.5',
            assembly='stream',
            operator_nvrs=['op-1'],
            dry_run=False,
            group='oadp-1.5',
            ocp_target_version='4.15',
            force_build=True,
        )

    def test_trigger_bundle_builds_dry_run(self):
        self.runtime.dry_run = True
        pipeline = self._make_pipeline()
        operators = [_make_operator(nvr='op-1')]

        with patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run') as mock_start:
            pipeline.trigger_bundle_builds(operators)
            mock_start.assert_not_called()

    def test_trigger_fbc_builds_dry_run(self):
        self.runtime.dry_run = True
        pipeline = self._make_pipeline()
        operators = [_make_operator(nvr='op-1')]

        with patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run') as mock_start:
            pipeline.trigger_fbc_builds(operators)
            mock_start.assert_not_called()


class TestFbcRebuildTargetScoping(unittest.TestCase):
    """trigger_fbc_builds must rebuild ONLY the missing/failed targets per operator.

    Regression coverage for ART-27001: a healthy target with a current FBC must
    not be force-rebuilt just because a different target failed for the operator.
    """

    def setUp(self):
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = False
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()

        patcher = patch('pyartcd.pipelines.layered_products_scan_konflux.KonfluxDb')
        patcher.start()
        self.addCleanup(patcher.stop)

    def _make_pipeline(self):
        return LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.5',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run', return_value='build-fbc-x')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True)
    def test_only_failed_or_missing_target_rebuilt_tekton(self, _mock_ctx, mock_start, _mock_annotate):
        """Target A success + target B failed/missing => only B is rebuilt (A is NOT triggered)."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']
        operator = _make_operator(nvr='op-1')
        # 4.14 is healthy; only 4.15 needs a rebuild.
        pipeline.fbc_rebuild_targets_by_operator = {'op-1': {'4.15'}}

        pipeline.trigger_fbc_builds([operator])

        # Exactly one build-fbc, and only for the failing/missing target version.
        mock_start.assert_called_once()
        params = mock_start.call_args.kwargs['params']
        self.assertEqual(params['ocp-target-version'], '4.15')
        self.assertEqual(params['operator-nvrs'], 'op-1')
        self.assertEqual(params['force'], 'true')

    @patch('pyartcd.pipelines.layered_products_scan_konflux.jenkins.start_build_fbc')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=False)
    def test_only_failed_or_missing_target_rebuilt_jenkins(self, _mock_ctx, mock_jenkins_start):
        """Jenkins branch is scoped the same way: only the failing/missing target is rebuilt."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']
        operator = _make_operator(nvr='op-1')
        pipeline.fbc_rebuild_targets_by_operator = {'op-1': {'4.15'}}

        pipeline.trigger_fbc_builds([operator])

        mock_jenkins_start.assert_called_once_with(
            version='1.5',
            assembly='stream',
            operator_nvrs=['op-1'],
            dry_run=False,
            group='oadp-1.5',
            ocp_target_version='4.15',
            force_build=True,
        )

    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run', return_value='build-fbc-x')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True)
    def test_all_targets_missing_triggers_all(self, _mock_ctx, mock_start, _mock_annotate):
        """Operator with all targets missing => all targets triggered."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']
        operator = _make_operator(nvr='op-1')
        pipeline.fbc_rebuild_targets_by_operator = {'op-1': {'4.14', '4.15'}}

        pipeline.trigger_fbc_builds([operator])

        self.assertEqual(mock_start.call_count, 2)
        triggered_versions = {call.kwargs['params']['ocp-target-version'] for call in mock_start.call_args_list}
        self.assertEqual(triggered_versions, {'4.14', '4.15'})

    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run', return_value='build-fbc-x')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True)
    def test_all_targets_present_triggers_none(self, _mock_ctx, mock_start, _mock_annotate):
        """Operator with all targets present/pending (empty rebuild set) => no FBC trigger."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']
        operator = _make_operator(nvr='op-1')
        pipeline.fbc_rebuild_targets_by_operator = {'op-1': set()}

        pipeline.trigger_fbc_builds([operator])

        mock_start.assert_not_called()

    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run', return_value='build-fbc-x')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True)
    def test_per_operator_scoping_across_multiple_operators(self, _mock_ctx, mock_start, _mock_annotate):
        """Each target rebuilds only the operators that need it."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']
        op1 = _make_operator(name='op1', nvr='op1-1')
        op2 = _make_operator(name='op2', nvr='op2-1')
        # op1 needs only 4.14; op2 needs only 4.15.
        pipeline.fbc_rebuild_targets_by_operator = {'op1-1': {'4.14'}, 'op2-1': {'4.15'}}

        pipeline.trigger_fbc_builds([op1, op2])

        self.assertEqual(mock_start.call_count, 2)
        by_version = {
            call.kwargs['params']['ocp-target-version']: call.kwargs['params']['operator-nvrs']
            for call in mock_start.call_args_list
        }
        self.assertEqual(by_version, {'4.14': 'op1-1', '4.15': 'op2-1'})

    @staticmethod
    def _fbc_source_run(operator_nvrs_value: str, uid: str = 'prev-fbc-uid', name: str = 'build-fbc-prev'):
        """A prior FBC PipelineRun whose operator-nvrs param drives operator_nvrs()."""
        return {
            'metadata': {'uid': uid, 'name': name, 'namespace': 'art-cd'},
            'spec': {
                'pipelineRef': {'name': 'build-fbc'},
                'params': [{'name': 'operator-nvrs', 'value': operator_nvrs_value}],
            },
        }

    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run', return_value='build-fbc-x')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True)
    @patch('pyartcd.pipelines.layered_products_scan_konflux.RecoveryPlanner')
    def test_recovery_run_scoped_subset_drops_full_attempt_lineage(
        self, mock_planner_cls, _mock_ctx, mock_start, _mock_annotate
    ):
        """Resolved-parent recovery scoped to a subset must drop the source attempt's lineage.

        When a resolved bundle parent matches a previous multi-operator FBC run, the
        RecoveryPlanner replays that whole attempt's operator list. The FBC call site
        must (1) restrict operator-nvrs to the selected target operator (finding 2),
        and (2) drop the full-attempt rebuilt_from lineage so PipelineHealth does not
        mark op2/op3 as repaired by this scoped run (finding A).
        """
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14']
        op1 = _make_operator(name='op1', nvr='op1-1')
        bundle1 = _make_bundle(name='op1-bundle', nvr='op1-bundle-1', operator_nvr='op1-1')
        # Only op1 needs 4.14 this cycle; its bundle is the per-target parent input.
        pipeline.fbc_rebuild_targets_by_operator = {'op1-1': {'4.14'}}
        pipeline.bundles_by_operator = {'op1-1': bundle1}

        planner = mock_planner_cls.return_value
        source = self._fbc_source_run('op1-1,op2-1,op3-1')
        # Planner replays the whole prior attempt (op1 + op2 + op3) for the resolved parent.
        planner.plan.return_value = [
            {
                'pipeline_name': 'build-fbc',
                'params': {
                    'version': pipeline.version,
                    'assembly': 'stream',
                    'group': 'oadp-1.5',
                    'operator-nvrs': 'op1-1,op2-1,op3-1',
                    'data-path': 'https://github.com/openshift-eng/ocp-build-data',
                    'data-gitref': '',
                    'dry-run': 'false',
                    'ocp-target-version': '4.14',
                    'force': 'true',
                },
                'parent_run': {'metadata': {'uid': 'parent-uid'}},
                'rebuilt_from': source,
                'use_current_parent': False,
            }
        ]

        pipeline.trigger_fbc_builds([op1])

        # finding 2 (nitpick): the planner is handed the target-specific parents mapping
        # (op1's NVR -> op1's successful bundle), exercising the resolved-parent path.
        planner.plan.assert_called_once()
        plan_args = planner.plan.call_args.args
        self.assertEqual(plan_args[0], 'build-fbc')
        self.assertEqual(plan_args[1]['ocp-target-version'], '4.14')
        self.assertEqual(plan_args[2], {'op1-1': bundle1})

        mock_start.assert_called_once()
        kwargs = mock_start.call_args.kwargs
        # Only the selected target operator is submitted; op2/op3 are filtered out.
        self.assertEqual(kwargs['params']['operator-nvrs'], 'op1-1')
        # finding A: scoped to a strict subset → full-attempt rebuilt_from lineage dropped.
        self.assertIsNone(kwargs['rebuilt_from'])
        # The build-chain parent lineage is still preserved.
        self.assertEqual(kwargs['parent_run'], {'metadata': {'uid': 'parent-uid'}})
        planner.close.assert_called_once()

    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run', return_value='build-fbc-x')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True)
    @patch('pyartcd.pipelines.layered_products_scan_konflux.RecoveryPlanner')
    def test_recovery_run_full_coverage_keeps_lineage(self, mock_planner_cls, _mock_ctx, mock_start, _mock_annotate):
        """When the scoped replay still covers the WHOLE source attempt, keep lineage."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14']
        op1 = _make_operator(name='op1', nvr='op1-1')
        op2 = _make_operator(name='op2', nvr='op2-1')
        b1 = _make_bundle(name='op1-bundle', nvr='op1-bundle-1', operator_nvr='op1-1')
        b2 = _make_bundle(name='op2-bundle', nvr='op2-bundle-1', operator_nvr='op2-1')
        # Both operators need 4.14, so the scoped set covers the whole source attempt.
        pipeline.fbc_rebuild_targets_by_operator = {'op1-1': {'4.14'}, 'op2-1': {'4.14'}}
        pipeline.bundles_by_operator = {'op1-1': b1, 'op2-1': b2}

        planner = mock_planner_cls.return_value
        source = self._fbc_source_run('op1-1,op2-1')
        planner.plan.return_value = [
            {
                'pipeline_name': 'build-fbc',
                'params': {
                    'version': pipeline.version,
                    'assembly': 'stream',
                    'group': 'oadp-1.5',
                    'operator-nvrs': 'op1-1,op2-1',
                    'data-path': 'https://github.com/openshift-eng/ocp-build-data',
                    'data-gitref': '',
                    'dry-run': 'false',
                    'ocp-target-version': '4.14',
                    'force': 'true',
                },
                'parent_run': {'metadata': {'uid': 'parent-uid'}},
                'rebuilt_from': source,
                'use_current_parent': False,
            }
        ]

        pipeline.trigger_fbc_builds([op1, op2])

        mock_start.assert_called_once()
        kwargs = mock_start.call_args.kwargs
        self.assertEqual(kwargs['params']['operator-nvrs'], 'op1-1,op2-1')
        # Full coverage of the source attempt → lineage retained.
        self.assertIs(kwargs['rebuilt_from'], source)
        self.assertEqual(kwargs['parent_run'], {'metadata': {'uid': 'parent-uid'}})


class TestNaming(unittest.TestCase):
    """Tests for get_bundle_name and get_fbc_name helper methods."""

    def setUp(self):
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = True
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()

        patcher = patch('pyartcd.pipelines.layered_products_scan_konflux.KonfluxDb')
        patcher.start()
        self.addCleanup(patcher.stop)

    def _make_pipeline(self):
        return LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.5',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

    def test_get_bundle_name_default(self):
        pipeline = self._make_pipeline()
        self.assertEqual(pipeline.get_bundle_name('oadp-operator'), 'oadp-operator-bundle')

    def test_get_bundle_name_with_override(self):
        pipeline = self._make_pipeline()
        pipeline.bundle_names_by_operator = {'oadp-operator': 'my-custom-bundle'}
        self.assertEqual(pipeline.get_bundle_name('oadp-operator'), 'my-custom-bundle')

    def test_get_fbc_name(self):
        pipeline = self._make_pipeline()
        self.assertEqual(pipeline.get_fbc_name('oadp-operator'), 'oadp-operator-fbc')


class TestCheckFbcExists(unittest.IsolatedAsyncioTestCase):
    """Tests for check_fbc_exists, including per-version logic."""

    def setUp(self):
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = True
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()

        patcher = patch('pyartcd.pipelines.layered_products_scan_konflux.KonfluxDb')
        patcher.start()
        self.addCleanup(patcher.stop)

    def _make_pipeline(self):
        return LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='oadp-1.5',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

    async def test_per_version_all_exist(self):
        """When all OCP target versions have successful FBCs, return a SUCCESS FBC."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']

        operator = _make_operator()
        bundle = _make_bundle()

        fbc_414 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.14')
        fbc_415 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.15')

        mock_fbc_db = MagicMock()

        async def mock_search(**kwargs):
            extra_patterns = kwargs.get('extra_patterns', {})
            nvr_pattern = extra_patterns.get('nvr', '')
            where = kwargs.get('where', {})
            outcome = where.get('outcome')

            if outcome == KonfluxBuildOutcome.SUCCESS:
                if r'4\.14' in nvr_pattern:
                    yield fbc_414
                elif r'4\.15' in nvr_pattern:
                    yield fbc_415

        mock_fbc_db.search_builds_by_fields = mock_search

        result = await pipeline.check_fbc_exists(mock_fbc_db, operator, bundle)
        self.assertIsNotNone(result)
        self.assertEqual(result.outcome, KonfluxBuildOutcome.SUCCESS)

    async def test_per_version_one_missing(self):
        """When one OCP target version is missing an FBC, return None."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']

        operator = _make_operator()
        bundle = _make_bundle()

        fbc_414 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.14')

        mock_fbc_db = MagicMock()

        async def mock_search(**kwargs):
            extra_patterns = kwargs.get('extra_patterns', {})
            nvr_pattern = extra_patterns.get('nvr', '')
            where = kwargs.get('where', {})
            outcome = where.get('outcome')

            if outcome == KonfluxBuildOutcome.SUCCESS:
                if r'4\.14' in nvr_pattern:
                    yield fbc_414
                # No FBC for 4.15 → nothing yielded
            # PENDING/FAILURE checks yield nothing too
            return

        mock_fbc_db.search_builds_by_fields = mock_search

        result = await pipeline.check_fbc_exists(mock_fbc_db, operator, bundle)
        self.assertIsNone(result)

    async def test_no_target_versions_original_behavior(self):
        """Without OCP target versions, use original single-check behaviour."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = []

        operator = _make_operator()
        bundle = _make_bundle()
        fbc = _make_fbc()

        mock_fbc_db = MagicMock()

        async def mock_search(**kwargs):
            where = kwargs.get('where', {})
            outcome = where.get('outcome')
            if outcome == KonfluxBuildOutcome.SUCCESS:
                yield fbc

        mock_fbc_db.search_builds_by_fields = mock_search

        result = await pipeline.check_fbc_exists(mock_fbc_db, operator, bundle)
        self.assertIsNotNone(result)
        self.assertEqual(result.outcome, KonfluxBuildOutcome.SUCCESS)

    async def test_per_version_missing_detected_despite_pending_other(self):
        """Missing 4.15 must be detected even when 4.14 is pending.

        Before the fix, _check_fbc_per_version returned immediately on a
        pending record, masking missing FBCs for later versions. The
        corrected method checks ALL versions and prioritises missing
        over pending.
        """
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']

        operator = _make_operator()
        bundle = _make_bundle()

        pending_414 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.14', outcome=KonfluxBuildOutcome.PENDING)

        mock_fbc_db = MagicMock()

        async def mock_search(**kwargs):
            extra_patterns = kwargs.get('extra_patterns', {})
            nvr_pattern = extra_patterns.get('nvr', '')
            where = kwargs.get('where', {})
            outcome = where.get('outcome')

            if outcome == KonfluxBuildOutcome.PENDING and r'4\.14' in nvr_pattern:
                yield pending_414
            # 4.14 has no SUCCESS, 4.15 has nothing at all → missing

        mock_fbc_db.search_builds_by_fields = mock_search

        result = await pipeline.check_fbc_exists(mock_fbc_db, operator, bundle)
        # Missing version detected → returns None (triggers rebuild)
        self.assertIsNone(result)

    async def test_per_version_all_pending_returns_pending(self):
        """When all versions have pending FBCs (none missing), return a pending record."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']

        operator = _make_operator()
        bundle = _make_bundle()

        pending_414 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.14', outcome=KonfluxBuildOutcome.PENDING)
        pending_415 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.15', outcome=KonfluxBuildOutcome.PENDING)

        mock_fbc_db = MagicMock()

        async def mock_search(**kwargs):
            extra_patterns = kwargs.get('extra_patterns', {})
            nvr_pattern = extra_patterns.get('nvr', '')
            where = kwargs.get('where', {})
            outcome = where.get('outcome')

            if outcome == KonfluxBuildOutcome.PENDING:
                if r'4\.14' in nvr_pattern:
                    yield pending_414
                elif r'4\.15' in nvr_pattern:
                    yield pending_415
            # No SUCCESS for either version

        mock_fbc_db.search_builds_by_fields = mock_search

        result = await pipeline.check_fbc_exists(mock_fbc_db, operator, bundle)
        # All versions have pending FBCs, none missing → returns pending record
        self.assertIsNotNone(result)
        self.assertEqual(result.outcome, KonfluxBuildOutcome.PENDING)

    async def test_per_version_records_only_missing_target(self):
        """The recorded rebuild set holds only the missing target, not the healthy one."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']

        operator = _make_operator()
        bundle = _make_bundle()

        fbc_414 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.14')

        mock_fbc_db = MagicMock()

        async def mock_search(**kwargs):
            extra_patterns = kwargs.get('extra_patterns', {})
            nvr_pattern = extra_patterns.get('nvr', '')
            where = kwargs.get('where', {})
            outcome = where.get('outcome')

            if outcome == KonfluxBuildOutcome.SUCCESS and r'4\.14' in nvr_pattern:
                yield fbc_414
            # 4.15 has nothing at all → missing

        mock_fbc_db.search_builds_by_fields = mock_search

        result = await pipeline.check_fbc_exists(mock_fbc_db, operator, bundle)
        self.assertIsNone(result)
        # Only the missing target (4.15) is recorded; the healthy 4.14 is not.
        self.assertEqual(pipeline.fbc_rebuild_targets_by_operator[operator.nvr], {'4.15'})

    async def test_per_version_records_failed_then_missing_then_healthy(self):
        """Failed target first, then missing, then healthy: no early-return, healthy excluded.

        Ordering the FAILED target first proves the scan does not short-circuit on
        the first failure, and the trailing healthy target proves successes are not
        swept into the rebuild set.
        """
        pipeline = self._make_pipeline()
        # Deliberate order: 4.14 FAILED, 4.15 MISSING, 4.16 HEALTHY.
        pipeline.ocp_target_versions = ['4.14', '4.15', '4.16']

        operator = _make_operator()
        bundle = _make_bundle()

        pending_414 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.14', outcome=KonfluxBuildOutcome.PENDING)
        failed_414 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.14', outcome=KonfluxBuildOutcome.FAILURE)
        fbc_416 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.16')

        mock_fbc_db = MagicMock()

        async def mock_search(**kwargs):
            extra_patterns = kwargs.get('extra_patterns', {})
            nvr_pattern = extra_patterns.get('nvr', '')
            where = kwargs.get('where', {})
            outcome = where.get('outcome')

            # Failure sub-query: outcome is a list of failure outcomes keyed by nvr
            if isinstance(outcome, list):
                if where.get('nvr') == pending_414.nvr:
                    yield failed_414
                return

            # 4.14 → pending record that resolves to a failure
            if outcome == KonfluxBuildOutcome.PENDING and r'4\.14' in nvr_pattern:
                yield pending_414
            # 4.15 → nothing at all (missing)
            # 4.16 → successful FBC (healthy)
            elif outcome == KonfluxBuildOutcome.SUCCESS and r'4\.16' in nvr_pattern:
                yield fbc_416

        mock_fbc_db.search_builds_by_fields = mock_search

        result = await pipeline.check_fbc_exists(mock_fbc_db, operator, bundle)
        # Operator is flagged; exactly the failed + missing targets are recorded,
        # and the healthy 4.16 is excluded.
        self.assertIsNone(result)
        self.assertEqual(pipeline.fbc_rebuild_targets_by_operator[operator.nvr], {'4.14', '4.15'})

    async def test_per_version_all_exist_records_empty_rebuild_set(self):
        """When every target has a successful FBC, the rebuild set is empty."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']

        operator = _make_operator()
        bundle = _make_bundle()

        fbc_414 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.14')
        fbc_415 = _make_fbc(nvr='oadp-operator-fbc-1.5-1.ocp4.15')

        mock_fbc_db = MagicMock()

        async def mock_search(**kwargs):
            extra_patterns = kwargs.get('extra_patterns', {})
            nvr_pattern = extra_patterns.get('nvr', '')
            where = kwargs.get('where', {})
            outcome = where.get('outcome')

            if outcome == KonfluxBuildOutcome.SUCCESS:
                if r'4\.14' in nvr_pattern:
                    yield fbc_414
                elif r'4\.15' in nvr_pattern:
                    yield fbc_415

        mock_fbc_db.search_builds_by_fields = mock_search

        result = await pipeline.check_fbc_exists(mock_fbc_db, operator, bundle)
        self.assertIsNotNone(result)
        self.assertEqual(pipeline.fbc_rebuild_targets_by_operator[operator.nvr], set())

    async def test_per_version_confirmed_targets_persist_when_later_query_raises(self):
        """A later target's query error must not drop already-confirmed rebuild targets."""
        pipeline = self._make_pipeline()
        pipeline.ocp_target_versions = ['4.14', '4.15']

        operator = _make_operator()
        bundle = _make_bundle()

        mock_fbc_db = MagicMock()

        async def mock_search(**kwargs):
            extra_patterns = kwargs.get('extra_patterns', {})
            nvr_pattern = extra_patterns.get('nvr', '')
            # 4.14 is confirmed missing (nothing yielded); querying 4.15 blows up.
            if r'4\.15' in nvr_pattern:
                raise RuntimeError('db boom')
            return
            yield  # pragma: no cover - makes this an async generator

        mock_fbc_db.search_builds_by_fields = mock_search

        with self.assertRaises(RuntimeError):
            await pipeline.check_fbc_exists(mock_fbc_db, operator, bundle)

        # 4.14 was confirmed missing before 4.15 raised → persisted despite the error.
        self.assertEqual(pipeline.fbc_rebuild_targets_by_operator[operator.nvr], {'4.14'})


class TestStageReleaseGate(unittest.IsolatedAsyncioTestCase):
    """Tests for holding back FBC builds until the bundle reached the stage registry."""

    def setUp(self):
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = True
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()

        # Mock KonfluxDb to prevent real BigQuery connections
        patcher = patch('pyartcd.pipelines.layered_products_scan_konflux.KonfluxDb')
        patcher.start()
        self.addCleanup(patcher.stop)

    def _make_pipeline(self, group='acm-5.0', assembly='stream'):
        return LayeredProductsScanPipeline(
            runtime=self.runtime,
            group=group,
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly=assembly,
            data_gitref='',
            image_list='',
        )

    async def test_stage_missing_queues_force_release_and_no_fbc(self):
        pipeline = self._make_pipeline()
        pipeline._check_stage_release = True
        operator = _make_operator(name='multiclusterhub-operator', nvr='mch-5.0-1')

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=_make_bundle()),
            patch.object(pipeline, 'check_stage_registry', new_callable=AsyncMock, return_value=False),
            patch.object(pipeline, 'check_fbc_exists', new_callable=AsyncMock) as mock_fbc,
        ):
            await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        self.assertIn(operator, pipeline.operators_needing_stage_release)
        self.assertEqual(pipeline.operators_without_fbcs, [])
        mock_fbc.assert_not_called()

    async def test_stage_present_checks_fbc(self):
        pipeline = self._make_pipeline()
        pipeline._check_stage_release = True
        operator = _make_operator(name='multiclusterhub-operator', nvr='mch-5.0-1')

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=_make_bundle()),
            patch.object(pipeline, 'check_stage_registry', new_callable=AsyncMock, return_value=True),
            patch.object(pipeline, 'check_fbc_exists', new_callable=AsyncMock, return_value=None),
        ):
            await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        self.assertEqual(pipeline.operators_needing_stage_release, [])
        self.assertIn(operator, pipeline.operators_without_fbcs)

    async def test_stage_inconclusive_does_nothing(self):
        pipeline = self._make_pipeline()
        pipeline._check_stage_release = True
        operator = _make_operator(name='multiclusterhub-operator', nvr='mch-5.0-1')

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=_make_bundle()),
            patch.object(pipeline, 'check_stage_registry', new_callable=AsyncMock, return_value=None),
            patch.object(pipeline, 'check_fbc_exists', new_callable=AsyncMock) as mock_fbc,
        ):
            await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        self.assertEqual(pipeline.operators_needing_stage_release, [])
        self.assertEqual(pipeline.operators_without_fbcs, [])
        mock_fbc.assert_not_called()

    async def test_stage_check_disabled_skips_registry(self):
        pipeline = self._make_pipeline()
        pipeline._check_stage_release = False
        operator = _make_operator(name='multiclusterhub-operator', nvr='mch-5.0-1')

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=_make_bundle()),
            patch.object(pipeline, 'check_stage_registry', new_callable=AsyncMock) as mock_stage,
            patch.object(pipeline, 'check_fbc_exists', new_callable=AsyncMock, return_value=None),
        ):
            await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        mock_stage.assert_not_called()
        self.assertIn(operator, pipeline.operators_without_fbcs)

    async def test_rebuilding_operator_skips_stage_check(self):
        pipeline = self._make_pipeline()
        pipeline._check_stage_release = True
        pipeline.rebuilding_images = ['multiclusterhub-operator']
        operator = _make_operator(name='multiclusterhub-operator', nvr='mch-5.0-1')

        with (
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock) as mock_bundle,
            patch.object(pipeline, 'check_stage_registry', new_callable=AsyncMock) as mock_stage,
        ):
            await pipeline.check_operator(MagicMock(), MagicMock(), operator)

        mock_bundle.assert_not_called()
        mock_stage.assert_not_called()
        self.assertEqual(pipeline.operators_needing_stage_release, [])

    async def test_check_stage_registry_passes_delivery_repo_and_pullspec(self):
        pipeline = self._make_pipeline()
        pipeline.delivery_repo_by_operator = {'multiclusterhub-operator': 'rhacm2/acm-operator-bundle'}
        operator = _make_operator(name='multiclusterhub-operator', nvr='mch-5.0-1')
        bundle = _make_bundle()
        bundle.image_pullspec = 'quay.io/redhat-user-workloads/ocp-art-tenant/art-images@sha256:abc123'

        with patch(
            'pyartcd.pipelines.layered_products_scan_konflux.check_bundle_in_stage_registry',
            new_callable=AsyncMock,
            return_value=True,
        ) as mock_check:
            result = await pipeline.check_stage_registry(operator, bundle)

        self.assertTrue(result)
        mock_check.assert_awaited_once_with(
            'rhacm2/acm-operator-bundle',
            'quay.io/redhat-user-workloads/ocp-art-tenant/art-images@sha256:abc123',
            'mch-5.0-1',
            pipeline.logger,
        )

    @patch('pyartcd.pipelines.layered_products_scan_konflux.exectools.cmd_gather_async', new_callable=AsyncMock)
    async def test_load_operator_names_reads_delivery_repo(self, mock_cmd):
        pipeline = self._make_pipeline()
        mock_cmd.return_value = (
            0,
            'multiclusterhub-operator\tacm-operator-bundle\trhacm2/acm-operator-bundle\nother-operator\tother-bundle\t',
            '',
        )

        names = await pipeline.load_operator_names()

        self.assertEqual(names, {'multiclusterhub-operator', 'other-operator'})
        self.assertEqual(pipeline.delivery_repo_by_operator, {'multiclusterhub-operator': 'rhacm2/acm-operator-bundle'})

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_init_enables_gate_for_group_with_plan(self, mock_load):
        mock_load.return_value = {'product': 'rhacm2'}
        pipeline = self._make_pipeline()

        await pipeline._init_stage_release_check()

        self.assertTrue(pipeline._check_stage_release)

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_init_disables_gate_without_plan(self, mock_load):
        mock_load.return_value = {}
        pipeline = self._make_pipeline(group='oadp-1.5')

        await pipeline._init_stage_release_check()

        self.assertFalse(pipeline._check_stage_release)

    @patch('pyartcd.pipelines.layered_products_scan_konflux.load_group_config', new_callable=AsyncMock)
    async def test_init_disables_gate_for_non_stream_assembly(self, mock_load):
        pipeline = self._make_pipeline(assembly='5.0.1')

        await pipeline._init_stage_release_check()

        self.assertFalse(pipeline._check_stage_release)
        mock_load.assert_not_called()

    async def test_scan_triggers_force_release_instead_of_fbc(self):
        pipeline = self._make_pipeline()
        operator = _make_operator(name='multiclusterhub-operator', nvr='mch-5.0-1')

        with (
            patch(
                'pyartcd.pipelines.layered_products_scan_konflux.load_group_config',
                new_callable=AsyncMock,
                return_value={'product': 'rhacm2', 'OCP_TARGET_VERSIONS': ['5.0']},
            ),
            patch.object(
                pipeline, 'load_operator_names', new_callable=AsyncMock, return_value={'multiclusterhub-operator'}
            ),
            patch.object(pipeline, 'get_latest_operator_builds', new_callable=AsyncMock, return_value=[operator]),
            patch.object(pipeline, 'check_bundle_exists', new_callable=AsyncMock, return_value=_make_bundle()),
            patch.object(pipeline, 'check_stage_registry', new_callable=AsyncMock, return_value=False),
            patch.object(pipeline, 'trigger_bundle_builds') as mock_trigger_bundle,
            patch.object(pipeline, 'trigger_fbc_builds') as mock_trigger_fbc,
        ):
            await pipeline.scan_for_missing_bundles_fbcs()

        mock_trigger_bundle.assert_called_once_with([operator], force_release=True)
        mock_trigger_fbc.assert_not_called()


class TestTriggerForceRelease(unittest.TestCase):
    """Tests for force-release bundle triggers."""

    def setUp(self):
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = False
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()

        # Mock KonfluxDb to prevent real BigQuery connections
        patcher = patch('pyartcd.pipelines.layered_products_scan_konflux.KonfluxDb')
        patcher.start()
        self.addCleanup(patcher.stop)

    def _make_pipeline(self):
        return LayeredProductsScanPipeline(
            runtime=self.runtime,
            group='acm-5.0',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.annotate_current_pipelinerun')
    @patch(
        'pyartcd.pipelines.layered_products_scan_konflux.tekton.start_pipeline_run',
        return_value='olm-bundle-konflux-acm-5-0-abc',
    )
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=True)
    def test_force_release_tekton(self, _mock_ctx, mock_start, mock_annotate):
        pipeline = self._make_pipeline()

        pipeline.trigger_bundle_builds([_make_operator(nvr='op-1')], force_release=True)

        mock_start.assert_called_once_with(
            pipeline_name='olm-bundle-konflux',
            params={
                'version': '5.0',
                'assembly': 'stream',
                'group': 'acm-5.0',
                'operator-nvrs': 'op-1',
                'data-path': 'https://github.com/openshift-eng/ocp-build-data',
                'data-gitref': '',
                'dry-run': 'false',
                'force-release': 'true',
            },
            parent_run=None,
            rebuilt_from=None,
            use_current_parent=False,
        )
        mock_annotate.assert_called_once_with(_recovered_annotation('olm-bundle-konflux-acm-5-0-abc'))

    @patch('pyartcd.pipelines.layered_products_scan_konflux.jenkins.start_olm_bundle_konflux')
    @patch('pyartcd.pipelines.layered_products_scan_konflux.tekton.is_tekton_context', return_value=False)
    def test_force_release_jenkins(self, _mock_ctx, mock_jenkins_start):
        pipeline = self._make_pipeline()

        pipeline.trigger_bundle_builds([_make_operator(nvr='op-1')], force_release=True)

        mock_jenkins_start.assert_called_once_with(
            build_version='5.0',
            assembly='stream',
            operator_nvrs=['op-1'],
            group='acm-5.0',
            doozer_data_path='https://github.com/openshift-eng/ocp-build-data',
            doozer_data_gitref='',
            force_release=True,
        )


if __name__ == '__main__':
    unittest.main()
