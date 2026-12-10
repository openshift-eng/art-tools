#!/usr/bin/env python3

"""
Unit tests for okd_scan pipeline.
"""

import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import yaml
from pyartcd.pipelines.okd_scan import OkdScanPipeline
from pyartcd.runtime import Runtime


class TestOkdScanPipeline(unittest.IsolatedAsyncioTestCase):
    """
    Test OKD scan pipeline functionality.
    """

    def setUp(self):
        """
        Set up test fixtures.
        """
        self.runtime = MagicMock(spec=Runtime)
        self.runtime.dry_run = True
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = lambda self, x: MagicMock()
        title_patch = patch('pyartcd.pipelines.okd_scan.util.update_run_title')
        description_patch = patch('pyartcd.pipelines.okd_scan.util.update_run_description', return_value=None)
        title_patch.start()
        description_patch.start()
        self.addCleanup(title_patch.stop)
        self.addCleanup(description_patch.stop)

    @patch('pyartcd.pipelines.okd_scan.util.is_okd_version_enabled', new_callable=AsyncMock, return_value=True)
    @patch('pyartcd.pipelines.okd_scan.jenkins')
    @patch('pyartcd.pipelines.okd_scan.exectools.cmd_gather_async')
    async def test_no_changes_detected(self, mock_cmd_gather, mock_jenkins, _mock_is_enabled):
        """
        Test pipeline when no changes are detected.
        """
        # Mock scan-sources output with no changed images
        scan_output = yaml.dump({'images': []})
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = OkdScanPipeline(
            runtime=self.runtime,
            version='4.21',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        # Should not trigger any builds
        mock_jenkins.start_okd.assert_not_called()

    @patch('pyartcd.pipelines.okd_scan.util.is_okd_version_enabled', new_callable=AsyncMock, return_value=True)
    @patch('pyartcd.pipelines.okd_scan.jenkins')
    @patch('pyartcd.pipelines.okd_scan.exectools.cmd_gather_async')
    async def test_valid_rebuild_reason_triggers_build(self, mock_cmd_gather, mock_jenkins, _mock_is_enabled):
        """
        Test that images with valid rebuild reasons trigger OKD builds.
        """
        # Set dry_run to False so jenkins.start_okd is actually called
        self.runtime.dry_run = False

        # Mock scan-sources output with changed images
        scan_output = yaml.dump(
            {
                'images': [
                    {'name': 'test-image-1', 'changed': True, 'code': 'NEW_UPSTREAM_COMMIT'},
                    {'name': 'test-image-2', 'changed': True, 'code': 'ANCESTOR_CHANGING'},
                ]
            }
        )
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = OkdScanPipeline(
            runtime=self.runtime,
            version='4.21',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        # Should trigger OKD build with both images
        mock_jenkins.start_okd.assert_called_once_with(
            build_version='4.21', assembly='stream', image_list=['test-image-1', 'test-image-2']
        )

    @patch('pyartcd.pipelines.okd_scan.util.is_okd_version_enabled', new_callable=AsyncMock, return_value=True)
    @patch('pyartcd.pipelines.okd_scan.jenkins')
    @patch('pyartcd.pipelines.okd_scan.exectools.cmd_gather_async')
    async def test_all_changed_images_trigger_build(self, mock_cmd_gather, mock_jenkins, _mock_is_enabled):
        """
        Test that all changed images from scan-sources trigger builds.
        Since we use --variant=okd, doozer only reports valid OKD rebuild reasons.
        """
        # Set dry_run to False so jenkins.start_okd is actually called
        self.runtime.dry_run = False

        # Mock scan-sources output with changed images
        # With --variant=okd, doozer won't report ARCHES_CHANGE or NETWORK_MODE_CHANGE
        scan_output = yaml.dump({'images': [{'name': 'test-image-1', 'changed': True}]})
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = OkdScanPipeline(
            runtime=self.runtime,
            version='4.21',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        # Should trigger build with the changed image
        mock_jenkins.start_okd.assert_called_once_with(
            build_version='4.21', assembly='stream', image_list=['test-image-1']
        )

    @patch('pyartcd.pipelines.okd_scan.util.is_okd_version_enabled', new_callable=AsyncMock, return_value=False)
    @patch('pyartcd.pipelines.okd_scan.jenkins')
    @patch('pyartcd.pipelines.okd_scan.exectools.cmd_gather_async')
    async def test_version_not_enabled_skips_build(self, mock_cmd_gather, mock_jenkins, mock_is_enabled):
        """
        Test that pipeline exits early when group.yml okd.enabled is false or missing.
        """
        pipeline = OkdScanPipeline(
            runtime=self.runtime,
            version='4.23',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        mock_is_enabled.assert_awaited_once()
        # Should exit early without scanning or triggering builds
        mock_cmd_gather.assert_not_called()
        mock_jenkins.start_okd.assert_not_called()

    @patch('pyartcd.pipelines.okd_scan.util.is_okd_version_enabled', new_callable=AsyncMock, return_value=True)
    @patch('pyartcd.pipelines.okd_scan.jenkins')
    @patch('pyartcd.pipelines.okd_scan.exectools.cmd_gather_async')
    async def test_multiple_changed_images(self, mock_cmd_gather, mock_jenkins, _mock_is_enabled):
        """
        Test that multiple changed images all trigger a build.
        With --variant=okd, all reported changes are valid OKD rebuild reasons.
        """
        # Set dry_run to False so jenkins.start_okd is actually called
        self.runtime.dry_run = False

        # Mock scan-sources output with multiple changed images
        # With --variant=okd, doozer has already filtered to valid rebuild reasons
        scan_output = yaml.dump(
            {
                'images': [
                    {'name': 'image-1', 'changed': True},
                    {'name': 'image-2', 'changed': True},
                    {'name': 'image-3', 'changed': True},
                ]
            }
        )
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = OkdScanPipeline(
            runtime=self.runtime,
            version='4.21',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        # Should trigger build with all changed images
        mock_jenkins.start_okd.assert_called_once_with(
            build_version='4.21', assembly='stream', image_list=['image-1', 'image-2', 'image-3']
        )

    @patch('pyartcd.pipelines.okd_scan.util.is_okd_version_enabled', new_callable=AsyncMock, return_value=True)
    @patch('pyartcd.pipelines.okd_scan.jenkins')
    @patch('pyartcd.pipelines.okd_scan.exectools.cmd_gather_async')
    async def test_scan_uses_variant_okd(self, mock_cmd_gather, mock_jenkins, _mock_is_enabled):
        """
        Test that the pipeline calls doozer scan-sources with --variant=okd.
        This ensures filtering happens in doozer, not in Python.
        """
        # Set dry_run to False so pipeline actually runs scan
        self.runtime.dry_run = False

        # Mock scan-sources output
        scan_output = yaml.dump({'images': []})
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = OkdScanPipeline(
            runtime=self.runtime,
            version='4.21',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        # Verify --variant=okd was passed to doozer
        cmd_calls = mock_cmd_gather.call_args_list
        self.assertEqual(len(cmd_calls), 1)
        cmd = cmd_calls[0][0][0]  # First positional argument of first call
        self.assertIn('--variant=okd', cmd)

    @patch('pyartcd.pipelines.okd_scan.util.is_okd_version_enabled', new_callable=AsyncMock, return_value=True)
    @patch('pyartcd.pipelines.okd_scan.jenkins')
    @patch('pyartcd.pipelines.okd_scan.exectools.cmd_gather_async')
    async def test_scan_passes_okd_arches(self, mock_cmd_gather, mock_jenkins, _mock_is_enabled):
        """
        Test that okd-scan passes --arches with OKD_ARCHES to doozer.
        This ensures arch-change detection uses OKD target arches, not OCP group arches.
        """
        from pyartcd.pipelines.okd import OKD_ARCHES

        self.runtime.dry_run = False

        scan_output = yaml.dump({'images': []})
        mock_cmd_gather.return_value = (0, scan_output, '')

        pipeline = OkdScanPipeline(
            runtime=self.runtime,
            version='4.21',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        await pipeline.run()

        cmd_calls = mock_cmd_gather.call_args_list
        self.assertEqual(len(cmd_calls), 1)
        cmd = cmd_calls[0][0][0]
        expected_arches_arg = f'--arches={",".join(OKD_ARCHES)}'
        self.assertIn(expected_arches_arg, cmd)

    def test_okd_scan_uses_same_arches_as_okd_build(self):
        """
        Verify OKD_ARCHES is the single source of truth for both okd and okd-scan.
        """
        from pyartcd.pipelines.okd import OKD_ARCHES

        pipeline = OkdScanPipeline(
            runtime=self.runtime,
            version='4.21',
            data_path='https://github.com/openshift-eng/ocp-build-data',
            assembly='stream',
            data_gitref='',
            image_list='',
        )

        arches_in_cmd = [arg for arg in pipeline.doozer_base_command if arg.startswith('--arches=')]
        self.assertEqual(len(arches_in_cmd), 1)
        self.assertEqual(arches_in_cmd[0], f'--arches={",".join(OKD_ARCHES)}')

    @patch('pyartcd.pipelines.okd_scan.exectools.cmd_gather_async', new_callable=AsyncMock)
    async def test_okd_scan_does_not_pass_ci_kubeconfig_to_doozer(self, gather):
        gather.return_value = (0, 'images: []', '')
        pipeline = OkdScanPipeline(
            self.runtime,
            '4.21',
            'https://github.com/openshift-eng/ocp-build-data',
            'stream',
            '',
            '',
        )

        await pipeline._scan_sources()

        self.assertFalse(any(arg.startswith('--ci-kubeconfig=') for arg in gather.call_args.args[0]))

    @patch('pyartcd.pipelines.okd_scan.tekton.annotate_current_pipelinerun')
    @patch('pyartcd.pipelines.okd_scan.util.update_run_description', return_value='Changed 1 OKD images')
    @patch('pyartcd.pipelines.okd_scan.util.update_run_title')
    @patch('pyartcd.pipelines.okd_scan.jenkins.start_okd')
    @patch('pyartcd.pipelines.okd_scan.tekton.is_tekton_context', return_value=True)
    @patch('pyartcd.pipelines.okd_scan.tekton.start_pipeline_run')
    def test_tekton_reports_changes_and_starts_child_build(
        self,
        start_pipeline,
        _is_tekton,
        start_okd,
        update_title,
        _update_description,
        annotate,
    ):
        self.runtime.dry_run = False
        pipeline = OkdScanPipeline(
            self.runtime,
            '4.21',
            'https://github.com/openshift-eng/ocp-build-data',
            'stream',
            '',
            '',
        )
        pipeline.report = {'images': [{'name': 'changed-image', 'changed': True}]}

        pipeline._handle_source_changes()

        update_title.assert_called_once_with(' [OKD SOURCE CHANGES]', annotation_key='art.openshift.io/scan-status')
        _update_description.assert_called_once_with('Changed 1 OKD images<br/>')
        annotate.assert_called_once_with({'art.openshift.io/scan-summary': 'Changed 1 OKD images'})
        start_okd.assert_not_called()
        start_pipeline.assert_called_once_with(
            'okd',
            params={
                'version': '4.21',
                'assembly': 'stream',
                'data-path': 'https://github.com/openshift-eng/ocp-build-data',
                'data-gitref': '',
                'image-build-strategy': 'only',
                'image-list': 'changed-image',
            },
            pipeline_timeout='24h0m0s',
        )

    async def test_tekton_custom_build_data_and_assembly_reach_child_build(self):
        self.runtime.dry_run = False
        data_path = 'https://github.com/locriandev/ocp-build-data'
        data_gitref = '5.2-test-okd-ironic'
        for assembly in ('stream', 'test'):
            with (
                self.subTest(assembly=assembly),
                patch('pyartcd.pipelines.okd_scan.tekton.is_tekton_context', return_value=True),
                patch(
                    'pyartcd.pipelines.okd_scan.util.is_okd_version_enabled', new_callable=AsyncMock, return_value=True
                ),
                patch(
                    'pyartcd.pipelines.okd_scan.exectools.cmd_gather_async',
                    new_callable=AsyncMock,
                    return_value=(
                        0,
                        yaml.safe_dump(
                            {
                                'images': [
                                    {'name': 'ironic', 'changed': True},
                                    {'name': 'cli', 'changed': False},
                                ]
                            }
                        ),
                        '',
                    ),
                ) as gather,
                patch('pyartcd.pipelines.okd_scan.tekton.start_pipeline_run') as start,
                patch('pyartcd.pipelines.okd_scan.jenkins.start_okd') as start_jenkins,
            ):
                pipeline = OkdScanPipeline(self.runtime, '5.2', data_path, assembly, data_gitref, 'ironic')
                await pipeline.run()
                command = gather.call_args.args[0]
                self.assertIn(f'--data-path={data_path}', command)
                self.assertIn(f'--group=openshift-5.2@{data_gitref}', command)
                self.assertIn(f'--assembly={assembly}', command)
                self.assertNotIn('--dry-run', command)
                start.assert_called_once_with(
                    'okd',
                    params={
                        'version': '5.2',
                        'assembly': assembly,
                        'data-path': data_path,
                        'data-gitref': data_gitref,
                        'image-build-strategy': 'only',
                        'image-list': 'ironic',
                    },
                    pipeline_timeout='24h0m0s',
                )
                start_jenkins.assert_not_called()

    async def test_jenkins_rejects_configuration_it_cannot_forward(self):
        self.runtime.dry_run = False
        default_path = 'https://github.com/openshift-eng/ocp-build-data'
        cases = (
            ('https://github.com/locriandev/ocp-build-data', 'stream', '', 'Custom data paths'),
            (default_path, 'stream', '5.2-test-okd-ironic', 'Custom data paths'),
            (default_path, 'test', '', 'non-stream assemblies'),
        )
        for data_path, assembly, data_gitref, error in cases:
            with (
                self.subTest(data_path=data_path, assembly=assembly, data_gitref=data_gitref),
                patch('pyartcd.pipelines.okd_scan.tekton.is_tekton_context', return_value=False),
                patch('pyartcd.pipelines.okd_scan.exectools.cmd_gather_async') as gather,
                patch('pyartcd.pipelines.okd_scan.jenkins.start_okd') as start,
            ):
                pipeline = OkdScanPipeline(self.runtime, '5.2', data_path, assembly, data_gitref, 'ironic')
                with self.assertRaisesRegex(ValueError, error):
                    await pipeline.run()
                gather.assert_not_called()
                start.assert_not_called()

    async def test_custom_data_dry_run_scans_without_starting_builds(self):
        self.runtime.dry_run = True
        for is_tekton in (False, True):
            with (
                self.subTest(is_tekton=is_tekton),
                patch('pyartcd.pipelines.okd_scan.tekton.is_tekton_context', return_value=is_tekton),
                patch(
                    'pyartcd.pipelines.okd_scan.util.is_okd_version_enabled', new_callable=AsyncMock, return_value=True
                ),
                patch(
                    'pyartcd.pipelines.okd_scan.exectools.cmd_gather_async',
                    new_callable=AsyncMock,
                    return_value=(0, 'images: [{name: ironic, changed: true}]', ''),
                ) as gather,
                patch('pyartcd.pipelines.okd_scan.tekton.start_pipeline_run') as start,
                patch('pyartcd.pipelines.okd_scan.jenkins.start_okd') as start_jenkins,
            ):
                pipeline = OkdScanPipeline(
                    self.runtime,
                    '5.2',
                    'https://github.com/locriandev/ocp-build-data',
                    'test',
                    '5.2-test-okd-ironic',
                    'ironic',
                )
                await pipeline.run()
                self.assertIn('--dry-run', gather.call_args.args[0])
                start.assert_not_called()
                start_jenkins.assert_not_called()


class TestTektonScanDryRun(unittest.TestCase):
    def test_dry_run_does_not_create_child_build(self):
        runtime = MagicMock(spec=Runtime)
        runtime.dry_run = True
        runtime.working_dir = MagicMock()
        pipeline = OkdScanPipeline(runtime, '5.2', 'data', 'stream', '', '')
        pipeline.report = {'images': [{'name': 'cli', 'changed': True}]}
        with (
            patch('pyartcd.pipelines.okd_scan.tekton.is_tekton_context', return_value=True),
            patch('pyartcd.pipelines.okd_scan.tekton.start_pipeline_run') as start,
            patch('pyartcd.pipelines.okd_scan.tekton.annotate_current_pipelinerun'),
            patch('pyartcd.pipelines.okd_scan.util.update_run_title'),
            patch('pyartcd.pipelines.okd_scan.util.update_run_description', return_value=None),
            patch('pyartcd.pipelines.okd_scan.jenkins') as jenkins,
        ):
            pipeline._handle_source_changes()
        start.assert_not_called()
        jenkins.start_okd.assert_not_called()


class TestTektonScanEntryPoint(unittest.IsolatedAsyncioTestCase):
    async def test_tekton_scan_runs_without_jenkins_credentials(self):
        import inspect

        from pyartcd.pipelines.okd_scan import okd_scan

        runtime = MagicMock(spec=Runtime)
        runtime.dry_run = False

        async def run_locked(**kwargs):
            await kwargs['coro']

        with (
            patch.dict(
                'os.environ',
                {
                    'TASKRUN_NAME': 'task',
                    'TEKTON_PIPELINERUN_NAME': 'scan-123',
                    'TASKRUN_NAMESPACE': 'art-openshift-tenant',
                },
                clear=True,
            ),
            patch('pyartcd.pipelines.okd_scan.OkdScanPipeline') as pipeline,
            patch('pyartcd.pipelines.okd_scan.jenkins') as jenkins,
            patch('pyartcd.pipelines.okd_scan.locks.run_with_lock', side_effect=run_locked),
        ):
            pipeline.return_value.run = AsyncMock()
            pipeline.return_value.skipped = False
            await inspect.unwrap(okd_scan.callback)(runtime, '5.2', 'stream', 'data', '', '')
        pipeline.return_value.run.assert_awaited_once()
        jenkins.init_jenkins.assert_not_called()

    async def test_scan_exception_becomes_reported_warning(self):
        import inspect

        from pyartcd.pipelines.okd_scan import okd_scan

        runtime = MagicMock(spec=Runtime)
        runtime.dry_run = True
        with (
            patch.dict('os.environ', {'TASKRUN_NAME': 'task', 'TEKTON_PIPELINERUN_NAME': 'scan-123'}),
            patch('pyartcd.pipelines.okd_scan.OkdScanPipeline') as pipeline,
            patch('pyartcd.tekton.annotate_current_pipelinerun') as annotate,
        ):
            pipeline.return_value.run = AsyncMock(side_effect=ConnectionError('source lookup unavailable'))
            callback = inspect.unwrap(okd_scan.callback, stop=inspect.iscoroutinefunction)
            await callback(runtime, '5.2', 'stream', 'data', '', 'ironic')
        self.assertEqual(
            annotate.call_args.args[0],
            {
                'art.openshift.io/okd-warning': 'ConnectionError: source lookup unavailable',
            },
        )


if __name__ == '__main__':
    unittest.main()
