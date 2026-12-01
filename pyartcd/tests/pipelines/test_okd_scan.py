#!/usr/bin/env python3

"""
Unit tests for okd_scan pipeline.
"""

import os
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

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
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

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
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

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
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

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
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

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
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

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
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

    @patch.dict(os.environ, {'KUBECONFIG': '/path/to/kubeconfig'})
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
    async def test_explicit_ci_kubeconfig_is_passed_to_doozer(self, gather):
        gather.return_value = (0, 'images: []', '')
        pipeline = OkdScanPipeline(
            self.runtime,
            '4.21',
            'https://github.com/openshift-eng/ocp-build-data',
            'stream',
            '',
            '',
            ci_kubeconfig='/tmp/ci-kubeconfig',
        )

        await pipeline._scan_sources()

        self.assertIn('--ci-kubeconfig=/tmp/ci-kubeconfig', gather.call_args.args[0])

    @patch('pyartcd.pipelines.okd_scan.tekton.is_tekton_context', return_value=True)
    @patch('pyartcd.pipelines.okd_scan.tekton.annotate_current_pipelinerun')
    @patch('pyartcd.pipelines.okd_scan.util.update_run_description', return_value='Changed 1 OKD images')
    @patch('pyartcd.pipelines.okd_scan.util.update_run_title')
    @patch('pyartcd.pipelines.okd_scan.jenkins.start_okd')
    def test_tekton_reports_changes_and_keeps_downstream_jenkins_build(
        self,
        start_okd,
        update_title,
        _update_description,
        annotate,
        _is_tekton,
    ):
        self.runtime.dry_run = False
        pipeline = OkdScanPipeline(
            self.runtime,
            '4.21',
            'https://github.com/openshift-eng/ocp-build-data',
            'stream',
            '',
            '',
            ci_kubeconfig='/tmp/ci-kubeconfig',
        )
        pipeline.report = {'images': [{'name': 'changed-image', 'changed': True}]}

        pipeline._handle_source_changes()

        update_title.assert_called_once_with('[OKD SOURCE CHANGES]', annotation_key='art.openshift.io/scan-status')
        annotate.assert_called_once_with({'art.openshift.io/scan-summary': 'Changed 1 OKD images'})
        start_okd.assert_called_once_with(
            build_version='4.21',
            assembly='stream',
            image_list=['changed-image'],
        )


if __name__ == '__main__':
    unittest.main()
