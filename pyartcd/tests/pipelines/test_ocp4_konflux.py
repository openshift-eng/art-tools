#!/usr/bin/env python3

import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import ANY, AsyncMock, MagicMock, patch

from artcommonlib.constants import KONFLUX_IMAGE_TEST_REPO
from artcommonlib.variants import BuildVariant
from click.testing import CliRunner
from pyartcd.counter_models import BuildFailCounterContext
from pyartcd.pipelines.ocp4_konflux import KonfluxOcpPipeline, ocp4
from pyartcd.runtime import Runtime
from pyartcd.util import update_build_fail_counters


class TestPayloadSyncRouting(unittest.IsolatedAsyncioTestCase):
    async def test_completed_overlay_build_routes_to_multi_and_preserves_private_data(self):
        for assembly, kind, arches in [
            ('stream', 'stream', []),
            ('art27476', 'overlay', []),
            ('art27476', 'overlay', ['x86_64']),
            ('art123', 'custom', []),
        ]:
            with self.subTest(assembly=assembly, arches=arches):
                private = 'https://github.com/openshift-priv/ocp-build-data'
                pipeline = KonfluxOcpPipeline(
                    runtime=MagicMock(dry_run=False),
                    version='4.14',
                    assembly=assembly,
                    data_path=private,
                    data_gitref='a' * 40,
                    image_build_strategy='all',
                    rpm_build_strategy='none',
                    build_priority='auto',
                )
                pipeline.parse_record_log = MagicMock(
                    return_value={'image_build_konflux': [{'name': 'configmap-reload', 'status': '0'}]}
                )
                pipeline.arches = arches
                with (
                    patch(
                        'pyartcd.pipelines.ocp4_konflux.exectools.cmd_gather_async',
                        return_value=(0, '[x86_64, aarch64]', ''),
                    ),
                    patch('pyartcd.pipelines.ocp4_konflux.update_build_fail_counters', new_callable=AsyncMock),
                    patch('pyartcd.pipelines.ocp4_konflux.jenkins') as jenkins,
                    patch(
                        'pyartcd.pipelines.ocp4_konflux.util.load_releases_config',
                        return_value={'releases': {assembly: {'assembly': {'type': kind}}}},
                    ) as releases,
                ):
                    await pipeline.sync_images()
                if kind == 'overlay':
                    jenkins.start_build_sync.assert_not_called()
                    jenkins.start_build_sync_multi.assert_called_once_with(
                        version='4.14',
                        assembly=assembly,
                        multi_model='',
                        doozer_data_path=private,
                        doozer_data_gitref='a' * 40,
                    )
                else:
                    jenkins.start_build_sync_multi.assert_not_called()
                    self.assertEqual(jenkins.start_build_sync.call_args.kwargs['assembly'], assembly)
                    self.assertEqual(jenkins.start_build_sync.call_args.kwargs['SKIP_MULTI_ARCH_PAYLOAD'], 'auto')
                if assembly == 'stream':
                    releases.assert_not_awaited()
                else:
                    releases.assert_awaited_once_with('openshift-4.14@' + 'a' * 40, private)


class TestGlobalAutomationFreeze(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def make_pipeline(assembly='test', **kwargs):
        return KonfluxOcpPipeline(
            runtime=MagicMock(),
            version='4.22',
            assembly=assembly,
            image_build_strategy='only',
            rpm_build_strategy='none',
            build_priority='auto',
            **kwargs,
        )

    @patch('pyartcd.pipelines.ocp4_konflux.util.is_build_permitted', new_callable=AsyncMock, return_value=False)
    @patch('pyartcd.pipelines.ocp4_konflux.RegistryConfig')
    @patch.dict(os.environ, {'XDG_RUNTIME_DIR': '/tmp/keep-runtime-dir'}, clear=True)
    async def test_direct_run_skips_before_credentials_and_builds(self, registry_config, build_permitted):
        # freeze_automation forbids the run (e.g. a global 'yes' hard stop, or 'scheduled' on a
        # non-manual run): the build is skipped before any credentials or builds are touched.
        for assembly in ('stream', 'test', '4.22.1'):
            with self.subTest(assembly=assembly):
                pipeline = self.make_pipeline(assembly)
                pipeline._run_pipeline = AsyncMock()

                await pipeline.run()

                pipeline._run_pipeline.assert_not_awaited()
                registry_config.assert_not_called()
                self.assertEqual(os.environ['XDG_RUNTIME_DIR'], '/tmp/keep-runtime-dir')

    @patch('pyartcd.pipelines.ocp4_konflux.util.is_build_permitted', new_callable=AsyncMock, return_value=True)
    @patch.dict(os.environ, {}, clear=True)
    async def test_permitted_run_reaches_existing_credential_validation(self, build_permitted):
        pipeline = self.make_pipeline()
        with self.assertRaisesRegex(ValueError, 'QUAY_AUTH_FILE'):
            await pipeline.run()

    @patch('pyartcd.pipelines.ocp4_konflux.util.is_build_permitted', side_effect=TimeoutError)
    @patch('pyartcd.pipelines.ocp4_konflux.RegistryConfig')
    async def test_global_freeze_read_failure_stops_build(self, registry_config, build_permitted):
        # Fail closed: an error evaluating freeze_automation must stop the build, not permit it.
        pipeline = self.make_pipeline()
        pipeline._run_pipeline = AsyncMock()
        with self.assertRaises(TimeoutError):
            await pipeline.run()
        pipeline._run_pipeline.assert_not_awaited()
        registry_config.assert_not_called()

    @patch('pyartcd.pipelines.ocp4_konflux.util.is_build_permitted', side_effect=TimeoutError)
    @patch('pyartcd.pipelines.ocp4_konflux.RegistryConfig')
    @patch.dict(os.environ, {'QCI_USER': 'test-user', 'QCI_PASSWORD': 'test-password'}, clear=True)
    async def test_explicit_override_runs_pipeline_without_evaluating_freeze(self, registry_config, build_permitted):
        with tempfile.TemporaryDirectory() as directory:
            auth_file = Path(directory) / 'auth.json'
            auth_file.write_text('{}')
            registry_config.return_value.__enter__.return_value = str(auth_file)
            pipeline = self.make_pipeline('stream', ignore_automation_freeze=True)
            pipeline._run_pipeline = AsyncMock()

            with (
                patch.dict(os.environ, {'QUAY_AUTH_FILE': str(auth_file), 'RHCOS_QUAY_AUTH_FILE': str(auth_file)}),
                self.assertLogs('pyartcd.pipelines.ocp4_konflux', level='WARNING') as logs,
            ):
                await pipeline.run()

        build_permitted.assert_not_awaited()
        pipeline._run_pipeline.assert_awaited_once()
        self.assertIn('--ignore-automation-freeze was explicitly set', '\n'.join(logs.output))

    @patch('pyartcd.pipelines.ocp4_konflux.uses_konflux_imagestream_override', return_value=True)
    @patch('pyartcd.pipelines.ocp4_konflux.jenkins.update_description')
    @patch('pyartcd.pipelines.ocp4_konflux.jenkins.start_build_plashets')
    async def test_freeze_override_is_forwarded_to_plashet_job(self, start_plashets, _description, _override):
        for override in (False, True):
            with self.subTest(override=override):
                start_plashets.reset_mock()
                pipeline = self.make_pipeline('stream', ignore_automation_freeze=override)
                pipeline.runtime.dry_run = True
                for method in (
                    'initialize',
                    'rebase_and_build_rpms',
                    'rebase_and_build_images',
                    'sync_images',
                    'sweep_bugs',
                    'sweep_golang_bugs',
                    'mirror_streams_to_ci',
                    'mirror_test_builds_to_quay',
                    'clean_up',
                ):
                    setattr(pipeline, method, AsyncMock())
                pipeline.trigger_bundle_build = MagicMock()

                await pipeline._run_pipeline()

                start_plashets.assert_called_once()
                self.assertIs(start_plashets.call_args.kwargs['ignore_automation_freeze'], override)
                self.assertTrue(start_plashets.call_args.kwargs['block_until_complete'])
                pipeline.rebase_and_build_rpms.assert_awaited_once()
                pipeline.rebase_and_build_images.assert_awaited_once()

    @patch('pyartcd.pipelines.ocp4_konflux.uses_konflux_imagestream_override', return_value=True)
    @patch('pyartcd.pipelines.ocp4_konflux.jenkins.update_description')
    @patch('pyartcd.pipelines.ocp4_konflux.jenkins.start_build_plashets')
    async def test_overlay_reuses_stream_only_after_rpm_builds(self, start_plashets, _description, _override):
        for reuse, result in [
            (True, None),
            (False, 'SUCCESS'),
            *[(False, status) for status in ('FAILURE', 'ABORTED', 'UNSTABLE', None)],
        ]:
            with self.subTest(reuse=reuse, result=result):
                start_plashets.reset_mock()
                start_plashets.return_value = result
                pipeline = self.make_pipeline(
                    'art27475', data_path='https://github.com/openshift-priv/ocp-build-data', data_gitref='a' * 40
                )
                pipeline.runtime.dry_run = False
                for method in (
                    'initialize',
                    'rebase_and_build_rpms',
                    'rebase_and_build_images',
                    'sync_images',
                    'sweep_bugs',
                    'sweep_golang_bugs',
                    'sweep_second_fix_bugs',
                    'mirror_streams_to_ci',
                    'mirror_test_builds_to_quay',
                    'clean_up',
                ):
                    setattr(pipeline, method, AsyncMock())
                pipeline.trigger_bundle_build = MagicMock()

                async def plan(**kwargs):
                    pipeline.rebase_and_build_rpms.assert_awaited_once()
                    pipeline.rebase_and_build_images.assert_not_awaited()
                    self.assertEqual(kwargs['assembly'], 'art27475')
                    self.assertEqual(kwargs['data_path'], pipeline.data_path)
                    self.assertEqual(kwargs['data_gitref'], pipeline.data_gitref)
                    return reuse

                with (
                    patch('pyartcd.pipelines.ocp4_konflux.util.can_reuse_stream_plashets', side_effect=plan) as query,
                    patch(
                        'pyartcd.pipelines.ocp4_konflux.util.load_releases_config',
                        return_value={'releases': {'art27475': {'assembly': {'type': 'overlay'}}}},
                    ),
                ):
                    if reuse or result == 'SUCCESS':
                        await pipeline._run_pipeline()
                        pipeline.rebase_and_build_images.assert_awaited_once()
                        pipeline.sync_images.assert_awaited_once()
                    else:
                        with self.assertRaisesRegex(RuntimeError, 'Required overlay plashet build did not succeed'):
                            await pipeline._run_pipeline()
                        pipeline.rebase_and_build_images.assert_not_awaited()
                        pipeline.sync_images.assert_not_awaited()
                        pipeline.trigger_bundle_build.assert_not_called()
                query.assert_awaited_once()
                self.assertEqual(start_plashets.call_count, 0 if reuse else 1)
                if not reuse:
                    self.assertEqual(start_plashets.call_args.kwargs['data_path'], pipeline.data_path)
                    self.assertEqual(start_plashets.call_args.kwargs['data_gitref'], 'a' * 40)

    @patch('pyartcd.pipelines.ocp4_konflux.exectools.cmd_assert_async', side_effect=ChildProcessError)
    async def test_rpm_build_failure_propagates_for_overlays(self, build):
        pipeline = self.make_pipeline('art27475')
        pipeline.build_plan.rpm_build_strategy = pipeline.build_plan.rpm_build_strategy.ALL
        pipeline.handle_rpm_build_failure = MagicMock()
        pipeline.is_overlay = True
        with self.assertRaises(ChildProcessError):
            await pipeline.rebase_and_build_rpms('test')
        pipeline.handle_rpm_build_failure.assert_called_once()
        build.assert_awaited_once()

        pipeline.is_overlay = False
        await pipeline.rebase_and_build_rpms('test')

    async def test_overlay_does_not_run_stream_bug_cleanup(self):
        for assembly in ('stream', '4.14.1', 'art27475'):
            with self.subTest(assembly=assembly):
                pipeline = self.make_pipeline(assembly)
                with patch(
                    'pyartcd.pipelines.ocp4_konflux.exectools.cmd_assert_async', new_callable=AsyncMock
                ) as command:
                    await pipeline.sweep_second_fix_bugs()
                self.assertEqual(command.await_count, int(assembly != 'art27475'))

    @patch('pyartcd.util.is_manual_build')
    @patch('pyartcd.util.get_global_freeze_automation', new_callable=AsyncMock, return_value='scheduled')
    @patch.dict(os.environ, {}, clear=True)
    async def test_global_scheduled_is_manual_aware(self, global_freeze, manual_build):
        # A global 'scheduled' blocks a non-manual run entirely (skips before credential checks)...
        manual_build.return_value = False
        pipeline = self.make_pipeline('stream')
        pipeline._run_pipeline = AsyncMock()
        await pipeline.run()
        pipeline._run_pipeline.assert_not_awaited()

        # ...but permits a manual run, which then proceeds to the existing credential validation.
        manual_build.return_value = True
        pipeline = self.make_pipeline('stream')
        with self.assertRaisesRegex(ValueError, 'QUAY_AUTH_FILE'):
            await pipeline.run()


class TestBuildPlanRpmDiscovery(unittest.IsolatedAsyncioTestCase):
    async def test_disabled_rpm_builds_skip_discovery_for_stream_and_overlay(self):
        for assembly in ('stream', 'art27475'):
            with self.subTest(assembly=assembly), tempfile.TemporaryDirectory() as directory:
                pipeline = KonfluxOcpPipeline(
                    runtime=MagicMock(doozer_working=directory),
                    version='4.14',
                    assembly=assembly,
                    image_build_strategy='only',
                    image_list='openshift-enterprise-cli',
                    rpm_build_strategy='none',
                    build_priority='auto',
                )
                with (
                    patch(
                        'pyartcd.pipelines.ocp4_konflux.get_group_images',
                        AsyncMock(return_value=['openshift-enterprise-cli']),
                    ),
                    patch('pyartcd.pipelines.ocp4_konflux.get_group_rpms', new_callable=AsyncMock) as rpms,
                    patch('pyartcd.pipelines.ocp4_konflux.jenkins.update_title'),
                    patch('pyartcd.pipelines.ocp4_konflux.jenkins.update_description'),
                ):
                    rpms.side_effect = AssertionError('Disabled RPM builds must not enumerate RPMs')
                    await pipeline.init_build_plan()
                rpms.assert_not_awaited()
                self.assertEqual(pipeline.build_plan.active_rpm_count, 0)
                self.assertEqual(pipeline.build_plan.images_included, ['openshift-enterprise-cli'])
                self.assertEqual(pipeline.build_plan.rpms_included, [])

    async def test_requested_rpm_builds_enumerate_with_konflux_context(self):
        for strategy in ('only', 'all', 'except'):
            with self.subTest(strategy=strategy), tempfile.TemporaryDirectory() as directory:
                pipeline = KonfluxOcpPipeline(
                    runtime=MagicMock(doozer_working=directory),
                    version='4.14',
                    assembly='art27475',
                    data_path='https://github.com/ashwindasr/ocp-build-data',
                    data_gitref='a' * 40,
                    image_build_strategy='none',
                    rpm_build_strategy=strategy,
                    rpm_list='rpm-a',
                    build_priority='auto',
                )
                with (
                    patch('pyartcd.pipelines.ocp4_konflux.get_group_images', AsyncMock(return_value=[])),
                    patch(
                        'pyartcd.pipelines.ocp4_konflux.get_group_rpms', AsyncMock(return_value=['rpm-a', 'rpm-b'])
                    ) as rpms,
                    patch('pyartcd.pipelines.ocp4_konflux.jenkins.update_title'),
                    patch('pyartcd.pipelines.ocp4_konflux.jenkins.update_description'),
                    patch('pyartcd.pipelines.ocp4_konflux.uses_konflux_imagestream_override', return_value=True),
                ):
                    await pipeline.init_build_plan()
                rpms.assert_awaited_once_with(
                    group='openshift-4.14',
                    assembly='art27475',
                    working_dir=Path(directory),
                    doozer_data_path='https://github.com/ashwindasr/ocp-build-data',
                    doozer_data_gitref='a' * 40,
                    build_system='konflux',
                )
                self.assertEqual(pipeline.build_plan.active_rpm_count, 2)
                if strategy == 'only':
                    self.assertEqual(pipeline.build_plan.rpms_included, ['rpm-a'])
                elif strategy == 'except':
                    self.assertEqual(pipeline.build_plan.rpms_excluded, ['rpm-a'])


class TestAutomationFreezeOption(unittest.TestCase):
    def test_cli_override_preserves_build_lock(self):
        async def run_locked(coro, **kwargs):
            await coro

        args = [
            '--version',
            '4.21',
            '--assembly',
            'stream',
            '--image-build-strategy',
            'none',
            '--image-list',
            '',
            '--rpm-build-strategy',
            'only',
            '--rpm-list',
            'openshift',
            '--build-priority',
            'auto',
        ]
        for override in (False, True):
            with self.subTest(override=override):
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                try:
                    with (
                        patch('pyartcd.pipelines.ocp4_konflux.KonfluxOcpPipeline') as pipeline_class,
                        patch(
                            'pyartcd.pipelines.ocp4_konflux.jenkins.get_build_path_or_random', return_value='test-run'
                        ),
                        patch(
                            'pyartcd.pipelines.ocp4_konflux.locks.run_with_lock',
                            new_callable=AsyncMock,
                            side_effect=run_locked,
                        ) as run_with_lock,
                    ):
                        pipeline_class.return_value.run = AsyncMock()
                        result = CliRunner().invoke(
                            ocp4,
                            args + (['--ignore-automation-freeze'] if override else []),
                            obj=MagicMock(spec=Runtime),
                        )
                        self.assertEqual(result.exit_code, 0, result.output or str(result.exception))
                        self.assertIs(pipeline_class.call_args.kwargs['ignore_automation_freeze'], override)
                        run_with_lock.assert_awaited_once()
                        self.assertEqual(run_with_lock.call_args.kwargs['lock_name'], 'lock:build-konflux:4.21:stream')
                        pipeline_class.return_value.run.assert_awaited_once()
                finally:
                    loop.close()
                    asyncio.set_event_loop(None)


class TestUpdateBuildFailCounters(unittest.IsolatedAsyncioTestCase):
    """Tests for the shared Konflux build counter utility used by OCP."""

    async def _update_build_fail_counters(
        self,
        assembly,
        group,
        built_images,
        failed_images,
        record_log,
        reset_counter,
        increment_counter,
    ):
        failed_entries = {
            entry["name"]: entry for entry in record_log.get("image_build_konflux", []) if int(entry["status"])
        }
        await update_build_fail_counters(
            context=BuildFailCounterContext(
                group=group,
                assembly=assembly,
                build_variant=BuildVariant.OCP,
                jenkins_url=os.getenv("BUILD_URL"),
                built_images=built_images,
                failed_images=failed_images,
                failed_entries=failed_entries,
                reset_counter=reset_counter,
                increment_counter=increment_counter,
            )
        )

    @patch.dict(os.environ, {"BUILD_URL": "https://jenkins.example.com/job/1"})
    async def test_infra_failure_still_resets_built_image_counters(self):
        """Infra failures do not prevent successful images from being reset."""
        mock_increment = AsyncMock()
        mock_reset = AsyncMock()
        built_images = ["driver-toolkit", "base-images"]
        failed_images = ["enterprise-cluster-capacity"]
        record_log = {
            "image_build_konflux": [
                {
                    "name": "enterprise-cluster-capacity",
                    "status": "1",
                    "task_id": "n/a",
                    "task_url": "n/a",
                    "message": "infrastructure failure",
                    "outcome": "",
                    "nvrs": "",
                    "build_pipeline_url": "",
                }
            ]
        }

        await self._update_build_fail_counters(
            "stream",
            "openshift-4.21",
            built_images,
            failed_images,
            record_log,
            mock_reset,
            mock_increment,
        )

        self.assertEqual(mock_reset.call_count, len(built_images) * 5)
        reset_keys = {call.args[0] for call in mock_reset.call_args_list}
        expected_keys = {
            f"count:{counter_type}:konflux:openshift-4.21:{image}"
            for image in built_images
            for counter_type in (
                "build-failure",
                "ec-failure",
                "release-failure",
                "post-build-failure",
                "plr-cancellation",
            )
        }
        self.assertEqual(reset_keys, expected_keys)
        mock_increment.assert_not_called()

    async def test_non_stream_assembly_skips_all_counters(self):
        """Non-stream assemblies do not update counters."""
        mock_increment = AsyncMock()
        mock_reset = AsyncMock()

        await self._update_build_fail_counters(
            "4.21.3",
            "openshift-4.21",
            ["some-image"],
            [],
            {},
            mock_reset,
            mock_increment,
        )

        mock_reset.assert_not_called()
        mock_increment.assert_not_called()

    async def test_no_built_no_failed_images_noop(self):
        """Empty built and failed lists produce no counter operations."""
        mock_increment = AsyncMock()
        mock_reset = AsyncMock()

        await self._update_build_fail_counters(
            "stream",
            "openshift-4.21",
            [],
            [],
            {},
            mock_reset,
            mock_increment,
        )

        mock_reset.assert_not_called()
        mock_increment.assert_not_called()

    @patch.dict(os.environ, {"BUILD_URL": "https://jenkins.example.com/job/1"})
    async def test_build_failure_counter_stores_ocp_variant(self):
        """OCP build failures include the OCP build variant metadata."""
        mock_increment = AsyncMock()
        mock_reset = AsyncMock()
        record_log = {
            "image_build_konflux": [
                {
                    "name": "ironic",
                    "status": "1",
                    "task_id": "plr-1",
                    "task_url": "https://konflux.example.com/plr-1",
                    "outcome": "build_error",
                    "nvrs": "ironic-1.0-1",
                    "build_pipeline_url": "https://konflux.example.com/plr-1",
                }
            ]
        }

        await self._update_build_fail_counters(
            "stream",
            "openshift-4.21",
            [],
            ["ironic"],
            record_log,
            mock_reset,
            mock_increment,
        )

        self.assertEqual(mock_increment.call_args.kwargs["build_variant"], "ocp")


class TestDryRunSideEffects(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

    def make_pipeline(self, dry_run, assembly='stream'):
        runtime = MagicMock(dry_run=dry_run, doozer_working=self.temp_dir.name)
        pipeline = KonfluxOcpPipeline(
            runtime=runtime,
            assembly=assembly,
            version='5.1',
            data_path='https://github.com/example/ocp-build-data',
            image_build_strategy='only',
            image_list='example',
            rpm_build_strategy='none',
            build_priority='auto',
        )
        pipeline.group_images = ['example']
        pipeline.build_plan.images_included = ['example']
        pipeline._registry_auth_file = '/tmp/registry-auth.json'
        return pipeline

    async def test_rebase_dry_run_does_not_reset_or_increment_failure_counters(self):
        for dry_run in (True, False):
            for failed in (False, True):
                with self.subTest(dry_run=dry_run, failed=failed):
                    pipeline = self.make_pipeline(dry_run)
                    Path(self.temp_dir.name, 'state.yaml').write_text(
                        'images:konflux:rebase:\n'
                        f'  failed-images: {"[example]" if failed else "[]"}\n'
                        '  images:\n'
                        f'    example:\n      status: {"failed" if failed else "success"}\n'
                    )
                    with (
                        patch(
                            'pyartcd.pipelines.ocp4_konflux.exectools.cmd_assert_async',
                            new_callable=AsyncMock,
                            side_effect=ChildProcessError('rebase failed') if failed else None,
                        ) as command,
                        patch('pyartcd.pipelines.ocp4_konflux.reset_fail_counter', new_callable=AsyncMock) as reset,
                        patch(
                            'pyartcd.pipelines.ocp4_konflux.increment_fail_counter', new_callable=AsyncMock
                        ) as increment,
                    ):
                        await pipeline.rebase_images('v5.1.0', 'test')

                    self.assertEqual('--push' in command.await_args.args[0], not dry_run)
                    self.assertEqual(reset.await_count, int(not dry_run and not failed))
                    self.assertEqual(increment.await_count, int(not dry_run and failed))
                    if failed:
                        self.assertEqual(pipeline.rebase_failures, ['example'])

    async def test_ci_mirroring_requires_live_stream_build(self):
        for dry_run in (True, False):
            for assembly in ('stream', 'test', 'ec.1'):
                with self.subTest(dry_run=dry_run, assembly=assembly):
                    pipeline = self.make_pipeline(dry_run, assembly)
                    pipeline.parse_record_log = MagicMock(
                        return_value={'image_build_konflux': [{'name': 'ose-openshift-apiserver', 'status': '0'}]}
                    )
                    with patch(
                        'pyartcd.pipelines.ocp4_konflux.exectools.cmd_assert_async', new_callable=AsyncMock
                    ) as cmd:
                        await pipeline.mirror_streams_to_ci()

                    should_mirror = not dry_run and assembly == 'stream'
                    self.assertEqual(cmd.await_count, int(should_mirror))
                    if should_mirror:
                        self.assertEqual(
                            cmd.await_args.args[0][-4:],
                            ['images:streams', 'mirror', '--registry-auth', '/tmp/registry-auth.json'],
                        )
                    else:
                        pipeline.parse_record_log.assert_not_called()

    async def test_simulated_operator_success_does_not_launch_bundle_job(self):
        for dry_run in (True, False):
            with self.subTest(dry_run=dry_run):
                pipeline = self.make_pipeline(dry_run, assembly='test')
                pipeline.parse_record_log = MagicMock(
                    return_value={
                        'image_build_konflux': [
                            {'has_olm_bundle': '1', 'status': '0', 'nvrs': 'example-operator-v5.1.0-test'}
                        ]
                    }
                )
                with patch('pyartcd.jenkins.start_build') as submit:
                    pipeline.trigger_bundle_build()

                self.assertEqual(submit.call_count, int(not dry_run))
                if not dry_run:
                    self.assertEqual(submit.call_args.kwargs['params']['OPERATOR_NVRS'], 'example-operator-v5.1.0-test')

    async def test_successful_operand_build_reconciles_bundles_with_unchanged_operators(self):
        pipeline = self.make_pipeline(False, 'art27475')
        pipeline.is_overlay = True
        pipeline.data_gitref = 'b' * 40
        pipeline.parse_record_log = MagicMock(
            return_value={'image_build_konflux': [{'has_olm_bundle': '0', 'status': '0', 'nvrs': 'operand-1-1.p3'}]}
        )
        with patch('pyartcd.jenkins.start_build') as submit:
            pipeline.trigger_bundle_build()

        submit.assert_called_once()
        params = submit.call_args.kwargs['params']
        self.assertEqual(params['OPERATOR_NVRS'], '')
        self.assertEqual(params['DOOZER_DATA_GITREF'], 'b' * 40)

    async def test_branch_protection_notification_requires_live_stream_build(self):
        Path(self.temp_dir.name, 'record.log').touch()
        for dry_run in (True, False):
            for assembly in ('stream', 'test'):
                with self.subTest(dry_run=dry_run, assembly=assembly):
                    pipeline = self.make_pipeline(dry_run, assembly)
                    pipeline.rebase_images = AsyncMock()
                    pipeline.build_images = AsyncMock()
                    with patch(
                        'pyartcd.pipelines.ocp4_konflux.util.notify_branch_protection_missing', new_callable=AsyncMock
                    ) as notify:
                        await pipeline.rebase_and_build_images()

                    self.assertEqual(notify.await_count, int(not dry_run and assembly == 'stream'))
                    self.assertEqual(pipeline.runtime.new_mail_client.call_count, notify.await_count)
                    pipeline.rebase_images.assert_awaited_once()
                    pipeline.build_images.assert_awaited_once()


class TestMirrorTestBuildsToQuay(unittest.IsolatedAsyncioTestCase):
    """Tests for the test-build auto-sync hook (mirror_test_builds_to_quay)."""

    def make_pipeline(self, assembly='test', dry_run=False):
        runtime = MagicMock(dry_run=dry_run)
        with patch('pyartcd.pipelines.ocp4_konflux.util.default_release_suffix', return_value='202408190000'):
            pipeline = KonfluxOcpPipeline(
                runtime=runtime,
                assembly=assembly,
                version='4.18',
                data_path='https://github.com/example/ocp-build-data',
                image_build_strategy='all',
                rpm_build_strategy='none',
                build_priority='auto',
            )
        return pipeline

    async def test_noop_when_not_test_assembly(self):
        pipeline = self.make_pipeline(assembly='stream')
        pipeline.building_images = MagicMock(return_value=True)
        pipeline.parse_record_log = MagicMock()
        with patch('pyartcd.pipelines.ocp4_konflux.sync_image_to_quay', new_callable=AsyncMock) as mock_sync:
            await pipeline.mirror_test_builds_to_quay()
        mock_sync.assert_not_awaited()
        pipeline.parse_record_log.assert_not_called()

    async def test_syncs_good_builds_and_skips_rhcos_failed_embargoed(self):
        pipeline = self.make_pipeline(assembly='test')
        pipeline.building_images = MagicMock(return_value=True)
        pipeline.parse_record_log = MagicMock(
            return_value={
                'image_build_konflux': [
                    {
                        'name': 'ose-good',
                        'status': '0',
                        'image_pullspec': 'quay.io/x/art-images@sha256:aaa',
                        'image_tag': 'good-tag',
                        'nvrs': 'ose-good-4.18.0-1.p0',
                    },
                    {
                        'name': 'ose-embargoed',
                        'status': '0',
                        'image_pullspec': 'quay.io/x/art-images@sha256:bbb',
                        'image_tag': 'embargoed-tag',
                        'nvrs': 'ose-embargoed-4.18.0-1.p1',
                    },
                    {
                        'name': 'rhcos-node-image',
                        'status': '0',
                        'image_pullspec': 'quay.io/x/art-images@sha256:ccc',
                        'image_tag': 'rhcos-tag',
                        'nvrs': 'rhcos-node-image-4.18.0-1.p0',
                    },
                    {
                        'name': 'ose-failed',
                        'status': '1',
                        'image_pullspec': 'quay.io/x/art-images@sha256:ddd',
                        'image_tag': 'failed-tag',
                        'nvrs': 'ose-failed-4.18.0-1.p0',
                    },
                ]
            }
        )

        def fake_embargo(nvr):
            return '.p1' in nvr

        with (
            patch('pyartcd.pipelines.ocp4_konflux.sync_image_to_quay', new_callable=AsyncMock) as mock_sync,
            patch('pyartcd.pipelines.ocp4_konflux.is_nvr_embargoed', side_effect=fake_embargo),
        ):
            await pipeline.mirror_test_builds_to_quay()

        # Only the single good, non-RHCOS, non-embargoed, successful build should sync, and only
        # the build-specific image_tag is applied (no floating "<name>-<X.Y>" tag).
        mock_sync.assert_awaited_once_with(
            'quay.io/x/art-images@sha256:aaa',
            KONFLUX_IMAGE_TEST_REPO,
            ['good-tag'],
            dry_run=False,
            logger=ANY,
        )

    async def test_one_sync_failure_still_attempts_others_and_raises(self):
        pipeline = self.make_pipeline(assembly='test')
        pipeline.building_images = MagicMock(return_value=True)
        pipeline.parse_record_log = MagicMock(
            return_value={
                'image_build_konflux': [
                    {
                        'name': 'ose-one',
                        'status': '0',
                        'image_pullspec': 'quay.io/x/art-images@sha256:aaa',
                        'image_tag': 'one-tag',
                        'nvrs': 'ose-one-4.18.0-1.p0',
                    },
                    {
                        'name': 'ose-two',
                        'status': '0',
                        'image_pullspec': 'quay.io/x/art-images@sha256:bbb',
                        'image_tag': 'two-tag',
                        'nvrs': 'ose-two-4.18.0-1.p0',
                    },
                ]
            }
        )

        async def fake_sync(image_pullspec, *args, **kwargs):
            if image_pullspec == 'quay.io/x/art-images@sha256:aaa':
                raise RuntimeError('mirror failed')

        with (
            patch(
                'pyartcd.pipelines.ocp4_konflux.sync_image_to_quay',
                new_callable=AsyncMock,
                side_effect=fake_sync,
            ) as mock_sync,
            patch('pyartcd.pipelines.ocp4_konflux.is_nvr_embargoed', return_value=False),
        ):
            with self.assertRaises(RuntimeError):
                await pipeline.mirror_test_builds_to_quay()

        # Both eligible builds were attempted even though the first one failed.
        self.assertEqual(mock_sync.await_count, 2)
        synced_pullspecs = {call.args[0] for call in mock_sync.await_args_list}
        self.assertEqual(
            synced_pullspecs,
            {'quay.io/x/art-images@sha256:aaa', 'quay.io/x/art-images@sha256:bbb'},
        )

    async def test_no_images_building_is_noop(self):
        pipeline = self.make_pipeline(assembly='test')
        pipeline.building_images = MagicMock(return_value=False)
        pipeline.parse_record_log = MagicMock()
        with patch('pyartcd.pipelines.ocp4_konflux.sync_image_to_quay', new_callable=AsyncMock) as mock_sync:
            await pipeline.mirror_test_builds_to_quay()
        mock_sync.assert_not_awaited()
        pipeline.parse_record_log.assert_not_called()


if __name__ == "__main__":
    unittest.main()
