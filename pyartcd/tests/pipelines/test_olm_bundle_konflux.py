import asyncio
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from pyartcd.pipelines.olm_bundle_konflux import _stage_release_related_images


class TestStageReleaseRelatedImages(unittest.IsolatedAsyncioTestCase):
    """A stage release failure must be attributed to individual operators, not the whole job.

    pyartcd drops only the failed operators from the FBC trigger list, so it needs the per-operator
    `stage_release_related_images` records doozer writes to record.log.
    """

    def setUp(self):
        self._working_dir = TemporaryDirectory()
        self.addCleanup(self._working_dir.cleanup)
        self.runtime = mock.MagicMock(dry_run=False, doozer_working=self._working_dir.name)

    def _write_record_log(self, *records):
        lines = []
        for record in records:
            fields = "|".join(f"{k}={v}" for k, v in record.items())
            lines.append(f"stage_release_related_images|{fields}|")
        Path(self._working_dir.name, 'record.log').write_text("\n".join(lines) + "\n")

    async def _run(self):
        return await _stage_release_related_images(
            runtime=self.runtime,
            doozer_base_cmd=['doozer', '--group=rhacm2-2.16'],
            namespace='ns',
            final_kubeconfig='/path/to/kubeconfig',
            operator_nvrs=['operator-a-1-1', 'operator-b-1-1'],
        )

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async")
    async def test_returns_empty_list_on_success(self, cmd_assert_async: mock.AsyncMock):
        self.assertEqual(await self._run(), [])
        cmd = cmd_assert_async.await_args.args[0]
        self.assertEqual(cmd[-2:], ['operator-a-1-1', 'operator-b-1-1'])
        self.assertIn('beta:bundle:stage-release-related-images', cmd)

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async")
    async def test_returns_failed_operator_nvrs(self, cmd_assert_async: mock.AsyncMock):
        cmd_assert_async.side_effect = ChildProcessError('doozer failed')
        self._write_record_log(
            {'status': '1', 'operator_nvr': 'operator-a-1-1', 'operator': 'operator-a', 'message': 'boom'},
            {'status': '0', 'operator_nvr': 'operator-b-1-1', 'operator': 'operator-b', 'message': ''},
        )

        self.assertEqual(await self._run(), ['operator-a-1-1'])

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async")
    async def test_reraises_when_no_per_operator_results(self, cmd_assert_async: mock.AsyncMock):
        """A crash before any operator ran (bad kubeconfig, etc.) is a job-wide failure."""
        cmd_assert_async.side_effect = ChildProcessError('doozer failed')

        with self.assertRaises(ChildProcessError):
            await self._run()

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async")
    async def test_reraises_when_all_records_succeeded(self, cmd_assert_async: mock.AsyncMock):
        cmd_assert_async.side_effect = ChildProcessError('doozer failed')
        self._write_record_log(
            {'status': '0', 'operator_nvr': 'operator-a-1-1', 'operator': 'operator-a', 'message': ''},
            {'status': '0', 'operator_nvr': 'operator-b-1-1', 'operator': 'operator-b', 'message': ''},
        )

        with self.assertRaises(ChildProcessError):
            await self._run()

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async")
    async def test_partial_child_failure_treats_missing_results_as_unconfirmed(self, cmd):
        cmd.side_effect = ChildProcessError('child terminated')
        self._write_record_log({'status': '1', 'operator_nvr': 'operator-a-1-1'})
        self.assertEqual(await self._run(), ['operator-a-1-1', 'operator-b-1-1'])
        self._write_record_log({'status': '0', 'operator_nvr': 'operator-a-1-1'})
        self.assertEqual(await self._run(), ['operator-b-1-1'])

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async")
    async def test_passes_dry_run_through(self, cmd_assert_async: mock.AsyncMock):
        self.runtime.dry_run = True
        await self._run()
        self.assertIn('--dry-run', cmd_assert_async.await_args.args[0])


class TestOlmBundleKonfluxStageReleaseGating(unittest.IsolatedAsyncioTestCase):
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.tekton.is_tekton_context", return_value=False)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.resolve_konflux_fbc_stage_release_plan", return_value=True)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.jenkins")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.locks")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.load_group_config")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux._stage_release_related_images")
    async def test_stream_force_release_dispatches_fbcs_only_for_new_bundles(
        self, stage, config, cmd, locks, jenkins, plan, tekton
    ):
        for reused in (True, False):
            with self.subTest(reused=reused):
                jenkins.start_build_fbc.reset_mock()
                stage.reset_mock()
                stage.return_value = []

                async def build(args):
                    self.assertIn('--public-operator-fallback', args)
                    self.assertEqual(args[-1], 'operator-1.0-1.p2')
                    workdir = Path(next(a.split('=', 1)[1] for a in args if a.startswith('--working-dir=')))
                    (workdir / 'record.log').write_text(
                        'build_stream_bundle|operator_nvr=operator-1.0-1.p2|bundle_nvr=bundle-1.0.1.p2-1|'
                        f'planned=false|reused={str(reused).lower()}|\n'
                    )

                cmd.side_effect = build
                await self._run_pipeline(
                    stage,
                    config,
                    locks,
                    jenkins,
                    nvrs='operator-1.0-1.p2',
                    force_release=True,
                    group_config_extra={
                        'konflux': {'private_fixes_git_repo': 'https://github.com/example/private'},
                        'OCP_TARGET_VERSIONS': ['4.18'],
                    },
                )
                stage.assert_awaited_once()
                self.assertEqual(jenkins.start_build_fbc.call_count, 0 if reused else 1)

    """Stage release should only run when bundles were actually built, unless --force-release is set."""

    def setUp(self):
        self._working_dir = TemporaryDirectory()
        self.addCleanup(self._working_dir.cleanup)
        self.runtime = mock.MagicMock(
            dry_run=False, doozer_working=self._working_dir.name, working_dir=Path(self._working_dir.name)
        )

    def _write_bundle_record(self, status='0', operator_nvr='op-1-1', bundle_nvr='op-bundle-1-1'):
        line = f"build_olm_bundle_konflux|status={status}|operator_nvr={operator_nvr}|bundle_nvr={bundle_nvr}|"
        Path(self._working_dir.name, 'record.log').write_text(line + "\n")

    def _get_original_func(self):
        from pyartcd.pipelines.olm_bundle_konflux import olm_bundle_konflux

        # Unwrap pass_runtime -> click_coroutine -> original async function
        return olm_bundle_konflux.callback.__wrapped__.__wrapped__

    async def _run_pipeline(
        self,
        mock_stage_release,
        mock_load_group_config,
        mock_locks,
        mock_jenkins,
        nvrs='operator-container-4.18.0-1',
        force_release=False,
        product='rhacm2',
        group_config_extra=None,
        group='rhacm2-2.16',
        data_path='https://github.com/openshift-eng/ocp-build-data',
        data_gitref='',
    ):
        async def run_with_lock(*, coro, **_kwargs):
            return await coro

        mock_locks.run_with_lock = mock.AsyncMock(side_effect=run_with_lock)
        group_cfg = {'product': product, 'vars': {'MAJOR': '2', 'MINOR': '16'}}
        if group_config_extra:
            group_cfg.update(group_config_extra)
        mock_load_group_config.return_value = group_cfg
        mock_jenkins.get_build_path_or_random.return_value = 'test'
        mock_jenkins.get_propagatable_params.return_value = {}

        await self._get_original_func()(
            runtime=self.runtime,
            version='4.18',
            assembly='stream',
            data_path=data_path,
            data_gitref=data_gitref,
            nvrs=nvrs,
            only=None,
            exclude=None,
            force=False,
            force_release=force_release,
            kubeconfig='/fake/kubeconfig',
            plr_template='',
            group=group,
        )

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.tekton.is_tekton_context", return_value=False)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.resolve_konflux_fbc_stage_release_plan", return_value=True)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.jenkins")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.locks")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.load_group_config")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux._stage_release_related_images")
    async def test_stream_dry_run_previews_new_bundles_and_cleans_workdirs(
        self,
        stage_release,
        load_group_config,
        cmd_assert,
        locks,
        jenkins,
        _stage_plan,
        _tekton,
    ):
        self.runtime.dry_run = True
        workdirs = []

        async def build_bundles(cmd):
            self.assertIn('--dry-run', cmd)
            workdir_arg = next(arg for arg in cmd if arg.startswith('--working-dir='))
            workdir = Path(workdir_arg.split('=', 1)[1])
            workdirs.append(workdir)
            visibility = cmd[cmd.index('--stream-visibility') + 1]
            records = f"build_stream_bundle|operator_nvr=op-1-1|bundle_nvr={visibility}-bundle-1-1|planned=true|\n"
            if visibility == 'public':
                records += "build_stream_bundle|operator_nvr=reused-1-1|bundle_nvr=reused-bundle-1-1|planned=false|\n"
            (workdir / 'record.log').write_text(records)

        cmd_assert.side_effect = build_bundles
        stage_release.return_value = []
        await self._run_pipeline(
            stage_release,
            load_group_config,
            locks,
            jenkins,
            group_config_extra={
                'konflux': {'private_fixes_git_repo': 'https://github.com/example/private'},
                'OCP_TARGET_VERSIONS': ['4.18'],
            },
        )

        self.assertEqual(len(workdirs), 2)
        self.assertTrue(all(not workdir.exists() for workdir in workdirs))
        self.assertEqual(stage_release.await_args.args[-1], ('reused-bundle-1-1',))
        jenkins.start_build_fbc.assert_called_once()
        self.assertEqual(jenkins.start_build_fbc.call_args.kwargs['operator_nvrs'], ['reused-1-1=reused-bundle-1-1'])
        self.runtime.logger.info.assert_any_call(
            "Dry run: Would stage-release related images for %s=%s", 'op-1-1', 'public-bundle-1-1'
        )
        self.runtime.logger.info.assert_any_call(
            "Dry run: Would build %s FBC for target %s with %s", 'private', '4.18', 'op-1-1=private-bundle-1-1'
        )

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.jenkins")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.locks")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.load_group_config", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux._stage_release_related_images", new_callable=mock.AsyncMock)
    async def test_stage_release_skipped_when_bundles_not_rebuilt(
        self,
        mock_stage_release,
        mock_load_group_config,
        mock_cmd_assert,
        mock_locks,
        mock_jenkins,
    ):
        """When all bundles are skipped (already exist), stage release should not run."""
        await self._run_pipeline(mock_stage_release, mock_load_group_config, mock_locks, mock_jenkins)

        mock_stage_release.assert_not_called()
        mock_jenkins.start_build_fbc.assert_called_once()
        self.assertIn('--variant=rhacm2', mock_cmd_assert.await_args.args[0])

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.jenkins")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.locks")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.load_group_config", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux._stage_release_related_images", new_callable=mock.AsyncMock)
    async def test_standard_ocp_bundle_build_passes_explicit_variant(
        self,
        mock_stage_release,
        mock_load_group_config,
        mock_cmd_assert,
        mock_locks,
        mock_jenkins,
    ):
        """Standard OCP bundle builds must not rely on Doozer's default variant."""
        await self._run_pipeline(
            mock_stage_release,
            mock_load_group_config,
            mock_locks,
            mock_jenkins,
            product="ocp",
            group_config_extra={"vars": {"MAJOR": "5", "MINOR": "1"}},
            group="openshift-5.1",
        )

        self.assertIn('--variant=ocp', mock_cmd_assert.await_args.args[0])

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.jenkins")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.locks")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.load_group_config", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux._stage_release_related_images", new_callable=mock.AsyncMock)
    async def test_stage_release_runs_when_force_release_set(
        self,
        mock_stage_release,
        mock_load_group_config,
        mock_cmd_assert,
        mock_locks,
        mock_jenkins,
    ):
        """A force-release of existing bundles stages images without rebuilding FBCs."""
        mock_stage_release.return_value = []
        await self._run_pipeline(
            mock_stage_release, mock_load_group_config, mock_locks, mock_jenkins, force_release=True
        )

        mock_stage_release.assert_called_once()
        mock_jenkins.start_build_fbc.assert_not_called()

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.jenkins")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.locks")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.load_group_config", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux._stage_release_related_images", new_callable=mock.AsyncMock)
    async def test_force_release_rebuilt_bundle_still_triggers_fbc(
        self,
        mock_stage_release,
        mock_load_group_config,
        mock_cmd_assert,
        mock_locks,
        mock_jenkins,
    ):
        """A bundle rebuilt during force-release still needs a new FBC."""
        mock_stage_release.return_value = []
        self._write_bundle_record()

        await self._run_pipeline(
            mock_stage_release, mock_load_group_config, mock_locks, mock_jenkins, force_release=True
        )

        mock_stage_release.assert_called_once()
        mock_jenkins.start_build_fbc.assert_called_once()

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.jenkins")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.locks")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.load_group_config", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux._stage_release_related_images", new_callable=mock.AsyncMock)
    async def test_stage_release_runs_when_bundles_actually_built(
        self,
        mock_stage_release,
        mock_load_group_config,
        mock_cmd_assert,
        mock_locks,
        mock_jenkins,
    ):
        """New OCP bundles must be stage-released before triggering FBC builds."""
        stage_release_completed = asyncio.Event()

        async def stage_release(**kwargs):
            await asyncio.sleep(0)
            stage_release_completed.set()
            return []

        def start_fbc(**kwargs):
            self.assertTrue(stage_release_completed.is_set())

        mock_stage_release.side_effect = stage_release
        mock_jenkins.start_build_fbc.side_effect = start_fbc
        self._write_bundle_record(status='0', operator_nvr='op-1-1', bundle_nvr='op-bundle-1-1')

        await self._run_pipeline(
            mock_stage_release,
            mock_load_group_config,
            mock_locks,
            mock_jenkins,
            nvrs='',
            product='ocp',
            group='openshift-4.18',
            group_config_extra={'vars': {'MAJOR': '4', 'MINOR': '18'}},
        )

        mock_stage_release.assert_awaited_once()
        mock_jenkins.start_build_fbc.assert_called_once()

    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.jenkins")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.locks")
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.exectools.cmd_assert_async", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux.load_group_config", new_callable=mock.AsyncMock)
    @mock.patch("pyartcd.pipelines.olm_bundle_konflux._stage_release_related_images", new_callable=mock.AsyncMock)
    async def test_stage_release_skipped_when_no_plan_configured(
        self,
        mock_stage_release,
        mock_load_group_config,
        mock_cmd_assert,
        mock_locks,
        mock_jenkins,
    ):
        """Products with no configured stage release plan skip stage release even with --force-release and built bundles."""
        mock_stage_release.return_value = []
        self._write_bundle_record(status='0', operator_nvr='op-1-1', bundle_nvr='op-bundle-1-1')

        await self._run_pipeline(
            mock_stage_release,
            mock_load_group_config,
            mock_locks,
            mock_jenkins,
            nvrs='',
            force_release=True,
            product='ocp',
            group_config_extra={'vars': {'MAJOR': '5', 'MINOR': '99'}},
            group='openshift-5.99',
        )

        mock_stage_release.assert_not_called()
        mock_jenkins.start_build_fbc.assert_called_once()

    async def test_jenkins_children_keep_private_build_data_source(self):
        module = 'pyartcd.pipelines.olm_bundle_konflux'
        for group, extra, targets in (
            ('external-secrets-1.1', {'OCP_TARGET_VERSIONS': ['4.18', '4.19']}, ['4.18', '4.19']),
            ('external-secrets-1.1', {}, ['']),
            ('openshift-4.18', {}, ['']),
        ):
            with (
                self.subTest(group=group),
                mock.patch(f'{module}.jenkins') as jenkins,
                mock.patch(f'{module}.locks') as locks,
                mock.patch(f'{module}.exectools.cmd_assert_async', new_callable=mock.AsyncMock),
                mock.patch(f'{module}.load_group_config', new_callable=mock.AsyncMock) as load_group,
                mock.patch(f'{module}._stage_release_related_images', new_callable=mock.AsyncMock) as stage,
                mock.patch(f'{module}.tekton.is_tekton_context', return_value=False),
                mock.patch(f'{module}.asyncio.sleep', new_callable=mock.AsyncMock),
            ):
                await self._run_pipeline(
                    stage,
                    load_group,
                    locks,
                    jenkins,
                    group=group,
                    group_config_extra=extra,
                    data_path='https://github.com/openshift-priv/ocp-build-data',
                    data_gitref='a' * 40,
                )
                self.assertEqual(jenkins.start_build_fbc.call_count, len(targets))
                for call in jenkins.start_build_fbc.call_args_list:
                    self.assertEqual(
                        call.kwargs['doozer_data_path'], 'https://github.com/openshift-priv/ocp-build-data'
                    )
                    self.assertEqual(call.kwargs['doozer_data_gitref'], 'a' * 40)

    async def test_tekton_children_keep_build_data_source(self):
        """Every Tekton FBC trigger must use the same build-data repository and ref as its bundle."""
        module = 'pyartcd.pipelines.olm_bundle_konflux'
        for group, extra, targets in (
            ('external-secrets-1.1', {'OCP_TARGET_VERSIONS': ['4.18', '4.19']}, ['4.18', '4.19']),
            ('external-secrets-1.1', {}, ['']),
            ('openshift-4.18', {}, ['']),
        ):
            for data_path, data_gitref in (
                ('https://github.com/fbladilo/ocp-build-data', 'test-policy-ref'),
                ('https://github.com/openshift-priv/ocp-build-data', 'a' * 40),
                ('https://github.com/openshift-eng/ocp-build-data', ''),
            ):
                with (
                    self.subTest(group=group, targets=targets, data_gitref=data_gitref),
                    mock.patch(f'{module}.jenkins') as jenkins,
                    mock.patch(f'{module}.locks') as locks,
                    mock.patch(f'{module}.exectools.cmd_assert_async', new_callable=mock.AsyncMock),
                    mock.patch(f'{module}.load_group_config', new_callable=mock.AsyncMock) as load_group,
                    mock.patch(f'{module}._stage_release_related_images', new_callable=mock.AsyncMock) as stage,
                    mock.patch(f'{module}.tekton.is_tekton_context', return_value=True),
                    mock.patch(f'{module}.tekton.start_pipeline_run', return_value='child-run') as start,
                    mock.patch(f'{module}.tekton.annotate_current_pipelinerun'),
                    mock.patch(f'{module}.asyncio.sleep', new_callable=mock.AsyncMock),
                ):
                    await self._run_pipeline(
                        stage,
                        load_group,
                        locks,
                        jenkins,
                        group=group,
                        group_config_extra=extra,
                        data_path=data_path,
                        data_gitref=data_gitref,
                    )
                    self.assertEqual(start.call_count, len(targets))
                    for call, target in zip(start.call_args_list, targets):
                        params = call.kwargs['params']
                        self.assertEqual(params['data-path'], data_path)
                        self.assertEqual(params['data-gitref'], data_gitref)
                        self.assertEqual(params.get('ocp-target-version', ''), target)


if __name__ == '__main__':
    unittest.main()
