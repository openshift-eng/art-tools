import inspect
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, patch

from pyartcd.pipelines.build_sync_multi import BuildSyncMultiPipeline, build_sync_multi

DATA_PATH = 'https://github.com/openshift-priv/ocp-build-data'
REVISION = 'a' * 40


class TestBuildSyncMulti(IsolatedAsyncioTestCase):
    def setUp(self):
        self.group_runtime = self.enterContext(patch('pyartcd.pipelines.build_sync_multi.GroupRuntime.create'))
        self.releases = self.enterContext(patch('pyartcd.pipelines.build_sync_multi.load_releases_config'))
        self.releases.return_value = {
            'releases': {
                'art27476': {
                    'assembly': {
                        'type': 'overlay',
                        'active': True,
                        'visibility': 'private',
                        'basis': {'assembly': 'stream'},
                    }
                }
            }
        }
        self.execute = self.enterContext(patch('pyartcd.pipelines.build_sync_multi.exectools.cmd_assert_async'))
        self.jenkins = self.enterContext(patch('pyartcd.pipelines.build_sync_multi.jenkins'))

    def pipeline_args(self, **overrides):
        return (
            dict(
                runtime=MagicMock(dry_run=False),
                version='4.14',
                assembly='art27476',
                data_path=DATA_PATH,
                doozer_data_gitref=REVISION,
                multi_model=None,
                exclude_arches=None,
                emergency_ignore_issues=False,
                embargo_permit_ack=False,
            )
            | overrides
        )

    async def test_overlay_uses_direct_selection_for_all_configured_architectures(self):
        for version, arches in [('4.12', ['x86_64']), ('4.14', ['x86_64', 'aarch64', 's390x', 'ppc64le'])]:
            for dry_run in (False, True):
                with self.subTest(version=version, dry_run=dry_run):
                    pipeline = await BuildSyncMultiPipeline.create(
                        **self.pipeline_args(version=version, runtime=MagicMock(dry_run=dry_run), multi_model='')
                    )
                    pipeline.comment_on_assembly_pr = AsyncMock()
                    with (
                        patch.dict('os.environ', {'QUAY_AUTH_FILE': '/tmp/quay-auth.json'}),
                        patch('pyartcd.pipelines.build_sync_multi.RegistryConfig') as registry,
                        patch('pyartcd.pipelines.build_sync_multi.branch_arches', return_value=arches) as branch_arches,
                    ):
                        registry.return_value.__enter__.return_value = '/tmp/merged-auth.json'
                        await pipeline.run()
                        await pipeline.handle_success()
                    self.assertTrue(pipeline.overlay_only and pipeline.private_only)
                    self.assertEqual(pipeline.supported_arches, arches)
                    self.releases.assert_awaited_with(f'openshift-{version}@{REVISION}', DATA_PATH)
                    branch_arches.assert_awaited_once_with(
                        group=f'openshift-{version}',
                        assembly='art27476',
                        build_system='konflux',
                        data_path=DATA_PATH,
                        doozer_data_gitref=REVISION,
                    )
                    command = self.execute.await_args.args[0]
                    self.assertIn('--assembly=art27476', command)
                    self.assertIn('--build-system=konflux', command)
                    self.assertIn(f'--group=openshift-{version}@{REVISION}', command)
                    self.assertIn(f'--data-path={DATA_PATH}', command)
                    self.assertIn('--registry-config=/tmp/merged-auth.json', command)
                    self.assertFalse(
                        any(arg.startswith(('--multi-model', '--exclude-arch', '--images')) for arg in command)
                    )
                    self.assertNotIn('--apply', command)
                    self.assertEqual('--apply-multi-arch' in command, not dry_run)
                    self.assertEqual('--moist-run' in command, dry_run)
                    self.assertEqual('--skip-gc-tagging' in command, dry_run)
                    pipeline.comment_on_assembly_pr.assert_not_awaited()
                    pipeline.slack_client.say.assert_not_called()

    async def test_stream_model_default_and_explicit_model_are_preserved(self):
        for requested, expected in [(None, 'amd64:0'), ('', 'amd64:0'), ('arm64:1', 'arm64:1')]:
            with self.subTest(model=requested):
                pipeline = await BuildSyncMultiPipeline.create(
                    **self.pipeline_args(assembly='stream', multi_model=requested)
                )
                await pipeline._generate_multi_imagestream()
                command = self.execute.await_args.args[0]
                self.assertIn(f'--multi-model={expected}', command)
                self.assertIn('--apply', command)
                self.assertIn('--apply-multi-arch', command)
                self.assertFalse(pipeline.overlay_only)
        self.releases.assert_not_awaited()

    async def test_overlay_rejects_model_partial_arches_and_check_bypasses(self):
        for option, value in (
            ('multi_model', 'amd64:0'),
            ('exclude_arches', 's390x'),
            ('emergency_ignore_issues', True),
            ('embargo_permit_ack', True),
        ):
            with self.subTest(option=option), self.assertRaisesRegex(ValueError, 'Overlay sync'):
                await BuildSyncMultiPipeline.create(**self.pipeline_args(**{option: value}))
        self.execute.assert_not_awaited()

    async def test_unreadable_assembly_definition_stops_before_payload_generation(self):
        self.releases.return_value = None
        with self.assertRaisesRegex(ValueError, 'Unable to load assembly definition'):
            await BuildSyncMultiPipeline.create(**self.pipeline_args())
        self.execute.assert_not_awaited()

    async def test_overlay_lock_is_isolated_from_stream_and_other_overlays(self):
        for assembly in ('stream', 'art27476', 'art27477'):
            with self.subTest(assembly=assembly):
                pipeline = MagicMock(overlay_only=assembly != 'stream', run=AsyncMock(), handle_success=AsyncMock())

                async def under_lock(coro, **kwargs):
                    await coro

                args = self.pipeline_args(assembly=assembly)
                args['data_gitref'] = args.pop('doozer_data_gitref')
                with (
                    patch('pyartcd.pipelines.build_sync_multi.BuildSyncMultiPipeline.create', return_value=pipeline),
                    patch('pyartcd.pipelines.build_sync_multi.locks.run_with_lock', side_effect=under_lock) as lock,
                ):
                    await inspect.unwrap(build_sync_multi.callback)(**args)
                expected = 'lock:build-sync-multi:4.14' + (':' + assembly if assembly != 'stream' else '')
                self.assertEqual(lock.await_args.kwargs['lock_name'], expected)
                pipeline.run.assert_awaited_once()
