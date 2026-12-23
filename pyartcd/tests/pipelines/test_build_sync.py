import json
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, call, patch

from artcommonlib.model import Model
from click.testing import CliRunner
from pyartcd.pipelines.build_sync import BuildSyncPipeline, build_sync


class TestBuildSync(IsolatedAsyncioTestCase):
    def pipeline_args(self, **overrides):
        return (
            dict(
                runtime=MagicMock(dry_run=False),
                version='4.22',
                assembly='stream',
                publish=False,
                data_path='https://github.com/openshift-eng/ocp-build-data',
                emergency_ignore_issues=False,
                retrigger_current_nightly=False,
                doozer_data_gitref=None,
                images=None,
                exclude_arches=None,
                skip_multiarch_payload=False,
                embargo_permit_ack=False,
                build_system='konflux',
            )
            | overrides
        )

    def test_rejects_brew_payloads(self):
        with self.assertRaisesRegex(ValueError, 'Brew build-sync has been retired'):
            BuildSyncPipeline(**self.pipeline_args(build_system='brew'))

    @patch('pyartcd.pipelines.build_sync.uses_konflux_imagestream_override')
    def test_preserves_konflux_imagestream_names_and_counter(self, override):
        for enabled, expected in [(True, '4.22-art-latest'), (False, '4.22-konflux-art-latest')]:
            with self.subTest(override=enabled):
                override.return_value = enabled
                pipeline = BuildSyncPipeline(**self.pipeline_args())
                self.assertEqual(pipeline.is_base_name, expected)
                self.assertEqual(pipeline.fail_count_name, 'count:build-sync-failure:konflux:stream:4.22')

    @patch.dict('os.environ', {'KUBECONFIG': '/path/to/kubeconfig'})
    @patch('pyartcd.pipelines.build_sync.exectools.cmd_gather_async')
    async def test_tags_coreos_into_both_private_ci_streams(self, execute):
        pipeline = BuildSyncPipeline(**self.pipeline_args(version='5.0'))
        pullspec = 'quay.io/openshift-release-dev/ocp-v4.0-art-dev@sha256:' + 'a' * 64
        execute.return_value = (0, json.dumps({'tag': {'from': {'name': pullspec}}}), '')
        tag = 'rhel-coreos-10'
        pipeline.supported_arches = ['x86_64']
        pipeline.group_runtime = MagicMock(group_config=Model({'rhcos': {'payload_tags': [{'name': tag}]}}))

        await pipeline._update_ci_rhcos_tags()

        oc = 'oc --kubeconfig /path/to/kubeconfig'
        self.assertEqual(
            execute.await_args_list,
            [
                call(f'{oc} -n ocp get istag/{pipeline.is_base_name}:{tag} -o=json'),
                call(f'{oc} -n ocp tag {pullspec} 5.0:{tag} --import-mode=PreserveOriginal'),
                call(f'{oc} -n ocp-priv tag {pullspec} 5.0-priv:{tag} --import-mode=PreserveOriginal'),
                call(f'{oc} -n ocp-priv tag {pullspec} 5.0:{tag} --import-mode=PreserveOriginal'),
            ],
        )

    @patch('pyartcd.pipelines.build_sync.jenkins.init_jenkins')
    def test_cli_rejects_brew_before_connecting_to_jenkins(self, init_jenkins):
        result = CliRunner().invoke(build_sync, ['--version', '4.22', '--build-system', 'brew'])
        self.assertEqual(result.exit_code, 2)
        self.assertIn("'brew' is not 'konflux'", result.output)
        init_jenkins.assert_not_called()

    @patch('pyartcd.pipelines.build_sync.jenkins')
    @patch('pyartcd.pipelines.build_sync.exectools.cmd_assert_async')
    @patch('pyartcd.pipelines.build_sync.branch_arches', return_value=['x86_64'])
    @patch('pyartcd.pipelines.build_sync.GroupRuntime.create')
    @patch('pyartcd.pipelines.build_sync.load_releases_config')
    async def test_build_sync_reads_private_visibility_from_selected_ref(
        self, load_releases_config, _group_runtime, branch_arches, execute, _jenkins
    ):
        data_path = 'https://example.com/private-build-data'
        data_ref = 'a' * 40
        load_releases_config.return_value = {
            "releases": {"art1": {"assembly": {"type": "custom", "visibility": "private"}}}
        }
        pipeline = await BuildSyncPipeline.create(
            **self.pipeline_args(assembly='art1', data_path=data_path, doozer_data_gitref=data_ref)
        )
        pipeline.comment_on_assembly_pr = AsyncMock()
        pipeline._update_ci_rhcos_tags = AsyncMock()

        await pipeline._run_pipeline()
        await pipeline.handle_success()

        load_releases_config.assert_awaited_once_with(f'openshift-4.22@{data_ref}', data_path)
        branch_arches.assert_awaited_once_with(
            group='openshift-4.22',
            assembly='art1',
            build_system='konflux',
            data_path=data_path,
            doozer_data_gitref=data_ref,
        )
        execute.assert_awaited_once()
        command = execute.await_args.args[0]
        self.assertIn(f'--group=openshift-4.22@{data_ref}', command)
        self.assertIn(f'--data-path={data_path}', command)
        self.assertIn('--apply', command)
        self.assertIn('--apply-multi-arch', command)
        pipeline.comment_on_assembly_pr.assert_not_awaited()
        pipeline._update_ci_rhcos_tags.assert_not_awaited()
        pipeline.slack_client.say.assert_not_called()

    @patch('pyartcd.pipelines.build_sync.exectools.cmd_assert_async')
    @patch('pyartcd.pipelines.build_sync.GroupRuntime.create')
    @patch('pyartcd.pipelines.build_sync.load_releases_config')
    async def test_overlay_sync_requires_multi_pipeline(self, releases, _group_runtime, execute):
        releases.return_value = {
            'releases': {
                'art27474': {
                    'assembly': {
                        'type': 'overlay',
                        'active': True,
                        'visibility': 'private',
                        'basis': {'assembly': 'stream'},
                    }
                }
            }
        }
        with self.assertRaisesRegex(ValueError, 'must use build-sync-multi'):
            await BuildSyncPipeline.create(**self.pipeline_args(assembly='art27474'))
        execute.assert_not_awaited()

    @patch('pyartcd.pipelines.build_sync.GroupRuntime.create')
    @patch('pyartcd.pipelines.build_sync.load_releases_config')
    async def test_private_assembly_rejects_public_options(self, load_releases_config, _group_runtime):
        load_releases_config.return_value = {
            "releases": {"art1": {"assembly": {"type": "custom", "visibility": "private"}}}
        }
        for option in ('publish', 'retrigger_current_nightly', 'embargo_permit_ack'):
            with self.subTest(option=option), self.assertRaisesRegex(ValueError, "visibility: private is incompatible"):
                await BuildSyncPipeline.create(**self.pipeline_args(assembly='art1', **{option: True}))

    @patch('pyartcd.pipelines.build_sync.exectools.cmd_assert_async')
    @patch('pyartcd.pipelines.build_sync.exectools.cmd_gather_async')
    @patch('pyartcd.pipelines.build_sync.jenkins.update_title')
    @patch('pyartcd.pipelines.build_sync.branch_arches', return_value=['x86_64'])
    async def test_syncs_assembly_imagestreams_without_exporting_resources(
        self, _branch_arches, _update_title, gather, execute
    ):
        for assembly in ('stream', 'rc.2', 'test'):
            with self.subTest(assembly=assembly):
                pipeline = BuildSyncPipeline(**self.pipeline_args(assembly=assembly))
                pipeline.comment_on_assembly_pr = AsyncMock()
                pipeline._sync_assembly_imagestreams = AsyncMock()

                await pipeline._run_pipeline()

                pipeline._sync_assembly_imagestreams.assert_awaited_once_with()
                gather.assert_not_awaited()
                execute.assert_not_awaited()
