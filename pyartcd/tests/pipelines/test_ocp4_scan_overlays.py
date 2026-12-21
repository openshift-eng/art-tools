"""Local discovery and dispatch checks; no live Jenkins or source scans."""

from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, Mock, patch

import yaml
from pyartcd.jenkins import Jobs
from pyartcd.pipelines import ocp4_scan_overlays as overlays
from pyartcd.pipelines.ocp4_scan_konflux import run_scan

SHA = 'a' * 40
DATA_PATH = 'https://github.com/openshift-priv/ocp-build-data'


def definition(active=True):
    return {'assembly': {'type': 'overlay', 'active': active, 'basis': {'assembly': 'stream'}}}


class TestOverlayDiscovery(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.runtime = SimpleNamespace(working_dir=Path(directory.name), dry_run=True)
        self.git = self.enterContext(patch.object(overlays, 'GitData'))
        self.git.return_value.commit_hash = SHA
        self.loader = self.enterContext(patch.object(overlays, 'BuildDataLoader')).return_value
        self.loader.load_group_config.return_value = {
            'name': 'openshift-4.14',
            'assemblies': {'enabled': True},
            'overlay_assemblies': {'enabled': True},
        }
        self.loader.load_releases_config.return_value = {
            'releases': {
                'stream': {'assembly': {'type': 'stream'}},
                '4.14.1': {'assembly': {'type': 'standard'}},
                'art900': definition(),
                'art27475': definition(),
                'art123': definition(False),
            }
        }

    def test_reads_active_overlays_and_pins_one_checkout_commit(self):
        names, revision = overlays.discover_overlays(self.runtime, '4.14', DATA_PATH, 'pilot-branch')
        self.assertEqual(names, ['art27475', 'art900'])
        self.assertEqual(revision, SHA)
        self.assertEqual(self.git.call_args.kwargs['data_path'], DATA_PATH)
        self.assertEqual(self.git.call_args.kwargs['commitish'], 'pilot-branch')
        self.assertEqual(self.loader.load_releases_config.call_count, 1)

    def test_discovery_checkouts_are_unique_and_removed_after_reading(self):
        directories = []

        def capture(**kwargs):
            directory = Path(kwargs['clone_dir'])
            self.assertTrue(directory.is_dir())
            directories.append(directory)
            return SimpleNamespace(commit_hash=SHA)

        self.git.side_effect = capture
        for _ in range(2):
            self.assertEqual(
                overlays.discover_overlays(self.runtime, '4.14', DATA_PATH, ''), (['art27475', 'art900'], SHA)
            )
        self.assertNotEqual(*directories)
        self.assertTrue(all(not directory.exists() for directory in directories))

    def test_uses_the_real_loader_for_templated_group_metadata(self):
        from artcommonlib.config import BuildDataLoader
        from ruamel.yaml import YAML

        directory = self.runtime.working_dir
        (directory / 'group.yml').write_text(
            'name: openshift-{MAJOR}.{MINOR}\nvars:\n  MAJOR: 4\n  MINOR: 14\n'
            'assemblies:\n  enabled: true\noverlay_assemblies:\n  enabled: true\n'
        )
        with (directory / 'releases.yml').open('w') as file:
            YAML().dump({'releases': {'art27475': definition()}}, file)

        def load_data(key, replace_vars=None):
            text = (directory / (key + '.yml')).read_text()
            if replace_vars:
                text = text.format(**replace_vars)
            return SimpleNamespace(data=YAML(typ='safe').load(text))

        self.git.return_value = SimpleNamespace(data_dir=str(directory), commit_hash=SHA, load_data=load_data)
        with patch.object(overlays, 'BuildDataLoader', wraps=BuildDataLoader):
            self.assertEqual(overlays.discover_overlays(self.runtime, '4.14', DATA_PATH, ''), (['art27475'], SHA))

    def test_disabled_assemblies_cannot_be_scanned_as_stream(self):
        self.loader.load_group_config.return_value['assemblies']['enabled'] = False
        with self.assertRaisesRegex(ValueError, 'assemblies.enabled: true'):
            overlays.discover_overlays(self.runtime, '4.14', DATA_PATH, '')

    def test_defaults_to_the_group_branch(self):
        overlays.discover_overlays(self.runtime, '4.14', DATA_PATH, '')
        self.assertEqual(self.git.call_args.kwargs['commitish'], 'openshift-4.14')

    def test_disabled_group_is_a_noop(self):
        self.loader.load_group_config.return_value['overlay_assemblies']['enabled'] = False
        self.assertEqual(overlays.discover_overlays(self.runtime, '4.14', DATA_PATH, ''), ([], SHA))
        self.loader.load_releases_config.assert_not_called()

    def test_rejects_wrong_group_or_invalid_overlay_before_dispatch(self):
        self.loader.load_group_config.return_value['name'] = 'openshift-4.12'
        with self.assertRaisesRegex(ValueError, 'does not match'):
            overlays.discover_overlays(self.runtime, '4.14', DATA_PATH, '')
        self.loader.load_group_config.return_value['name'] = 'openshift-4.14'
        self.loader.load_releases_config.return_value['releases']['art900']['assembly']['active'] = 'false'
        with self.assertRaisesRegex(ValueError, 'active must be a boolean'):
            overlays.discover_overlays(self.runtime, '4.14', DATA_PATH, '')

    def test_rejects_an_unresolved_data_revision(self):
        self.git.return_value.commit_hash = None
        with self.assertRaisesRegex(ValueError, 'resolved build-data commit'):
            overlays.discover_overlays(self.runtime, '4.14', DATA_PATH, '')


class TestOverlayScanDispatch(IsolatedAsyncioTestCase):
    def setUp(self):
        self.runtime = SimpleNamespace(working_dir=Path('/tmp'), dry_run=True)
        self.discover = self.enterContext(
            patch.object(overlays, 'discover_overlays', return_value=(['art27475', 'art900'], SHA))
        )
        self.scan = self.enterContext(patch.object(overlays, 'run_scan', new_callable=AsyncMock))

    async def run_overlays(self, skip_plashet_checks=False):
        await overlays.scan_overlays(
            self.runtime,
            '4.14',
            DATA_PATH,
            'pilot-branch',
            'openshift-enterprise-cli',
            False,
            '/ci/kubeconfig',
            skip_plashet_checks=skip_plashet_checks,
        )

    async def test_passes_overlay_names_snapshot_and_filters_to_existing_scan(self):
        await self.run_overlays()
        self.assertEqual(self.scan.await_count, 2)
        for invocation, assembly in zip(self.scan.await_args_list, ['art27475', 'art900'], strict=True):
            self.assertEqual(
                invocation.kwargs,
                {
                    'runtime': self.runtime,
                    'version': '4.14',
                    'assembly': assembly,
                    'data_path': DATA_PATH,
                    'data_gitref': SHA,
                    'image_list': 'openshift-enterprise-cli',
                    'skip_rpms': False,
                    'rebuild_before': None,
                    'ci_kubeconfig': '/ci/kubeconfig',
                    'skip_plashet_checks': False,
                },
            )
        self.assertTrue(self.runtime.dry_run)

    async def test_skip_plashet_checks_is_passed_to_every_overlay(self):
        await self.run_overlays(skip_plashet_checks=True)
        self.assertEqual(self.scan.await_count, 2)
        for invocation in self.scan.await_args_list:
            self.assertTrue(invocation.kwargs['skip_plashet_checks'])

    async def test_cli_honors_explicit_skip_options(self):
        import asyncio

        from click.testing import CliRunner

        for skip in (False, True):
            with self.subTest(skip=skip):
                args = ['--version=4.14', '--ci-kubeconfig=/ci/kubeconfig']
                if skip:
                    args.extend(['--skip-rpms', '--skip-plashet-checks'])
                with patch.object(overlays, 'scan_overlays', new_callable=AsyncMock) as scan:
                    # The synchronous Click wrapper owns its event loop.
                    def invoke():
                        with asyncio.Runner():
                            return CliRunner().invoke(
                                overlays.ocp4_scan_overlays, args, obj=Mock(spec=overlays.Runtime)
                            )

                    result = await asyncio.to_thread(invoke)
                self.assertEqual(result.exit_code, 0, f'{result.output}: {result.exception!r}')
                self.assertEqual(scan.await_args.args[2], DATA_PATH)
                self.assertEqual(scan.await_args.args[5], skip)
                self.assertEqual(scan.await_args.args[-1], skip)

    async def test_overlay_scan_dispatches_changed_rpms_to_build_job(self):
        self.discover.return_value = (['art27475'], SHA)
        self.runtime.dry_run = False
        report = yaml.safe_dump({'images': [], 'rpms': [{'name': 'private-rpm', 'changed': True}], 'data_gitref': SHA})

        async def locked(**kwargs):
            await kwargs['coro']

        with (
            patch.object(overlays, 'run_scan', run_scan),
            patch('pyartcd.pipelines.ocp4_scan_konflux.jenkins.init_jenkins'),
            patch('pyartcd.pipelines.ocp4_scan_konflux.jenkins.start_build') as build,
            patch(
                'pyartcd.pipelines.ocp4_scan_konflux.util.load_releases_config',
                return_value={'releases': {'art27475': definition()}},
            ),
            patch('pyartcd.pipelines.ocp4_scan_konflux.util.update_run_title'),
            patch('pyartcd.pipelines.ocp4_scan_konflux.util.update_run_description', return_value=None),
            patch('pyartcd.pipelines.ocp4_scan_konflux.locks.get_run_lock_owner', return_value='owner'),
            patch('pyartcd.pipelines.ocp4_scan_konflux.locks.run_with_lock', side_effect=locked),
            patch(
                'pyartcd.pipelines.ocp4_scan_konflux.exectools.cmd_gather_async', return_value=(0, report, '')
            ) as command,
        ):
            await self.run_overlays()
        self.assertNotIn('--skip-rpms', command.await_args.args[0])
        build.assert_called_once()
        self.assertEqual(build.call_args.kwargs['job'], Jobs.OCP4_KONFLUX)
        params = build.call_args.kwargs['params']
        self.assertEqual(params['RPM_BUILD_STRATEGY'], 'only')
        self.assertEqual(params['RPM_LIST'], 'private-rpm')
        self.assertEqual(params['ASSEMBLY'], 'art27475')
        self.assertEqual(params['DOOZER_DATA_PATH'], DATA_PATH)
        self.assertEqual(params['DOOZER_DATA_GITREF'], SHA)

    async def test_no_active_overlays_does_not_scan_stream(self):
        self.discover.return_value = ([], SHA)
        await self.run_overlays()
        self.scan.assert_not_awaited()

    async def test_failed_overlay_does_not_prevent_remaining_scans(self):
        self.scan.side_effect = [RuntimeError('security gate failed'), None]
        with self.assertRaisesRegex(RuntimeError, 'Overlay scans failed: art27475'):
            await self.run_overlays()
        self.assertEqual([item.kwargs['assembly'] for item in self.scan.await_args_list], ['art27475', 'art900'])

    async def test_discovery_error_does_not_start_any_scan(self):
        self.discover.side_effect = RuntimeError('cannot read releases')
        with self.assertRaisesRegex(RuntimeError, 'cannot read releases'):
            await self.run_overlays()
        self.scan.assert_not_awaited()


class TestSharedScanExecution(IsolatedAsyncioTestCase):
    async def test_live_overlay_scan_preserves_the_existing_scan_and_build_locks(self):
        runtime = SimpleNamespace(dry_run=False)
        pipeline = Mock(skipped=False, run=AsyncMock())

        async def locked(**kwargs):
            await kwargs['coro']

        with (
            patch('pyartcd.pipelines.ocp4_scan_konflux.jenkins.init_jenkins'),
            patch('pyartcd.pipelines.ocp4_scan_konflux.Ocp4ScanPipeline', return_value=pipeline) as constructor,
            patch('pyartcd.pipelines.ocp4_scan_konflux.locks.get_run_lock_owner', return_value='owner'),
            patch('pyartcd.pipelines.ocp4_scan_konflux.locks.run_with_lock', side_effect=locked) as lock,
        ):
            await run_scan(
                runtime,
                '4.14',
                'art27475',
                DATA_PATH,
                SHA,
                '',
                False,
                None,
                '/ci/kubeconfig',
                skip_plashet_checks=True,
            )
        self.assertTrue(constructor.call_args.kwargs['skip_plashet_checks'])
        self.assertEqual(
            [item.kwargs['lock_name'] for item in lock.await_args_list],
            [
                'lock:scan-konflux:4.14:art27475',
                'lock:build-konflux:4.14:art27475',
            ],
        )
        pipeline.run.assert_awaited_once()

    async def test_dry_run_does_not_acquire_locks(self):
        runtime = SimpleNamespace(dry_run=True)
        pipeline = Mock(skipped=False, run=AsyncMock())
        with (
            patch('pyartcd.pipelines.ocp4_scan_konflux.jenkins.init_jenkins'),
            patch('pyartcd.pipelines.ocp4_scan_konflux.Ocp4ScanPipeline', return_value=pipeline) as constructor,
            patch('pyartcd.pipelines.ocp4_scan_konflux.locks.run_with_lock', new_callable=AsyncMock) as lock,
        ):
            await run_scan(
                runtime,
                '4.14',
                'art27475',
                DATA_PATH,
                SHA,
                '',
                False,
                None,
                '/ci/kubeconfig',
                skip_plashet_checks=True,
            )
        self.assertTrue(constructor.call_args.kwargs['skip_plashet_checks'])
        lock.assert_not_awaited()
        pipeline.run.assert_awaited_once()
