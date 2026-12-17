import asyncio
from collections import OrderedDict
from pathlib import Path
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import click
from parameterized import parameterized
from pyartcd.click_validators import validate_release_date
from pyartcd.pipelines.gen_assembly import GenAssemblyPipeline

from pyartcd import constants


class TestGenAssemblyPipeline(IsolatedAsyncioTestCase):
    @patch("artcommonlib.exectools.cmd_gather_async", autospec=True, return_value=(0, "a b c", ""))
    def test_get_nightlies(self, cmd_gather_async: AsyncMock):
        runtime = MagicMock()
        pipeline = GenAssemblyPipeline(
            runtime,
            "openshift-4.12",
            "4.12.99",
            "brew",
            "https://example.com/ocp-build-data.git",
            nightlies=(),
            allow_pending=False,
            allow_rejected=False,
            allow_inconsistency=False,
            custom=False,
            arches=(),
            in_flight="4.11.88",
            previous_list=(),
            auto_previous=True,
            auto_trigger_build_sync=False,
            skip_get_nightlies=False,
        )
        actual = asyncio.run(pipeline._get_nightlies())
        self.assertEqual(actual, ["a", "b", "c"])
        cmd_gather_async.assert_awaited_once_with(
            ['doozer', '--group', 'openshift-4.12', '--assembly', 'stream', '--build-system', 'brew', 'get-nightlies'],
            stderr=None,
            env=ANY,
        )

        cmd_gather_async.reset_mock()
        pipeline.allow_pending = True
        pipeline.allow_inconsistency = True
        pipeline.allow_rejected = True
        actual = asyncio.run(pipeline._get_nightlies())
        self.assertEqual(actual, ["a", "b", "c"])
        cmd_gather_async.assert_awaited_once_with(
            [
                'doozer',
                '--group',
                'openshift-4.12',
                '--assembly',
                'stream',
                '--build-system',
                'brew',
                'get-nightlies',
                '--allow-pending',
                '--allow-rejected',
                '--allow-inconsistency',
            ],
            stderr=None,
            env=ANY,
        )

        cmd_gather_async.reset_mock()
        pipeline.arches = ("x86_64", "aarch64")
        pipeline.custom = True
        pipeline.nightlies = ("n1", "n2")
        actual = asyncio.run(pipeline._get_nightlies())
        self.assertEqual(actual, ["a", "b", "c"])
        cmd_gather_async.assert_awaited_once_with(
            [
                'doozer',
                '--group',
                'openshift-4.12',
                '--assembly',
                'stream',
                '--build-system',
                'brew',
                '--arches',
                'x86_64,aarch64',
                'get-nightlies',
                '--allow-pending',
                '--allow-rejected',
                '--allow-inconsistency',
                '--matching=n1',
                '--matching=n2',
            ],
            stderr=None,
            env=ANY,
        )

    @patch("artcommonlib.exectools.cmd_gather_async", autospec=True)
    def test_gen_assembly_from_releases(self, cmd_gather_async: AsyncMock):
        runtime = MagicMock()
        pipeline = GenAssemblyPipeline(
            runtime,
            "openshift-4.12",
            "4.12.99",
            "brew",
            "https://example.com/ocp-build-data.git",
            nightlies=(),
            allow_pending=False,
            allow_rejected=False,
            allow_inconsistency=False,
            custom=False,
            arches=(),
            in_flight="4.11.88",
            previous_list=(),
            auto_previous=True,
            auto_trigger_build_sync=False,
            skip_get_nightlies=False,
        )
        out = """
releases:
  4.12.99:
    assembly:
      basis:
        brew_event: 123456
        reference_releases:
          aarch64: nightly1
          ppc64le: nightly2
          s390x: nightly3
          x86_64: nightly4
      group:
        advisories:
          extras: -1
          image: -1
          metadata: -1
          rpm: -1
        release_jira: ART-0
        upgrades: 4.11.1,4.11.2,4.11.3,4.11.88
      members:
        images: []
        rpms: []
      rhcos:
        machine-os-content:
          images:
            aarch64: registry.example.com/rhcos@sha256:606487eb3c86e011412820dd52db558e68ac09106e209953d596619c6f6b0287
            ppc64le: registry.example.com/rhcos@sha256:e8a5656fbedd12c1a9e2c8c182c87e0f35546ef6828204f5b00dd7d3859c6c88
            s390x: registry.example.com/rhcos@sha256:16b6c9da7d8b23b57d6378a9de36fd21455147f3e27d5fe5ee8864852b31065a
            x86_64: registry.example.com/rhcos@sha256:b2e3b0ef40b7ad82b7e4107c1283baca71397b757d3e429ceefc6b1514e19848
      type: standard
        """.strip()
        cmd_gather_async.return_value = (0, out, "")
        candidate_nightlies = ["nightly1", "nightly2", "nightly3", "nightly4"]
        actual = asyncio.run(pipeline._gen_assembly_from_releases(candidate_nightlies))
        self.assertIn("4.12.99", actual["releases"])

    @parameterized.expand(
        [
            ("openshift-4.12", "4.12.99", "4.12.99"),
            ("openshift-4.23", "rc.2", "4.23-rc.2"),
            ("openshift-5.1", "rc.2", "5.1-rc.2"),
            ("openshift-4.23", "ec.2", "4.23-ec.2"),
            ("openshift-5.1", "ec.2", "5.1-ec.2"),
        ]
    )
    @patch("pathlib.Path.exists", autospec=True, return_value=True)
    @patch("pyartcd.util.get_github_client_for_org")
    @patch("pyartcd.util.new_roundtrip_yaml_handler")
    @patch("pyartcd.util.GitRepository", autospec=True)
    def test_create_or_update_pull_request(
        self,
        group: str,
        assembly: str,
        title_assembly: str,
        git_repo: MagicMock,
        mock_yaml_handler: MagicMock,
        mock_get_client: MagicMock,
        *_,
    ):
        yaml = mock_yaml_handler.return_value
        runtime = MagicMock(
            dry_run=False,
            config={
                "build_config": {
                    "ocp_build_data_repo_push_url": "git@github.com:someone/ocp-build-data.git",
                }
            },
        )
        pipeline = GenAssemblyPipeline(
            runtime,
            group,
            assembly,
            "brew",
            constants.OCP_BUILD_DATA_URL,
            nightlies=(),
            allow_pending=False,
            allow_rejected=False,
            allow_inconsistency=False,
            custom=False,
            arches=(),
            in_flight="4.11.88",
            previous_list=(),
            auto_previous=True,
            auto_trigger_build_sync=False,
            skip_get_nightlies=False,
        )
        pipeline._working_dir = Path("/path/to/working")
        yaml.load.return_value = OrderedDict(
            [
                (
                    "releases",
                    OrderedDict(
                        [
                            ("4.12.98", OrderedDict()),
                            ("4.12.97", OrderedDict()),
                        ]
                    ),
                ),
            ]
        )
        fn = MagicMock(
            return_value=OrderedDict(
                [
                    (
                        "releases",
                        OrderedDict(
                            [
                                (assembly, OrderedDict()),
                                ("4.12.98", OrderedDict()),
                                ("4.12.97", OrderedDict()),
                            ]
                        ),
                    ),
                ]
            )
        )
        git_repo.return_value.commit_push.return_value = True
        gh_repo = mock_get_client.return_value.get_repo.return_value
        gh_repo.get_pulls.return_value = []
        gh_repo.create_pull.return_value = MagicMock(
            html_url="https://github.example.com/foo/bar/pull/1234", number=1234
        )
        actual = asyncio.run(pipeline._create_or_update_pull_request(fn))
        self.assertEqual(actual.number, 1234)
        git_repo.return_value.setup.assert_awaited_once_with("git@github.com:someone/ocp-build-data.git")
        git_repo.return_value.fetch_switch_branch.assert_awaited_once_with(
            f'auto-gen-assembly-{group}-{assembly}', group
        )
        yaml.load.assert_called_once_with(pipeline._working_dir / 'ocp-build-data-push/releases.yml')
        git_repo.return_value.commit_push.assert_awaited_once_with(ANY)
        gh_repo.create_pull.assert_called_once_with(
            head=f'someone:auto-gen-assembly-{group}-{assembly}',
            base=group,
            title=f'Add assembly {title_assembly}',
            body=ANY,
            maintainer_can_modify=True,
        )

    @patch.dict("os.environ", {"QUAY_AUTH_FILE": "/tmp/auth.json"})
    @patch("pyartcd.pipelines.gen_assembly.RegistryConfig")
    @patch("pyartcd.pipelines.gen_assembly.GenAssemblyPipeline._get_latest_accepted_nightly", return_value="nightly2")
    @patch(
        "pyartcd.pipelines.gen_assembly.GenAssemblyPipeline._create_or_update_pull_request",
        autospec=True,
        return_value=MagicMock(html_url="https://github.example.com/foo/bar/pull/1234", number=1234),
    )
    @patch("pyartcd.pipelines.gen_assembly.GenAssemblyPipeline._gen_assembly_from_releases", autospec=True)
    @patch("pyartcd.pipelines.gen_assembly.GenAssemblyPipeline._get_nightlies", autospec=True)
    async def test_run(
        self,
        get_nightlies: AsyncMock,
        _gen_assembly_from_releases: AsyncMock,
        _create_or_update_pull_request: AsyncMock,
        _get_latest_accepted_nightly: AsyncMock,
        mock_registry_config: MagicMock,
    ):
        # Mock RegistryConfig context manager
        mock_registry_config.return_value.__enter__.return_value = "/tmp/global_auth.json"
        mock_registry_config.return_value.__exit__.return_value = None

        runtime = MagicMock(
            dry_run=False,
            config={
                "build_config": {
                    "ocp_build_data_repo_push_url": "git@github.com:someone/ocp-build-data.git",
                }
            },
        )
        runtime.new_slack_client.return_value = AsyncMock()
        runtime.new_slack_client.return_value.say.return_value = {'message': {'ts': ''}}
        runtime.new_slack_client.return_value.bind_channel = MagicMock()

        pipeline = GenAssemblyPipeline(
            runtime,
            "openshift-4.12",
            "4.12.99",
            "brew",
            constants.OCP_BUILD_DATA_URL,
            nightlies=(),
            allow_pending=False,
            allow_rejected=False,
            allow_inconsistency=False,
            custom=False,
            arches=(),
            in_flight="4.11.88",
            previous_list=(),
            auto_previous=True,
            auto_trigger_build_sync=False,
            skip_get_nightlies=False,
        )
        pipeline._working_dir = Path("/path/to/working")
        get_nightlies.return_value = ["nightly1", "nightly2", "nightly3", "nightly4"]
        _gen_assembly_from_releases.return_value = OrderedDict(
            [
                ("releases", OrderedDict([("4.12.99", OrderedDict())])),
            ]
        )
        await pipeline.run()
        get_nightlies.assert_awaited_once_with(pipeline)
        _gen_assembly_from_releases.assert_awaited_once_with(pipeline, ['nightly1', 'nightly2', 'nightly3', 'nightly4'])
        _create_or_update_pull_request.assert_awaited_once_with(pipeline, ANY)


class TestGenAssemblyBuildData(IsolatedAsyncioTestCase):
    def _make_pipeline(self, dry_run, data_path=None, data_gitref='', configured_path=None):
        runtime = MagicMock(
            dry_run=dry_run,
            config={'build_config': {'ocp_build_data_url': configured_path}} if configured_path else {},
        )
        return GenAssemblyPipeline(
            runtime=runtime,
            group='openshift-5.1',
            assembly='5.1.1',
            build_system='konflux',
            data_path=data_path,
            data_gitref=data_gitref,
            nightlies=(),
            allow_pending=False,
            allow_rejected=False,
            allow_inconsistency=False,
            custom=False,
            arches=(),
            in_flight='none',
            previous_list=(),
            auto_previous=True,
            auto_trigger_build_sync=False,
            skip_get_nightlies=False,
        )

    def test_live_build_rejects_data_overrides(self):
        for data_path, data_gitref, configured_path in (
            ('https://github.com/locriandev/ocp-build-data', '', None),
            ('/tmp/ocp-build-data', '', None),
            (None, 'feature/test', None),
            (None, 'openshift-5.1', None),
            (None, 'abc123', None),
            (None, '', 'https://github.com/locriandev/ocp-build-data'),
        ):
            with self.subTest(data_path=data_path, data_gitref=data_gitref, configured_path=configured_path):
                with self.assertRaisesRegex(ValueError, 'require --dry-run'):
                    self._make_pipeline(False, data_path, data_gitref, configured_path)

    def test_live_build_keeps_default_repository_and_group(self):
        for path in (None, '', constants.OCP_BUILD_DATA_URL, f'{constants.OCP_BUILD_DATA_URL}.git/'):
            with self.subTest(path=path):
                pipeline = self._make_pipeline(False, data_path=path)
                self.assertEqual(pipeline._doozer_group, 'openshift-5.1')
                self.assertEqual(pipeline._doozer_env_vars['DOOZER_DATA_PATH'], path or constants.OCP_BUILD_DATA_URL)
        pipeline = self._make_pipeline(False, configured_path=f'{constants.OCP_BUILD_DATA_URL}.git')
        self.assertEqual(pipeline._doozer_env_vars['DOOZER_DATA_PATH'], f'{constants.OCP_BUILD_DATA_URL}.git')

    def test_dry_run_rejects_local_paths_with_refs(self):
        for path in ('/tmp/ocp-build-data', './ocp-build-data', '../ocp-build-data', 'file:///tmp/ocp-build-data'):
            for configured in (False, True):
                with self.subTest(path=path, configured=configured):
                    with self.assertRaisesRegex(ValueError, '--data-gitref cannot be used with a local --data-path'):
                        self._make_pipeline(
                            True,
                            data_path=None if configured else path,
                            data_gitref='feature/test',
                            configured_path=path if configured else None,
                        )

    def test_dry_run_keeps_local_working_tree_without_ref(self):
        for path in ('/tmp/ocp-build-data', './ocp-build-data'):
            with self.subTest(path=path):
                pipeline = self._make_pipeline(True, data_path=path)
                self.assertEqual(pipeline._doozer_env_vars['DOOZER_DATA_PATH'], path)
                self.assertEqual(pipeline._doozer_group, 'openshift-5.1')

    def test_dry_run_accepts_remote_paths_with_refs(self):
        for path in (
            'https://github.com/locriandev/ocp-build-data',
            'git@github.com:locriandev/ocp-build-data.git',
            'ssh://git@github.com/locriandev/ocp-build-data.git',
        ):
            with self.subTest(path=path):
                pipeline = self._make_pipeline(True, data_path=path, data_gitref='feature/test')
                self.assertEqual(pipeline._doozer_env_vars['DOOZER_DATA_PATH'], path)
                self.assertEqual(pipeline._doozer_group, 'openshift-5.1@feature/test')

    @patch('artcommonlib.exectools.cmd_gather_async', autospec=True)
    async def test_dry_run_applies_ref_to_both_doozer_commands(self, cmd_gather_async):
        path = 'https://github.com/locriandev/ocp-build-data'
        for gitref in ('feature/rhcos-from-konflux-5.1', 'test-tag', 'abc123', ''):
            with self.subTest(gitref=gitref):
                pipeline = self._make_pipeline(True, data_path=path, data_gitref=gitref)
                expected_group = f'openshift-5.1@{gitref}' if gitref else 'openshift-5.1'
                cmd_gather_async.reset_mock()
                cmd_gather_async.return_value = (0, 'nightly1 nightly2', '')
                self.assertEqual(await pipeline._get_nightlies(), ['nightly1', 'nightly2'])
                cmd_gather_async.return_value = (0, 'releases: {}', '')
                self.assertEqual(await pipeline._gen_assembly_from_releases(['nightly1']), {'releases': {}})

                self.assertEqual(cmd_gather_async.await_count, 2)
                for args in cmd_gather_async.await_args_list:
                    cmd = args.args[0]
                    self.assertEqual(cmd[cmd.index('--group') + 1], expected_group)
                    self.assertEqual(args.kwargs['env']['DOOZER_DATA_PATH'], path)
                self.assertEqual(pipeline.group, 'openshift-5.1')
                self.assertEqual(pipeline._ocp_version, (5, 1))


class TestValidateReleaseDate(TestCase):
    """
    Test the validate_release_date callback function.
    """

    def test_validate_release_date_elliott_format(self):
        """
        Test that dates in elliott format (YYYY-Mon-DD) are accepted as-is.
        """
        result = validate_release_date(None, None, "2026-Mar-31")
        self.assertEqual(result, "2026-Mar-31")

        result = validate_release_date(None, None, "2020-Nov-25")
        self.assertEqual(result, "2020-Nov-25")

    def test_validate_release_date_numeric_format(self):
        """
        Test that dates in numeric format (YYYY-MM-DD) are converted to elliott format.
        """
        result = validate_release_date(None, None, "2026-03-31")
        self.assertEqual(result, "2026-Mar-31")

        result = validate_release_date(None, None, "2020-11-25")
        self.assertEqual(result, "2020-Nov-25")

    def test_validate_release_date_none(self):
        """
        Test that None is returned when no date is provided.
        """
        result = validate_release_date(None, None, None)
        self.assertIsNone(result)

    def test_validate_release_date_invalid_format(self):
        """
        Test that invalid date formats raise BadParameter.
        """
        with self.assertRaises(click.BadParameter) as context:
            validate_release_date(None, None, "2026/03/31")

        self.assertIn("must be in YYYY-Mon-DD format", str(context.exception))

        with self.assertRaises(click.BadParameter) as context:
            validate_release_date(None, None, "invalid-date")

        self.assertIn("must be in YYYY-Mon-DD format", str(context.exception))
