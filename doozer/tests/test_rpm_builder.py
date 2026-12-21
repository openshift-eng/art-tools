import io
import logging
from pathlib import Path
from unittest import IsolatedAsyncioTestCase, mock

from artcommonlib import gitdata
from artcommonlib.exectools import RetryException
from artcommonlib.model import Model
from doozerlib import distgit, rpmcfg
from doozerlib.rpm_builder import RPMBuilder


class TestRPMBuilder(IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        pass

    def _make_runtime(self, assembly=None):
        runtime = mock.MagicMock()
        runtime.build_system = 'brew'
        runtime.group_config = Model({})
        runtime.group_config.public_upstreams = [
            {"private": "https://github.com/openshift-priv", "public": "https://github.com/openshift"}
        ]
        runtime.brew_logs_dir = "/path/to/brew-logs"
        runtime.group = "openshift-4.8"
        runtime.assembly = assembly
        stream = io.StringIO()
        logging.basicConfig(level=logging.INFO, stream=stream)
        runtime.logger = logging.getLogger()
        return runtime

    def _make_rpm_meta(self, runtime, source_sha, distgit_sha):
        data_obj = gitdata.DataObj(
            "foo",
            "/path/to/ocp-build-data/rpms/foo.yml",
            {
                "name": "foo",
                "content": {
                    "source": {
                        "git": {"url": "git@github.com:openshift-priv/foo.git", "branch": {"target": "release-4.8"}},
                        "specfile": "foo.spec",
                        "modifications": [
                            {"action": "add", "command": ["my-command", "--my-arg"]},
                        ],
                    },
                },
                "targets": ["rhaos-4.4-rhel-8-candidate", "rhaos-4.4-rhel-7-candidate"],
            },
        )

        rpm = rpmcfg.RPMMetadata(runtime, data_obj, clone_source=False)
        rpm.clone_source = mock.MagicMock(return_value=source_sha)
        rpm.get_package_name_from_spec = mock.Mock(return_value='foo')
        rpm.logger = mock.MagicMock(spec=logging.Logger)
        rpm.private_fix = False
        rpm.pre_init_sha = source_sha
        rpm.source_path = "/path/to/sources/foo"
        rpm.specfile = rpm.source_path + "/foo.spec"
        rpm.targets = ["rhaos-4.4-rhel-8-candidate", "rhaos-4.4-rhel-7-candidate"]
        dg = distgit.RPMDistGitRepo(rpm, autoclone=False)
        dg.distgit_dir = "/path/to/distgits/rpms/foo"
        dg.dg_path = Path(dg.distgit_dir)
        dg.commit = mock.MagicMock(return_value=distgit_sha)
        dg.push_async = mock.AsyncMock()
        rpm.distgit_repo = mock.MagicMock(return_value=dg)
        rpm._run_modifications = mock.MagicMock()
        return rpm

    @mock.patch("doozerlib.rpm_builder.Path.mkdir")
    @mock.patch("shutil.copy")
    @mock.patch("aiofiles.os.remove")
    @mock.patch("aiofiles.open")
    @mock.patch("artcommonlib.exectools.cmd_gather_async")
    @mock.patch("artcommonlib.exectools.cmd_assert_async")
    async def test_rebase(
        self,
        mocked_cmd_assert_async: mock.Mock,
        mocked_cmd_gather_async: mock.Mock,
        mocked_open: mock.Mock,
        mocked_os_remove: mock.Mock,
        mocked_copy: mock.Mock,
        mocked_mkdir: mock.Mock,
    ):
        source_sha = "3f17b42b8aa7d294c0d2b6f946af5fe488f3a722"
        distgit_sha = "4cd7f576ad005aadd3c25ea56c7986bc6a7e7340"
        runtime = self._make_runtime()
        rpm = self._make_rpm_meta(runtime, source_sha, distgit_sha)
        dg = rpm.distgit_repo()
        mocked_cmd_gather_async.side_effect = lambda cmd, **kwargs: {
            "spectool": (0, "Source0: 1.tar.gz\nSource1: a.diff\nPatch0: b/c.diff\n", "")
        }.get(cmd[0], (0, "fake_stdout", "fake_stderr"))

        builder = RPMBuilder(runtime, scratch=False, dry_run=False)
        builder._populate_specfile_async = mock.AsyncMock(return_value=["fake spec content"])

        actual = await builder.rebase(rpm, "1.2.3", "202104070000.test.p?")

        self.assertEqual(actual, distgit_sha)
        self.assertEqual(rpm.release, "202104070000.test.p0.g" + source_sha[:7])
        mocked_open.assert_called_once_with(dg.dg_path / "foo.spec", "w")
        mocked_open.return_value.__aenter__.return_value.writelines.assert_called_once_with(["fake spec content"])
        mocked_cmd_assert_async.assert_any_call(
            [
                "tar",
                "-czf",
                str(dg.dg_path / f"{rpm.config.name}-{rpm.version}-{rpm.release}.tar.gz"),
                "--exclude=.git",
                rf"--transform=s,^\./,{rpm.config.name}-{rpm.version}/,",
                ".",
            ],
            cwd=rpm.source_path,
        )
        mocked_cmd_assert_async.assert_any_call(
            ["rhpkg", "new-sources", f"{rpm.config.name}-{rpm.version}-{rpm.release}.tar.gz"], cwd=dg.dg_path
        )
        mocked_cmd_gather_async.assert_called_with(["spectool", "--", str(dg.dg_path / "foo.spec")], cwd=dg.dg_path)
        mocked_copy.assert_any_call(Path(rpm.source_path) / "a.diff", dg.dg_path / "a.diff", follow_symlinks=False)
        mocked_copy.assert_any_call(Path(rpm.source_path) / "b/c.diff", dg.dg_path / "b/c.diff", follow_symlinks=False)
        rpm._run_modifications.assert_called_once_with(f"{rpm.source_path}/foo.spec", rpm.source_path)
        dg.commit.assert_called_once_with(
            f"Automatic commit of package [{rpm.config.name}] release [{rpm.version}-{rpm.release}].",
            commit_attributes={
                'version': '1.2.3',
                'release': '202104070000.test.p0.g3f17b42',
                'io.openshift.build.commit.id': '3f17b42b8aa7d294c0d2b6f946af5fe488f3a722',
                'io.openshift.build.source-location': None,
            },
        )
        dg.push_async.assert_called_once()

    @mock.patch("doozerlib.rpm_builder.Path.mkdir")
    @mock.patch("shutil.copy")
    @mock.patch("aiofiles.os.remove")
    @mock.patch("aiofiles.open")
    @mock.patch("artcommonlib.exectools.cmd_gather_async")
    @mock.patch("artcommonlib.exectools.cmd_assert_async")
    async def test_rebase_with_assembly(
        self,
        mocked_cmd_assert_async: mock.Mock,
        mocked_cmd_gather_async: mock.Mock,
        mocked_open: mock.Mock,
        mocked_os_remove: mock.Mock,
        mocked_copy: mock.Mock,
        mocked_mkdir: mock.Mock,
    ):
        source_sha = "3f17b42b8aa7d294c0d2b6f946af5fe488f3a722"
        distgit_sha = "4cd7f576ad005aadd3c25ea56c7986bc6a7e7340"
        runtime = self._make_runtime(assembly='tester')
        rpm = self._make_rpm_meta(runtime, source_sha, distgit_sha)
        dg = rpm.distgit_repo()
        mocked_cmd_gather_async.side_effect = lambda cmd, **kwargs: {
            "spectool": (0, "Source0: 1.tar.gz\nSource1: a.diff\nPatch0: b/c.diff\n", "")
        }.get(cmd[0], (0, "fake_stdout", "fake_stderr"))

        builder = RPMBuilder(runtime, scratch=False, dry_run=False)
        builder._populate_specfile_async = mock.AsyncMock(return_value=["fake spec content"])

        actual = await builder.rebase(rpm, "1.2.3", "202104070000.test.p?")

        self.assertEqual(actual, distgit_sha)
        self.assertEqual(rpm.release, "202104070000.test.p0.g" + source_sha[:7] + '.assembly.tester')
        mocked_open.assert_called_once_with(dg.dg_path / "foo.spec", "w")
        mocked_open.return_value.__aenter__.return_value.writelines.assert_called_once_with(["fake spec content"])
        mocked_cmd_assert_async.assert_any_call(
            [
                "tar",
                "-czf",
                str(dg.dg_path / f"{rpm.config.name}-{rpm.version}-{rpm.release}.tar.gz"),
                "--exclude=.git",
                rf"--transform=s,^\./,{rpm.config.name}-{rpm.version}/,",
                ".",
            ],
            cwd=rpm.source_path,
        )
        mocked_cmd_assert_async.assert_any_call(
            ["rhpkg", "new-sources", f"{rpm.config.name}-{rpm.version}-{rpm.release}.tar.gz"], cwd=dg.dg_path
        )
        mocked_cmd_gather_async.assert_called_with(["spectool", "--", str(dg.dg_path / "foo.spec")], cwd=dg.dg_path)
        mocked_copy.assert_any_call(Path(rpm.source_path) / "a.diff", dg.dg_path / "a.diff", follow_symlinks=False)
        mocked_copy.assert_any_call(Path(rpm.source_path) / "b/c.diff", dg.dg_path / "b/c.diff", follow_symlinks=False)
        rpm._run_modifications.assert_called_once_with(f'{rpm.source_path}/foo.spec', rpm.source_path)
        dg.commit.assert_called_once_with(
            f"Automatic commit of package [{rpm.config.name}] release [{rpm.version}-{rpm.release}].",
            commit_attributes={
                'version': '1.2.3',
                'release': '202104070000.test.p0.g3f17b42.assembly.tester',
                'io.openshift.build.commit.id': '3f17b42b8aa7d294c0d2b6f946af5fe488f3a722',
                'io.openshift.build.source-location': None,
            },
        )
        dg.push_async.assert_called_once()

    @mock.patch("artcommonlib.exectools.cmd_gather_async")
    async def test_build_success(self, mocked_cmd_gather_async: mock.Mock):
        source_sha = "3f17b42b8aa7d294c0d2b6f946af5fe488f3a722"
        distgit_sha = "4cd7f576ad005aadd3c25ea56c7986bc6a7e7340"
        runtime = self._make_runtime()
        runtime.hotfix = True
        rpm = self._make_rpm_meta(runtime, source_sha, distgit_sha)
        el8_target = "rhaos-4.4-rhel-8-golang-1.25"
        el7_target = "rhaos-4.4-rhel-7-candidate"
        rpm.targets = [el8_target, el7_target]
        rpm.assert_golang_versions = mock.MagicMock()
        dg = rpm.distgit_repo()
        builder = RPMBuilder(runtime, scratch=False, dry_run=False)
        builder._golang_required = mock.AsyncMock(return_value=True)
        builder._build_target_async = mock.AsyncMock(
            side_effect=lambda _, target: {
                el8_target: (10001, "https://brewweb.example.com/brew/taskinfo?taskID=10001"),
                el7_target: (10002, "https://brewweb.example.com/brew/taskinfo?taskID=10002"),
            }[target]
        )
        builder._watch_tasks_async = mock.AsyncMock(
            side_effect=lambda task_ids, _: {task_id: None for task_id in task_ids}
        )
        mocked_cmd_gather_async.return_value = (0, "some stdout", "some stderr")
        dg.resolve_specfile_async = mock.AsyncMock(
            return_value=(dg.dg_path / "foo.spec", ("foo", "1.2.3", "1"), source_sha)
        )
        koji_api = runtime.shared_koji_client_session.return_value.__enter__.return_value
        multicall = koji_api.multicall.return_value.__enter__.return_value
        multicall.listBuilds.side_effect = lambda taskID, completeBefore: {
            10001: mock.MagicMock(result=[{"nvr": "foo-1.2.3-1.el8"}]),
            10002: mock.MagicMock(result=[{"nvr": "foo-1.2.3-1.el7"}]),
        }[taskID]
        destination_tags = {el8_target: "rhaos-4.4-rhel-8-candidate", el7_target: el7_target}
        multicall.getBuildTarget.side_effect = lambda target, **_: mock.Mock(
            result={"dest_tag_name": destination_tags[target]}
        )

        actual = await builder.build(rpm)
        expected = (
            [10001, 10002],
            [
                "https://brewweb.example.com/brew/taskinfo?taskID=10001",
                "https://brewweb.example.com/brew/taskinfo?taskID=10002",
            ],
            ["foo-1.2.3-1.el8", "foo-1.2.3-1.el7"],
        )
        self.assertEqual(actual, expected)
        self.assertTrue(rpm.build_status)
        builder._golang_required.assert_called_once_with(rpm.specfile)
        rpm.assert_golang_versions.assert_called_once()
        builder._build_target_async.assert_any_call(rpm, el8_target)
        builder._build_target_async.assert_any_call(rpm, el7_target)
        self.assertEqual(
            multicall.getBuildTarget.call_args_list,
            [mock.call(el8_target, event=None, strict=True), mock.call(el7_target, event=None, strict=True)],
        )
        self.assertEqual(
            multicall.tagBuild.call_args_list,
            [
                mock.call("rhaos-4.4-rhel-8-hotfix", "foo-1.2.3-1.el8"),
                mock.call("rhaos-4.4-rhel-7-hotfix", "foo-1.2.3-1.el7"),
            ],
        )
        builder._watch_tasks_async.assert_called_once_with([10001, 10002], mock.ANY)
        mocked_cmd_gather_async.assert_any_call(
            ["brew", "download-logs", "--recurse", "-d", mock.ANY, "10001"], check=False
        )
        mocked_cmd_gather_async.assert_any_call(
            ["brew", "download-logs", "--recurse", "-d", mock.ANY, "10002"], check=False
        )

    async def test_build_recovers_embargo_status_from_release(self):
        for build_system, release, expected in (
            ("brew", "1.p0.g1234567", False),
            ("brew", "1.p1.g1234567", True),
            ("konflux", "1.p2.g1234567", False),
            ("konflux", "1.p3.g1234567", True),
            ("konflux", "1.g1234567", True),
        ):
            with self.subTest(build_system=build_system, release=release):
                runtime = self._make_runtime()
                rpm = self._make_rpm_meta(runtime, "a" * 40, "b" * 40)
                runtime.build_system = build_system
                rpm.private_fix = None
                rpm.set_nvr("1.2.3", release)
                rpm.targets = ["rhaos-4.4-rhel-8-candidate"]
                builder = RPMBuilder(runtime)
                builder._build_target_async = mock.AsyncMock(side_effect=RuntimeError("stop before submission"))

                with self.assertRaisesRegex(RuntimeError, "stop before submission"):
                    await builder.build(rpm)

                self.assertIs(rpm.private_fix, expected)

    @mock.patch("asyncio.sleep")
    @mock.patch("artcommonlib.exectools.cmd_gather_async")
    async def test_build_failure(self, mocked_cmd_gather_async: mock.Mock, mocked_sleep: mock.Mock):
        source_sha = "3f17b42b8aa7d294c0d2b6f946af5fe488f3a722"
        distgit_sha = "4cd7f576ad005aadd3c25ea56c7986bc6a7e7340"
        runtime = self._make_runtime()
        rpm = self._make_rpm_meta(runtime, source_sha, distgit_sha)
        rpm.assert_golang_versions = mock.MagicMock()
        dg = rpm.distgit_repo()
        builder = RPMBuilder(runtime, scratch=False, dry_run=False)
        builder._golang_required = mock.AsyncMock(return_value=True)
        builder._build_target_async = mock.AsyncMock(
            side_effect=lambda _, target: {
                "rhaos-4.4-rhel-8-candidate": (10001, "https://brewweb.example.com/brew/taskinfo?taskID=10001"),
                "rhaos-4.4-rhel-7-candidate": (10002, "https://brewweb.example.com/brew/taskinfo?taskID=10002"),
            }[target]
        )
        builder._watch_tasks_async = mock.AsyncMock(
            side_effect=lambda task_ids, _: {task_id: "Some error" for task_id in task_ids}
        )
        mocked_cmd_gather_async.return_value = (0, "some stdout", "some stderr")
        dg.resolve_specfile_async = mock.AsyncMock(
            return_value=(dg.dg_path / "foo.spec", ("foo", "1.2.3", "1"), source_sha)
        )

        with self.assertRaises(RetryException) as cm:
            await builder.build(rpm)

        expected = (
            [10001, 10002],
            [
                "https://brewweb.example.com/brew/taskinfo?taskID=10001",
                "https://brewweb.example.com/brew/taskinfo?taskID=10002",
            ],
        )
        self.assertEqual(cm.exception.args[1], expected)
        self.assertIn("Giving up after 3 failed attempt(s):", cm.exception.args[0])
        self.assertFalse(rpm.build_status)
        builder._golang_required.assert_called_once_with(rpm.specfile)
        rpm.assert_golang_versions.assert_called_once()
        builder._build_target_async.assert_any_call(rpm, "rhaos-4.4-rhel-8-candidate")
        builder._build_target_async.assert_any_call(rpm, "rhaos-4.4-rhel-7-candidate")
        builder._watch_tasks_async.assert_any_call([10001, 10002], mock.ANY)
        mocked_cmd_gather_async.assert_any_call(
            ["brew", "download-logs", "--recurse", "-d", mock.ANY, "10001"], check=False
        )
        mocked_cmd_gather_async.assert_any_call(
            ["brew", "download-logs", "--recurse", "-d", mock.ANY, "10002"], check=False
        )
        mocked_sleep.assert_called()

    @mock.patch("doozerlib.rpm_builder.exectools.cmd_gather_async")
    async def test_golang_required(self, mocked_cmd_gather_async: mock.Mock):
        mocked_cmd_gather_async.return_value = (
            0,
            """
git
python3-devel
        """,
            "",
        )
        builder = RPMBuilder(mock.Mock(), scratch=False, dry_run=False)
        actual = await builder._golang_required("./foo.spec")
        self.assertFalse(actual)

        mocked_cmd_gather_async.return_value = (
            0,
            """
git
python3-devel
golang-1.2.3
systemd-units
        """,
            "",
        )
        builder = RPMBuilder(mock.Mock(), scratch=False, dry_run=False)
        actual = await builder._golang_required("./foo.spec")
        self.assertTrue(actual)

    @mock.patch("aiofiles.open")
    async def test_populate_specfile_async(self, mocked_open: mock.Mock):
        source_sha = "3f17b42b8aa7d294c0d2b6f946af5fe488f3a722"
        distgit_sha = "4cd7f576ad005aadd3c25ea56c7986bc6a7e7340"
        runtime = self._make_runtime()
        rpm = self._make_rpm_meta(runtime, source_sha, distgit_sha)
        version = "1.2.3"
        release = "202104070000.yuxzhu_test.p0"
        rpm.set_nvr(version, release)
        rpm.get_jira_info = mock.MagicMock(return_value=("My Product", "My Component"))
        mocked_file = mocked_open.return_value.__aenter__.return_value
        mocked_file.readlines.return_value = """
%global os_git_vars OS_GIT_VERSION='' OS_GIT_COMMIT='' OS_GIT_MAJOR='' OS_GIT_MINOR='' OS_GIT_TREE_STATE=''
%global commit 0000000
Name:           foo
Version:        %{version}
Release:        %{release}%{dist}
Summary:        FOO binaries
License:        ASL 2.0

Source0:        https://example.com/foo/archive/%{commit}/%{name}-%{version}.tar.gz
%description
Some description

%prep
%setup -q
#...
%autosetup
%changelog
        """.splitlines()

        specfile_content = await RPMBuilder._populate_specfile_async(
            rpm, "foo-1.2.3.tar.gz", "https://example.com/foo/archive/commit/shasum"
        )

        self.assertIn("Version:        1.2.3\n", specfile_content)
        self.assertIn("Release:        202104070000.yuxzhu_test.p0%{?dist}\n", specfile_content)
        self.assertIn("Source0:        foo-1.2.3.tar.gz\n", specfile_content)
        self.assertIn("%description\n[Maintainer] project: My Product, component: My Component\n", specfile_content)
        self.assertIn("%setup -q -n foo-1.2.3\n", specfile_content)
        self.assertIn("%autosetup -n foo-1.2.3 -p1\n", specfile_content)
        self.assertIn("Version:        1.2.3\n", specfile_content)
        self.assertIn("AOS Automation Release Team <noreply@redhat.com>", specfile_content[17])

    @mock.patch("aiofiles.open")
    async def test_populate_specfile_async_go_compliance_shim(self, mocked_open: mock.Mock):
        """The go compliance shim is inlined into %build, with the context it needs baked in."""
        source_sha = "3f17b42b8aa7d294c0d2b6f946af5fe488f3a722"
        distgit_sha = "4cd7f576ad005aadd3c25ea56c7986bc6a7e7340"
        runtime = self._make_runtime()
        rpm = self._make_rpm_meta(runtime, source_sha, distgit_sha)
        rpm.set_nvr("1.2.3", "202104070000.yuxzhu_test.p0")
        rpm.get_jira_info = mock.MagicMock(return_value=("My Product", "My Component"))
        mocked_file = mocked_open.return_value.__aenter__.return_value
        mocked_file.readlines.return_value = """
Name:           foo
%build
make
%changelog
        """.splitlines()

        specfile_content = await RPMBuilder._populate_specfile_async(
            rpm,
            "foo-1.2.3.tar.gz",
            "https://example.com/foo/archive/commit/shasum",
            go_compliance_shim=True,
        )
        build_section = next(line for line in specfile_content if line.startswith("%build"))

        # The shim resolves the real compiler relative to its own location, so
        # it is only useful alongside the go.real symlink.
        self.assertIn("$GOSHIM_DIR/go.real", build_section)
        self.assertIn("LOG_PREFIX=", build_section)
        # Baked-in context. __doozer_group in particular is not decoration: the
        # shim reads it to decide whether the OCP group being built wants the Go
        # built-in FIPS module.
        self.assertIn("export __doozer_group=openshift-4.8\n", build_section)
        self.assertIn("export __doozer_key=foo\n", build_section)
        self.assertIn("export GO_COMPLIANCE_COVER=0\n", build_section)

    @mock.patch("aiofiles.open")
    async def test_populate_specfile_async_no_go_compliance_shim(self, mocked_open: mock.Mock):
        """Without the shim enabled, %build is left exactly as the upstream spec wrote it."""
        source_sha = "3f17b42b8aa7d294c0d2b6f946af5fe488f3a722"
        distgit_sha = "4cd7f576ad005aadd3c25ea56c7986bc6a7e7340"
        runtime = self._make_runtime()
        rpm = self._make_rpm_meta(runtime, source_sha, distgit_sha)
        rpm.set_nvr("1.2.3", "202104070000.yuxzhu_test.p0")
        rpm.get_jira_info = mock.MagicMock(return_value=("My Product", "My Component"))
        mocked_file = mocked_open.return_value.__aenter__.return_value
        mocked_file.readlines.return_value = """
Name:           foo
%build
make
%changelog
        """.splitlines()

        specfile_content = await RPMBuilder._populate_specfile_async(
            rpm, "foo-1.2.3.tar.gz", "https://example.com/foo/archive/commit/shasum"
        )

        self.assertNotIn("GOSHIM_DIR", "".join(specfile_content))

    @mock.patch("aiofiles.open")
    async def test_populate_specfile_async_autosetup_with_s_git(self, mocked_open: mock.Mock):
        """Test that %autosetup -S git option is preserved"""
        source_sha = "3f17b42b8aa7d294c0d2b6f946af5fe488f3a722"
        distgit_sha = "4cd7f576ad005aadd3c25ea56c7986bc6a7e7340"
        runtime = self._make_runtime()
        rpm = self._make_rpm_meta(runtime, source_sha, distgit_sha)
        version = "1.2.3"
        release = "202104070000.yuxzhu_test.p0"
        rpm.set_nvr(version, release)
        rpm.get_jira_info = mock.MagicMock(return_value=("My Product", "My Component"))
        mocked_file = mocked_open.return_value.__aenter__.return_value

        # Test case 1: %autosetup with -n and -S git
        mocked_file.readlines.return_value = """
Name:           foo
Version:        %{version}
Release:        %{release}%{dist}
%description
Some description
%prep
%autosetup -n %{service}-%{upstream_version} -S git
%changelog
        """.splitlines()

        specfile_content = await RPMBuilder._populate_specfile_async(
            rpm, "foo-1.2.3.tar.gz", "https://example.com/foo/archive/commit/shasum"
        )

        # Should preserve -S git and add -p1, replace -n
        self.assertIn("%autosetup -n foo-1.2.3 -S git -p1\n", specfile_content)

        # Test case 2: %autosetup with -S git but no -n
        mocked_file.readlines.return_value = """
Name:           foo
Version:        %{version}
Release:        %{release}%{dist}
%description
Some description
%prep
%autosetup -S git
%changelog
        """.splitlines()

        specfile_content = await RPMBuilder._populate_specfile_async(
            rpm, "foo-1.2.3.tar.gz", "https://example.com/foo/archive/commit/shasum"
        )

        # Should preserve -S git, add -n and -p1
        self.assertIn("%autosetup -n foo-1.2.3 -S git -p1\n", specfile_content)

        # Test case 3: %autosetup with -S git and -p2
        mocked_file.readlines.return_value = """
Name:           foo
Version:        %{version}
Release:        %{release}%{dist}
%description
Some description
%prep
%autosetup -n something -S git -p2
%changelog
        """.splitlines()

        specfile_content = await RPMBuilder._populate_specfile_async(
            rpm, "foo-1.2.3.tar.gz", "https://example.com/foo/archive/commit/shasum"
        )

        # Should preserve -S git and -p2, replace -n
        self.assertIn("%autosetup -n foo-1.2.3 -S git -p2\n", specfile_content)

        # Test case 4: %autosetup with other options
        mocked_file.readlines.return_value = """
Name:           foo
Version:        %{version}
Release:        %{release}%{dist}
%description
Some description
%prep
%autosetup -v -N
%changelog
        """.splitlines()

        specfile_content = await RPMBuilder._populate_specfile_async(
            rpm, "foo-1.2.3.tar.gz", "https://example.com/foo/archive/commit/shasum"
        )

        # Should preserve -v -N, add -n and -p1
        self.assertIn("%autosetup -n foo-1.2.3 -v -N -p1\n", specfile_content)

    @mock.patch("doozerlib.rpm_builder.exectools.cmd_gather_async")
    async def test_build_target_async(self, mocked_cmd_gather_async: mock.Mock):
        source_sha = "3f17b42b8aa7d294c0d2b6f946af5fe488f3a722"
        distgit_sha = "4cd7f576ad005aadd3c25ea56c7986bc6a7e7340"
        runtime = self._make_runtime()
        rpm = self._make_rpm_meta(runtime, source_sha, distgit_sha)
        dg = rpm.distgit_repo()
        mocked_cmd_gather_async.return_value = (
            0,
            """
Created task: 123456
Task info: https://brewweb.example.com/brew/taskinfo?taskID=123456
        """,
            "",
        )

        # call with scratch=False
        builder = RPMBuilder(mock.Mock(), scratch=False, dry_run=False)
        expected = (123456, "https://brewweb.example.com/brew/taskinfo?taskID=123456")
        actual = await builder._build_target_async(rpm, "my-target")

        self.assertEqual(actual, expected)
        mocked_cmd_gather_async.assert_called_once_with(
            ["rhpkg", "build", "--nowait", "--target", "my-target"], cwd=dg.dg_path
        )

        # call with scratch=True
        builder = RPMBuilder(mock.Mock(), scratch=True, dry_run=False)
        mocked_cmd_gather_async.reset_mock()
        actual = await builder._build_target_async(rpm, "my-target2")

        self.assertEqual(actual, expected)
        mocked_cmd_gather_async.assert_called_once_with(
            ["rhpkg", "build", "--nowait", "--target", "my-target2", "--skip-tag"], cwd=dg.dg_path
        )

    @mock.patch("doozerlib.rpm_builder.brew.watch_tasks")
    async def test_watch_tasks_async(self, mocked_watch_tasks: mock.Mock):
        task_ids = [10001, 10002]
        mocked_watch_tasks.return_value = {task: None for task in task_ids}

        builder = RPMBuilder(mock.Mock(), scratch=True, dry_run=False)
        actual = await builder._watch_tasks_async(task_ids, mock.Mock())

        self.assertEqual(actual, {task: None for task in task_ids})
        mocked_watch_tasks.assert_called_once_with(mock.ANY, mock.ANY, task_ids, mock.ANY)

    def test_escape_for_rpm_specfile(self):
        """Test that % characters are properly escaped for RPM specfiles."""
        # Single % should be escaped to %%
        self.assertEqual(RPMBuilder._escape_for_rpm_specfile("test%var"), "test%%var")

        # Multiple % should all be escaped
        self.assertEqual(RPMBuilder._escape_for_rpm_specfile("a%b%c"), "a%%b%%c")

        # Percent at start and end
        self.assertEqual(RPMBuilder._escape_for_rpm_specfile("%test%"), "%%test%%")

        # No % should remain unchanged
        self.assertEqual(RPMBuilder._escape_for_rpm_specfile("no percent here"), "no percent here")

        # Already escaped %% should become %%%%
        self.assertEqual(RPMBuilder._escape_for_rpm_specfile("%%already"), "%%%%already")

        # Shell syntax with % should be escaped
        self.assertEqual(
            RPMBuilder._escape_for_rpm_specfile("if [[ %(var) == 1 ]]; then"), "if [[ %%(var) == 1 ]]; then"
        )

        # Backslashes are left unescaped; they are correctly interpreted by bash
        self.assertEqual(RPMBuilder._escape_for_rpm_specfile("line1\\\nline2"), "line1\\\nline2")

        # Combined: % should be escaped but \ should not
        self.assertEqual(RPMBuilder._escape_for_rpm_specfile("var%name\\\nnext"), "var%%name\\\nnext")


class TestOverlayPublicSourceVisibility(IsolatedAsyncioTestCase):
    async def test_public_source_preserves_an_explicit_private_rpm_selection(self):
        from types import SimpleNamespace

        from artcommonlib.assembly import AssemblyTypes

        for forced in (True, False):
            with self.subTest(forced=forced):
                rt = SimpleNamespace(
                    assembly_type=AssemblyTypes.STREAM,
                    assembly='stream',
                    group='openshift-4.14',
                    build_system='konflux',
                    group_config=Model(
                        {
                            'name': 'openshift-4.14',
                            'overlay_assemblies': {'public_source_enabled': True},
                            'public_upstreams': ['configured'],
                        }
                    ),
                    source_resolver=SimpleNamespace(
                        resolve_source=lambda rpm: SimpleNamespace(is_fork_build=False, source_origin='public')
                    ),
                )
                rpm = SimpleNamespace(
                    private_fix=forced,
                    pre_init_sha='a' * 40,
                    logger=mock.Mock(),
                    clone_source=lambda: None,
                    distgit_repo=lambda **kw: SimpleNamespace(sha=None, distgit_dir='/tmp/no-rpm-review-output'),
                    set_nvr=mock.Mock(side_effect=RuntimeError('stop before file writes')),
                )
                with mock.patch('doozerlib.rpm_builder.exectools.cmd_assert_async', mock.AsyncMock()):
                    with self.assertRaisesRegex(RuntimeError, 'stop before file writes'):
                        await RPMBuilder(rt).rebase(rpm, '1.0', '1.p?')
                release = rpm.set_nvr.call_args.args[1]
                self.assertIn('.p3.' if forced else '.p2.', release)
