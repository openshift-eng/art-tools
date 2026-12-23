import logging
import pathlib
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from artcommonlib.arch_util import brew_arch_for_go_arch, go_arch_for_brew_arch
from artcommonlib.build_priority import BuildPriorityPolicy
from artcommonlib.model import Model
from artcommonlib.oc_image_info import oc_image_info__cached__lru, oc_image_info__cached_async__lru
from doozerlib import util
from semver import VersionInfo


class TestUtil(unittest.TestCase):
    def setUp(self):
        """Clear LRU caches before each test to ensure test isolation."""
        oc_image_info__cached__lru.cache_clear()
        oc_image_info__cached_async__lru.cache_clear()

    def test_isolate_nightly_name_components(self):
        self.assertEqual(
            util.isolate_nightly_name_components('4.1.0-0.nightly-2019-11-08-213727'), ('4.1', 'x86_64', False)
        )
        self.assertEqual(
            util.isolate_nightly_name_components('4.1.0-0.nightly-priv-2019-11-08-213727'), ('4.1', 'x86_64', True)
        )
        self.assertEqual(
            util.isolate_nightly_name_components('4.1.0-0.nightly-s390x-2019-11-08-213727'), ('4.1', 's390x', False)
        )
        self.assertEqual(
            util.isolate_nightly_name_components('4.9.0-0.nightly-arm64-priv-2021-06-08-213727'),
            ('4.9', 'aarch64', True),
        )

    def test_extract_version_fields(self):
        self.assertEqual(util.extract_version_fields('1.2.3'), [1, 2, 3])
        self.assertEqual(util.extract_version_fields('1.2'), [1, 2])
        self.assertEqual(util.extract_version_fields('v1.2.3'), [1, 2, 3])
        self.assertEqual(util.extract_version_fields('v1.2'), [1, 2])
        self.assertRaises(IOError, util.extract_version_fields, 'v1.2', 3)
        self.assertRaises(IOError, util.extract_version_fields, '1.2', 3)

    def test_bogus_arch_xlate(self):
        with self.assertRaises(Exception):
            go_arch_for_brew_arch("bogus")
        with self.assertRaises(Exception):
            brew_arch_for_go_arch("bogus")

    def test_get_release_name_for_assembly(self):
        releases_config = Model(
            {
                "releases": {
                    "4.12.99": {
                        "assembly": {
                            "type": "standard",
                            "basis": {
                                "assembly": "4.12.98",
                            },
                        },
                    },
                    "4.12.98": {
                        "assembly": {
                            "type": "standard",
                            "basis": {
                                "event": 12345,
                            },
                        },
                    },
                    "art0000": {
                        "assembly": {
                            "type": "custom",
                            "basis": {
                                "assembly": "4.12.99",
                            },
                        },
                    },
                    "art0001": {
                        "assembly": {
                            "type": "custom",
                            "basis": {
                                "assembly": "art0000",
                            },
                        },
                    },
                    "art0002": {
                        "assembly": {
                            "type": "custom",
                            "basis": {
                                "assembly": "art0001",
                                "patch_version": 23,
                            },
                        },
                    },
                    "art0003": {
                        "assembly": {
                            "type": "custom",
                            "basis": {
                                "assembly": "art0002",
                            },
                        },
                    },
                },
            }
        )

        actual = util.get_release_name_for_assembly("openshift-4.12", releases_config, "4.12.99")
        expected = "4.12.99"
        self.assertEqual(actual, expected)

        actual = util.get_release_name_for_assembly("openshift-4.12", releases_config, "4.12.98")
        expected = "4.12.98"
        self.assertEqual(actual, expected)

        actual = util.get_release_name_for_assembly("openshift-4.12", releases_config, "art0000")
        expected = "4.12.99+assembly.art0000"
        self.assertEqual(actual, expected)

        actual = util.get_release_name_for_assembly("openshift-4.12", releases_config, "art0001")
        expected = "4.12.99+assembly.art0001"
        self.assertEqual(actual, expected)

        actual = util.get_release_name_for_assembly("openshift-4.12", releases_config, "art0002")
        expected = "4.12.23+assembly.art0002"
        self.assertEqual(actual, expected)

        actual = util.get_release_name_for_assembly("openshift-4.12", releases_config, "art0003")
        expected = "4.12.23+assembly.art0003"
        self.assertEqual(actual, expected)

        # CVO's rollback guard must not see a hotfix as older than its GA basis.
        hotfix = util.get_release_name_for_assembly("openshift-4.12", releases_config, "art0000")
        self.assertEqual(VersionInfo.parse(hotfix).compare('4.12.99'), 0)
        self.assertLess(VersionInfo.parse(hotfix), VersionInfo.parse('4.12.100'))

    def test_non_hotfix_release_names_unchanged(self):
        releases_config = Model(
            {
                'releases': {
                    'stream': {'assembly': {'type': 'stream'}},
                    'rc.0': {'assembly': {'type': 'candidate'}},
                    'ec.0': {'assembly': {'type': 'preview'}},
                    'timestamp': {
                        'assembly': {
                            'type': 'custom',
                            'basis': {'time': '2026-12-03T00:00:00Z', 'patch_version': 1},
                        }
                    },
                    'from-stream': {
                        'assembly': {
                            'type': 'custom',
                            'basis': {'assembly': 'stream', 'patch_version': 1},
                        }
                    },
                    'from-rc': {
                        'assembly': {
                            'type': 'custom',
                            'basis': {'assembly': 'rc.0', 'patch_version': 0},
                        }
                    },
                }
            }
        )
        for name, expected in [
            ('rc.0', '5.0.0-rc.0'),
            ('ec.0', '5.0.0-ec.0'),
            ('timestamp', '5.0.1-assembly.timestamp'),
            ('from-stream', '5.0.1-assembly.from-stream'),
            ('from-rc', '5.0.0-assembly.from-rc'),
        ]:
            with self.subTest(assembly=name):
                self.assertEqual(util.get_release_name_for_assembly('openshift-5.0', releases_config, name), expected)

    @patch("artcommonlib.exectools.cmd_gather")
    def test_oc_image_info_show_multiarch(self, gather_mock):
        gather_mock.return_value = (0, '{}', '')
        util.oc_image_info_show_multiarch('pullspec')
        gather_mock.assert_called_with(['oc', 'image', 'info', '-o', 'json', '--show-multiarch', 'pullspec'])

    @patch("artcommonlib.exectools.cmd_gather")
    def test_oc_image_info_show_multiarch_caching(self, gather_mock):
        gather_mock.return_value = (0, '{}', '')
        util.oc_image_info_show_multiarch('pullspec')
        gather_mock.assert_called_with(['oc', 'image', 'info', '-o', 'json', '--show-multiarch', 'pullspec'])

    @patch("artcommonlib.exectools.cmd_gather")
    def test_oc_image_info_for_arch(self, gather_mock):
        gather_mock.return_value = (0, '{}', '')
        util.oc_image_info_for_arch('pullspec')
        gather_mock.assert_called_with(['oc', 'image', 'info', '-o', 'json', '--filter-by-os=amd64', 'pullspec'])

    @patch("artcommonlib.exectools.cmd_gather")
    def test_oc_image_info_for_arch_with_custom_arch(self, gather_mock):
        gather_mock.return_value = (0, '{}', '')
        util.oc_image_info_for_arch('pullspec', go_arch='arm64')
        gather_mock.assert_called_with(['oc', 'image', 'info', '-o', 'json', '--filter-by-os=arm64', 'pullspec'])

    @patch("artcommonlib.exectools.cmd_gather")
    def test_oc_image_info_for_arch_with_registry_config(self, gather_mock):
        gather_mock.return_value = (0, '{}', '')
        util.oc_image_info_for_arch('pullspec', registry_config='/path/to/config.json')
        gather_mock.assert_called_with(
            [
                'oc',
                'image',
                'info',
                '-o',
                'json',
                '--filter-by-os=amd64',
                '--registry-config=/path/to/config.json',
                'pullspec',
            ]
        )

    @patch("artcommonlib.exectools.cmd_gather")
    def test_oc_image_info_for_arch_returns_dict(self, gather_mock):
        gather_mock.return_value = (0, '{"name": "test"}', '')
        result = util.oc_image_info_for_arch('pullspec')
        self.assertIsInstance(result, dict)
        self.assertEqual(result['name'], 'test')

    @patch("artcommonlib.exectools.cmd_gather")
    def test_oc_image_info_for_arch_raises_on_list(self, gather_mock):
        # This should not happen with --filter-by-os, but test the assertion
        gather_mock.return_value = (0, '[{"name": "test"}]', '')
        with self.assertRaises(AssertionError):
            util.oc_image_info_for_arch('pullspec')

    @patch("artcommonlib.exectools.cmd_gather")
    def test_oc_image_info_for_arch_caching(self, gather_mock):
        gather_mock.return_value = (0, '{}', '')
        util.oc_image_info_for_arch('pullspec')
        gather_mock.assert_called_with(['oc', 'image', 'info', '-o', 'json', '--filter-by-os=amd64', 'pullspec'])

    @patch("artcommonlib.util.oc_image_info")
    def test_oc_image_info_for_arch_strict_false_manifest_unknown(self, oc_image_info_mock):
        # When strict=False and manifest unknown, should return None
        oc_image_info_mock.return_value = None
        result = util.oc_image_info_for_arch('pullspec', strict=False)
        self.assertIsNone(result)
        oc_image_info_mock.assert_called_once_with(
            'pullspec', '--filter-by-os=amd64', registry_config=None, strict=False
        )

    @patch("artcommonlib.util.oc_image_info")
    def test_oc_image_info_for_arch_strict_false_other_error(self, oc_image_info_mock):
        # When strict=False but other error, should raise
        oc_image_info_mock.side_effect = IOError("oc image info failed (rc=1): error: network timeout")
        with self.assertRaises(IOError):
            util.oc_image_info_for_arch('pullspec', strict=False)

    @patch("artcommonlib.util.oc_image_info")
    def test_oc_image_info_for_arch_strict_true_manifest_unknown(self, oc_image_info_mock):
        # When strict=True and manifest unknown, should raise
        oc_image_info_mock.side_effect = IOError(
            "oc image info failed (rc=1): error: manifest unknown: manifest unknown"
        )
        with self.assertRaises(IOError):
            util.oc_image_info_for_arch('pullspec', strict=True)


class TestIsPackageMain(unittest.TestCase):
    """Tests for ``_is_package_main``."""

    def _write(self, dir_path: pathlib.Path, name: str, content: str) -> pathlib.Path:
        p = dir_path / name
        p.write_text(content, encoding='utf-8')
        return p

    def test_simple_package_main(self):
        with tempfile.TemporaryDirectory() as td:
            f = self._write(pathlib.Path(td), 'main.go', 'package main\n\nfunc main() {}\n')
            self.assertTrue(util._is_package_main(f))

    def test_package_not_main(self):
        with tempfile.TemporaryDirectory() as td:
            f = self._write(pathlib.Path(td), 'lib.go', 'package mylib\n')
            self.assertFalse(util._is_package_main(f))

    def test_go_build_ignore(self):
        with tempfile.TemporaryDirectory() as td:
            content = '//go:build ignore\n\npackage main\n\nfunc main() {}\n'
            f = self._write(pathlib.Path(td), 'ignored.go', content)
            self.assertFalse(util._is_package_main(f))

    def test_plus_build_ignore(self):
        with tempfile.TemporaryDirectory() as td:
            content = '// +build ignore\n\npackage main\n\nfunc main() {}\n'
            f = self._write(pathlib.Path(td), 'ignored.go', content)
            self.assertFalse(util._is_package_main(f))

    def test_build_constraint_not_ignore(self):
        """A non-ignore build constraint should NOT prevent detection."""
        with tempfile.TemporaryDirectory() as td:
            content = '//go:build linux\n\npackage main\n\nfunc main() {}\n'
            f = self._write(pathlib.Path(td), 'linux_main.go', content)
            self.assertTrue(util._is_package_main(f))

    def test_nonexistent_file(self):
        self.assertFalse(util._is_package_main(pathlib.Path('/nonexistent/file.go')))


class TestGetEffectivePackage(unittest.TestCase):
    """Tests for ``_get_effective_package``."""

    def _write(self, dir_path: pathlib.Path, name: str, content: str) -> pathlib.Path:
        p = dir_path / name
        p.write_text(content, encoding='utf-8')
        return p

    def test_returns_package_name(self):
        with tempfile.TemporaryDirectory() as td:
            f = self._write(pathlib.Path(td), 'lib.go', 'package plugins\n')
            self.assertEqual(util._get_effective_package(f), 'plugins')

    def test_returns_main(self):
        with tempfile.TemporaryDirectory() as td:
            f = self._write(pathlib.Path(td), 'main.go', 'package main\n')
            self.assertEqual(util._get_effective_package(f), 'main')

    def test_returns_none_for_build_ignore(self):
        with tempfile.TemporaryDirectory() as td:
            content = '//go:build ignore\n\npackage main\n'
            f = self._write(pathlib.Path(td), 'ignored.go', content)
            self.assertIsNone(util._get_effective_package(f))

    def test_returns_none_for_unreadable(self):
        self.assertIsNone(util._get_effective_package(pathlib.Path('/nonexistent/file.go')))


class TestFindGoMainPackages(unittest.TestCase):
    """Tests for ``find_go_main_packages``."""

    @staticmethod
    def _root(td: str) -> pathlib.Path:
        """Match find_go_main_packages(), which resolves *root_path* (needed on macOS /private/var)."""
        return pathlib.Path(td).resolve()

    def _write(self, dir_path: pathlib.Path, name: str, content: str) -> pathlib.Path:
        dir_path.mkdir(parents=True, exist_ok=True)
        p = dir_path / name
        p.write_text(content, encoding='utf-8')
        return p

    def test_finds_simple_main_package(self):
        with tempfile.TemporaryDirectory() as td:
            root = self._root(td)
            cmd_dir = root / 'cmd' / 'myapp'
            self._write(cmd_dir, 'main.go', 'package main\n\nfunc main() {}\n')
            result = util.find_go_main_packages(root)
            self.assertEqual(result, [cmd_dir])

    def test_skips_vendor_dirs(self):
        with tempfile.TemporaryDirectory() as td:
            root = self._root(td)
            self._write(root / 'vendor' / 'pkg', 'main.go', 'package main\n')
            result = util.find_go_main_packages(root)
            self.assertEqual(result, [])

    def test_skips_test_files(self):
        with tempfile.TemporaryDirectory() as td:
            root = self._root(td)
            # Directory with only a test file declaring package main
            self._write(root / 'pkg', 'main_test.go', 'package main\n')
            result = util.find_go_main_packages(root)
            self.assertEqual(result, [])

    def test_skips_build_ignored_main(self):
        """A directory with only ``//go:build ignore`` main files should be skipped."""
        with tempfile.TemporaryDirectory() as td:
            root = self._root(td)
            plugins_dir = root / 'plugins'
            self._write(plugins_dir, 'example.go', '//go:build ignore\n\npackage main\n\nfunc main() {}\n')
            self._write(plugins_dir, 'minimum.go', 'package plugins\n')
            result = util.find_go_main_packages(root)
            self.assertEqual(result, [])

    def test_skips_mixed_package_directory(self):
        """A directory with both ``package main`` and another package (e.g.
        due to a build-constrained file that wasn't caught by the ignore
        check) should be skipped.
        """
        with tempfile.TemporaryDirectory() as td:
            root = self._root(td)
            mixed_dir = root / 'mixed'
            self._write(mixed_dir, 'main.go', 'package main\n\nfunc main() {}\n')
            self._write(mixed_dir, 'lib.go', 'package mixed\n')
            result = util.find_go_main_packages(root)
            self.assertEqual(result, [])

    def test_prometheus_plugins_scenario(self):
        """Reproduce the exact prometheus/plugins failure scenario:
        plugins/minimum.go is ``package plugins`` and there is a
        ``//go:build ignore`` file with ``package main``.
        """
        with tempfile.TemporaryDirectory() as td:
            root = self._root(td)
            plugins_dir = root / 'plugins'
            self._write(plugins_dir, 'minimum.go', 'package plugins\n\nvar _ = 1\n')
            self._write(
                plugins_dir,
                'example_plugin.go',
                '// +build ignore\n\npackage main\n\nimport _ "github.com/prometheus/prometheus/plugins"\n\nfunc main() {}\n',
            )
            # Also add a real main package elsewhere
            cmd_dir = root / 'cmd' / 'prometheus'
            self._write(
                cmd_dir,
                'main.go',
                'package main\n\nimport _ "github.com/prometheus/prometheus/plugins"\n\nfunc main() {}\n',
            )

            result = util.find_go_main_packages(root)
            # plugins/ should NOT be in the result; cmd/prometheus/ should be
            self.assertIn(cmd_dir, result)
            self.assertNotIn(plugins_dir, result)

    def test_multiple_main_packages(self):
        with tempfile.TemporaryDirectory() as td:
            root = self._root(td)
            cmd1 = root / 'cmd' / 'app1'
            cmd2 = root / 'cmd' / 'app2'
            self._write(cmd1, 'main.go', 'package main\n\nfunc main() {}\n')
            self._write(cmd2, 'main.go', 'package main\n\nfunc main() {}\n')
            result = util.find_go_main_packages(root)
            self.assertEqual(result, sorted([cmd1, cmd2]))

    def test_skips_sub_modules_with_own_go_mod(self):
        """Directories with their own ``go.mod`` are separate Go modules
        (e.g. staging/ deps via replace directives) and must be skipped so
        that ``go mod vendor`` does not copy injected files into vendor/.
        """
        with tempfile.TemporaryDirectory() as td:
            root = self._root(td)
            # Root module
            self._write(root, 'go.mod', 'module example.com/myproject\n')
            root_cmd = root / 'cmd' / 'myapp'
            self._write(root_cmd, 'main.go', 'package main\n\nfunc main() {}\n')
            # Sub-module in staging/ (like operator-framework-olm)
            staging = root / 'staging' / 'subproject'
            self._write(staging, 'go.mod', 'module example.com/subproject\n')
            staging_cmd = staging / 'cmd' / 'subcmd'
            self._write(staging_cmd, 'main.go', 'package main\n\nfunc main() {}\n')

            result = util.find_go_main_packages(root)
            self.assertIn(root_cmd, result)
            self.assertNotIn(staging_cmd, result)

    def test_operator_framework_olm_scenario(self):
        """Reproduce the operator-framework-olm failure: staging/ contains
        separate Go modules referenced via replace directives.  Injecting
        into them causes ``go mod vendor`` to copy coverage_server.go into
        vendor/.
        """
        with tempfile.TemporaryDirectory() as td:
            root = self._root(td)
            self._write(root, 'go.mod', 'module example.com/olm\n')
            # Root cmd directories
            cmd_a = root / 'cmd' / 'collect-profiles'
            self._write(cmd_a, 'main.go', 'package main\n\nfunc main() {}\n')
            # Staging sub-modules
            for submod in ['operator-lifecycle-manager', 'operator-registry']:
                staging_mod = root / 'staging' / submod
                self._write(staging_mod, 'go.mod', f'module github.com/operator-framework/{submod}\n')
                for cmd_name in ['catalog', 'opm']:
                    cmd_dir = staging_mod / 'cmd' / cmd_name
                    self._write(cmd_dir, 'main.go', 'package main\n\nfunc main() {}\n')

            result = util.find_go_main_packages(root)
            self.assertEqual(result, [cmd_a])  # Only root cmd, no staging


class TestInjectCoverageServer(unittest.TestCase):
    """Tests for ``inject_coverage_server``."""

    def _write(self, dir_path: pathlib.Path, name: str, content: str) -> pathlib.Path:
        dir_path.mkdir(parents=True, exist_ok=True)
        p = dir_path / name
        p.write_text(content, encoding='utf-8')
        return p

    def test_injects_into_main_packages(self):
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            cmd_dir = root / 'cmd' / 'myapp'
            self._write(cmd_dir, 'main.go', 'package main\n\nfunc main() {}\n')

            logger = logging.getLogger('test')
            util.inject_coverage_server(root, logger)

            self.assertTrue((cmd_dir / 'coverage_server.go').exists())

    def test_does_not_inject_into_mixed_package(self):
        """Ensure coverage_server.go is NOT injected into directories that
        have conflicting package names (the prometheus/plugins scenario).
        """
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            plugins_dir = root / 'plugins'
            self._write(plugins_dir, 'minimum.go', 'package plugins\n')
            self._write(plugins_dir, 'example.go', '//go:build ignore\n\npackage main\n\nfunc main() {}\n')

            logger = logging.getLogger('test')
            util.inject_coverage_server(root, logger)

            self.assertFalse((plugins_dir / 'coverage_server.go').exists())


class TestInjectCoverageProducer(unittest.TestCase):
    """Tests for ``inject_coverage_producer``."""

    def _write(self, dir_path: pathlib.Path, name: str, content: str) -> pathlib.Path:
        dir_path.mkdir(parents=True, exist_ok=True)
        p = dir_path / name
        p.write_text(content, encoding='utf-8')
        return p

    def test_injects_into_cmd_kubelet(self):
        """Producer should be injected into cmd/kubelet/ when it exists and
        is a package main directory.
        """
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            kubelet_dir = root / 'cmd' / 'kubelet'
            self._write(kubelet_dir, 'kubelet.go', 'package main\n\nfunc main() {}\n')

            logger = logging.getLogger('test')
            util.inject_coverage_producer(root, logger)

            self.assertTrue((kubelet_dir / 'coverage_producer.go').exists())

    def test_does_not_inject_without_cmd_kubelet(self):
        """Producer should NOT be injected when there is no cmd/kubelet/ dir."""
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            other_dir = root / 'cmd' / 'kube-apiserver'
            self._write(other_dir, 'main.go', 'package main\n\nfunc main() {}\n')

            logger = logging.getLogger('test')
            util.inject_coverage_producer(root, logger)

            self.assertFalse((other_dir / 'coverage_producer.go').exists())

    def test_does_not_inject_if_kubelet_not_package_main(self):
        """If cmd/kubelet/ exists but is not package main, skip injection."""
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            kubelet_dir = root / 'cmd' / 'kubelet'
            self._write(kubelet_dir, 'lib.go', 'package kubelet\n')

            logger = logging.getLogger('test')
            util.inject_coverage_producer(root, logger)

            self.assertFalse((kubelet_dir / 'coverage_producer.go').exists())

    def test_injects_alongside_coverage_server(self):
        """Both server and producer should coexist in cmd/kubelet/."""
        with tempfile.TemporaryDirectory() as td:
            root = pathlib.Path(td)
            kubelet_dir = root / 'cmd' / 'kubelet'
            self._write(kubelet_dir, 'kubelet.go', 'package main\n\nfunc main() {}\n')
            # Also create another cmd to verify server is injected everywhere
            other_dir = root / 'cmd' / 'kube-apiserver'
            self._write(other_dir, 'main.go', 'package main\n\nfunc main() {}\n')

            logger = logging.getLogger('test')
            util.inject_coverage_server(root, logger)
            util.inject_coverage_producer(root, logger)

            # Both files in kubelet dir
            self.assertTrue((kubelet_dir / 'coverage_server.go').exists())
            self.assertTrue((kubelet_dir / 'coverage_producer.go').exists())
            # Only server in other dir
            self.assertTrue((other_dir / 'coverage_server.go').exists())
            self.assertFalse((other_dir / 'coverage_producer.go').exists())


class TestGetKonfluxBuildPriority(unittest.TestCase):
    is_leaf = []
    is_parent = [MagicMock()]

    def _make_metadata(
        self, children, phase="release", image_config_priority=None, group_config_priority=None, product="ocp"
    ):
        metadata = MagicMock()
        metadata.distgit_key = "test-image"
        metadata.runtime.product = product
        metadata.children = children
        metadata.config.konflux.get.return_value = image_config_priority
        metadata.runtime.group_config.konflux.get.return_value = group_config_priority
        metadata.runtime.group_config.software_lifecycle.phase = phase
        return metadata

    def test_lifecycle_and_dependency_priorities(self):
        cases = [
            # (group, phase, children, expected, description)
            ("openshift-4.19", "release", self.is_leaf, "5", "leaf release"),
            ("openshift-4.19", "release", self.is_parent, "4", "parent release"),
            ("openshift-4.12", "extended-support", self.is_leaf, "6", "leaf extended support"),
            ("openshift-4.12", "extended-support", self.is_parent, "6", "parent extended support"),
            ("openshift-4.19", "pre-release", self.is_leaf, "4", "leaf pre-release"),
            ("openshift-4.19", "pre-release", self.is_parent, "3", "parent pre-release"),
            ("openshift-4.19", "signing", self.is_leaf, "4", "leaf signing"),
            ("openshift-4.19", "signing", self.is_parent, "3", "parent signing"),
            ("oadp-1.5", "release", self.is_leaf, "6", "leaf non-openshift"),
            ("oadp-1.5", "release", self.is_parent, "5", "parent non-openshift"),
        ]
        for group, phase, children, expected, desc in cases:
            with self.subTest(desc):
                metadata = self._make_metadata(children=children, phase=phase)
                self.assertEqual(util.get_konflux_build_priority(metadata, group), expected)

    def test_extended_support_spellings_share_priority(self):
        for phase in ("extended-support", "extended_support", "EXTENDED-SUPPORT", "EXTENDED_SUPPORT"):
            for children in (self.is_leaf, self.is_parent):
                with self.subTest(phase=phase, parent=bool(children)):
                    metadata = self._make_metadata(children=children, phase=phase)
                    self.assertEqual(util.get_konflux_build_priority(metadata, "openshift-4.18"), "6")

    def test_all_extended_support_images_rank_below_release_images(self):
        for minor in range(12, 24):
            group = f"openshift-4.{minor}"
            for release_children in (self.is_leaf, self.is_parent):
                release = self._make_metadata(children=release_children)
                release_priority = int(util.get_konflux_build_priority(release, group))
                for extended_children in (self.is_leaf, self.is_parent):
                    with self.subTest(group=group, release=bool(release_children), extended=bool(extended_children)):
                        extended = self._make_metadata(children=extended_children, phase="extended-support")
                        self.assertGreater(int(util.get_konflux_build_priority(extended, group)), release_priority)

    def test_other_products_and_phases_retain_dependency_defaults(self):
        for group, product in (("oadp-1.5", "oadp"), ("okd-5.0", "okd"), ("openshift-4.18", "okd")):
            for phase in ("release", "extended-support", "extended_support", "eol", "unknown", None):
                for children, expected in ((self.is_leaf, "6"), (self.is_parent, "5")):
                    with self.subTest(group=group, product=product, phase=phase, parent=bool(children)):
                        metadata = self._make_metadata(children=children, phase=phase, product=product)
                        self.assertEqual(util.get_konflux_build_priority(metadata, group), expected)
        for phase in ("eol", "unknown", None):
            for children, expected in ((self.is_leaf, "6"), (self.is_parent, "5")):
                metadata = self._make_metadata(children=children, phase=phase)
                self.assertEqual(util.get_konflux_build_priority(metadata, "openshift-4.18"), expected)

    def test_overrides_still_precede_lifecycle_defaults(self):
        for phase in ("pre-release", "signing", "release", "extended-support", "extended_support"):
            for children in (self.is_leaf, self.is_parent):
                metadata = self._make_metadata(
                    children=children, phase=phase, image_config_priority=4, group_config_priority=5
                )
                policy = BuildPriorityPolicy(enabled=True, default_priority=6)
                with self.subTest(phase=phase, parent=bool(children)):
                    self.assertEqual(util.get_konflux_build_priority(metadata, "openshift-4.18", policy), "6")
                    policy.enabled = False
                    self.assertEqual(util.get_konflux_build_priority(metadata, "openshift-4.18", policy), "4")
                    metadata.config.konflux.get.return_value = None
                    self.assertEqual(util.get_konflux_build_priority(metadata, "openshift-4.18", policy), "5")

    def test_explicit_overrides_ignore_parent_status(self):
        cases = [
            # (override_type, override_value, expected)
            ("image_config", 7, "6"),
            ("group_config", 8, "6"),
        ]
        for override_type, value, expected in cases:
            with self.subTest(f"{override_type}={value} on parent"):
                kwargs = {f"{override_type}_priority": value}
                metadata = self._make_metadata(children=self.is_parent, **kwargs)
                self.assertEqual(util.get_konflux_build_priority(metadata, "openshift-4.19"), expected)

    def test_golang_group_overrides_parent_status(self):
        for children in (self.is_leaf, self.is_parent):
            metadata = self._make_metadata(children=children)
            self.assertEqual(util.get_konflux_build_priority(metadata, "golang-1.22"), "3")

    def test_golang_builders_bypass_enabled_and_disabled_policies(self):
        for enabled in (True, False):
            policy = BuildPriorityPolicy.model_validate(
                {
                    'enabled': enabled,
                    'rules': [{'product': 'ocp', 'priority': 4}],
                    'default_priority': 10,
                }
            )
            for children in (self.is_leaf, self.is_parent):
                with self.subTest(enabled=enabled, parent=bool(children)):
                    metadata = self._make_metadata(children=children)
                    metadata.runtime.product = 'ocp'
                    self.assertEqual(util.get_konflux_build_priority(metadata, 'golang-1.26', policy), '3')

    def test_enabled_policy_overrides_image_and_group_priorities(self):
        metadata = self._make_metadata(children=self.is_parent, image_config_priority=7, group_config_priority=8)
        metadata.runtime.product = 'ocp'
        policy = BuildPriorityPolicy.model_validate(
            {
                'enabled': True,
                'rules': [{'product': 'ocp', 'versions': ['4.20'], 'priority': 2}],
            }
        )
        self.assertEqual(util.get_konflux_build_priority(metadata, 'openshift-4.20', policy), '3')
        policy.enabled = False
        self.assertEqual(util.get_konflux_build_priority(metadata, 'openshift-4.20', policy), '6')
        metadata.config.konflux.get.return_value = None
        self.assertEqual(util.get_konflux_build_priority(metadata, 'openshift-4.20', policy), '6')

    def test_okd_policy_overrides_group_priority_when_enabled(self):
        metadata = self._make_metadata(children=self.is_leaf, group_config_priority=8)
        metadata.runtime.product = 'okd'
        policy = BuildPriorityPolicy.model_validate(
            {
                'enabled': True,
                'rules': [
                    {'product': 'ocp', 'versions': ['5.0'], 'priority': 2},
                    {'product': 'okd', 'priority': 9},
                ],
                'default_priority': 3,
            }
        )

        self.assertEqual(util.get_konflux_build_priority(metadata, 'okd-5.0', policy), '6')
        policy.enabled = False
        self.assertEqual(util.get_konflux_build_priority(metadata, 'okd-5.0', policy), '6')

    def test_configured_zero_is_normalized_and_warns(self):
        for override in ('image_config_priority', 'group_config_priority'):
            with self.subTest(override=override):
                metadata = self._make_metadata(children=self.is_leaf, **{override: 0})
                with patch('artcommonlib.build_priority.LOGGER.warning') as warning:
                    priority = util.get_konflux_build_priority(metadata, 'openshift-4.20', BuildPriorityPolicy())
                self.assertEqual(priority, '3')
                warning.assert_called_once_with(
                    'Image build priority %s adjusted to %s to stay within the image tier (3-6)', 0, 3
                )

    def test_config_cannot_assign_emergency_priority(self):
        for override in ('image_config_priority', 'group_config_priority'):
            with self.subTest(override=override):
                metadata = self._make_metadata(children=self.is_leaf, **{override: 1})
                self.assertEqual(util.get_konflux_build_priority(metadata, 'openshift-4.20'), '3')

    def test_priority_never_goes_below_1(self):
        metadata = self._make_metadata(children=self.is_parent, phase="pre-release")
        self.assertGreaterEqual(int(util.get_konflux_build_priority(metadata, "openshift-4.19")), 1)


class TestIsCommitInPublicUpstreamAsync(unittest.IsolatedAsyncioTestCase):
    @patch("doozerlib.util.exectools.cmd_gather_async")
    async def test_returns_true_on_exit_0(self, mock_gather):
        mock_gather.return_value = (0, "", "")
        result = await util.is_commit_in_public_upstream_async("abc123", "release-4.13", "/some/dir")
        self.assertTrue(result)
        mock_gather.assert_called_once_with(unittest.mock.ANY, check=False)

    @patch("doozerlib.util.exectools.cmd_gather_async")
    async def test_returns_false_on_exit_1(self, mock_gather):
        # exit code 1 means "not an ancestor" — must NOT raise ChildProcessError
        mock_gather.return_value = (1, "", "")
        result = await util.is_commit_in_public_upstream_async("abc123", "release-4.13", "/some/dir")
        self.assertFalse(result)
        mock_gather.assert_called_once_with(unittest.mock.ANY, check=False)

    @patch("doozerlib.util.exectools.cmd_gather_async")
    async def test_raises_on_other_exit_codes(self, mock_gather):
        mock_gather.return_value = (128, "", "fatal: not a git repo")
        with self.assertRaises(IOError):
            await util.is_commit_in_public_upstream_async("abc123", "release-4.13", "/some/dir")


if __name__ == "__main__":
    unittest.main()
