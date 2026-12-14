import unittest
from unittest.mock import MagicMock, call, patch

from artcommonlib.assembly import AssemblyTypes
from elliottlib.runtime import Runtime
from flexmock import flexmock


class TestGetFileFromBranch(unittest.TestCase):
    @patch("elliottlib.runtime.exectools.cmd_gather")
    @patch("elliottlib.runtime.exectools.cmd_assert")
    @patch("elliottlib.runtime.get_github_git_auth_env")
    def test_fetch_uses_auth_for_checkout_origin(self, auth_env, cmd_assert, cmd_gather):
        runtime = Runtime()
        runtime.branch = "5.0.4-assembly"
        runtime.data_dir = "/tmp/build data"
        origin_url = "https://github.com/openshift-priv/ocp-build-data.git"
        git_env = {"GIT_ASKPASS": "/tmp/askpass"}
        auth_env.return_value = git_env
        cmd_assert.side_effect = [(origin_url, ""), ("", "")]
        cmd_gather.return_value = (0, "template content", "")

        content = runtime.get_file_from_branch("main", "config/advisory_templates.yml")

        git = ["git", "-C", runtime.data_dir]
        auth_env.assert_called_once_with(url=origin_url)
        self.assertEqual(
            cmd_assert.call_args_list,
            [
                call([*git, "remote", "get-url", "origin"], strip=True),
                call([*git, "fetch", "origin", "main:main"], set_env=git_env),
            ],
        )
        cmd_gather.assert_called_once_with([*git, "show", "main:config/advisory_templates.yml"])
        self.assertEqual(content, "template content")


class TestGetMajorMinorPatch(unittest.TestCase):
    def setUp(self):
        self.runtime = Runtime()
        self.runtime._logger = MagicMock()

    def test_valid_assembly(self):
        self.runtime.assembly = "4.10.1"

        result = self.runtime.get_major_minor_patch()
        self.assertEqual(result, ["4", "10", "1"])

    def test_invalid_assembly(self):
        self.runtime.assembly = "stream"
        with self.assertRaises(ValueError):
            self.runtime.get_major_minor_patch()

    def test_valid_assembly_with_major_min_only(self):
        self.runtime.assembly = "4.10"
        with self.assertRaises(ValueError):
            self.runtime.get_major_minor_patch()

    def test_valid_assembly_preview(self):
        self.runtime.assembly = "ec.2"
        self.runtime.assembly_type = AssemblyTypes.PREVIEW
        self.runtime.group_config = flexmock(vars=flexmock(MAJOR="4", MINOR="10"))
        result = self.runtime.get_major_minor_patch()
        self.assertEqual(result, ("4", "10", 0))

    def test_valid_assembly_candidate(self):
        self.runtime.assembly = "rc.2"
        self.runtime.assembly_type = AssemblyTypes.CANDIDATE
        self.runtime.group_config = flexmock(vars=flexmock(MAJOR="4", MINOR="10"))
        result = self.runtime.get_major_minor_patch()
        self.assertEqual(result, ("4", "10", 0))

    def test_valid_assembly_custom(self):
        self.runtime.assembly = "custom"
        self.runtime.assembly_type = AssemblyTypes.CUSTOM
        with self.assertRaises(ValueError):
            self.runtime.get_major_minor_patch()


class TestIsVersionGa(unittest.TestCase):
    def setUp(self):
        self.runtime = Runtime()
        self.runtime._logger = MagicMock()

    def _set_phase(self, phase):
        self.runtime.group_config = flexmock(
            vars=flexmock(MAJOR="4", MINOR="10"),
            software_lifecycle=flexmock(phase=phase),
        )

    def test_release_is_ga(self):
        self._set_phase("release")
        self.assertTrue(self.runtime.is_version_ga())

    def test_extended_support_is_ga(self):
        self._set_phase("extended-support")
        self.assertTrue(self.runtime.is_version_ga())

    def test_pre_release_is_not_ga(self):
        self._set_phase("pre-release")
        self.assertFalse(self.runtime.is_version_ga())

    def test_signing_is_not_ga(self):
        self._set_phase("signing")
        self.assertFalse(self.runtime.is_version_ga())

    def test_eol_is_not_ga(self):
        self._set_phase("eol")
        self.assertFalse(self.runtime.is_version_ga())

    def test_missing_phase_is_not_ga(self):
        self._set_phase(None)
        self.assertFalse(self.runtime.is_version_ga())
