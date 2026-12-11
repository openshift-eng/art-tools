import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import IsolatedAsyncioTestCase
from unittest.mock import ANY, AsyncMock, Mock, call, patch

import click
import koji
from artcommonlib.constants import (
    GOLANG_BUILDER_IMAGE_NAME,
    REGISTRY_QUAY_OCP_RELEASE_DEV,
    REGISTRY_REDHAT_IO,
)
from artcommonlib.konflux.konflux_build_record import KonfluxBuildRecord
from click.testing import CliRunner
from github import UnknownObjectException
from pyartcd.pipelines.update_golang import (
    DEFAULT_GOLANG_ASSEMBLY,
    GOLANG_ASSEMBLIES,
    GolangElTarget,
    UpdateGolangPipeline,
    extract_and_validate_golang_nvrs,
    get_active_ocp_golang_vars,
    get_latest_nvr_in_tag,
    get_ocp_golang_vars,
    is_available,
    is_latest,
    is_latest_and_available,
    move_golang_bugs,
    ocp_golang_roles,
    parse_golang_nvrs,
    rpm_buildroot_versions,
    supported_el_versions,
    update_golang,
)
from pyartcd.plashets import GOLANG_PLASHET_PREFIX
from pyartcd.runtime import Runtime
from tenacity import wait_none


def _set_hosts(
    pipeline, plashet_version, plashet_prefix=GOLANG_PLASHET_PREFIX, rpm_versions=None, el_versions=(8, 9, 10)
):
    """Give every RHEL version of pipeline the same resolved golang target.

    :param pipeline: UpdateGolangPipeline under test
    :param plashet_version: OCP version hosting the golang plashets
    :param plashet_prefix: golang plashet slug prefix
    :param rpm_versions: RPM buildroot OCP versions, defaults to (plashet_version,)
    :param el_versions: RHEL major versions to set
    """
    rpm_versions = (plashet_version,) if rpm_versions is None else tuple(rpm_versions)
    pipeline.el_targets = {el_v: GolangElTarget(rpm_versions, plashet_version, plashet_prefix) for el_v in el_versions}


class TestExtractAndValidateGolangNvrs(unittest.TestCase):
    """Test the extract_and_validate_golang_nvrs function"""

    def test_valid_nvrs_single_el(self):
        """Test with valid single el8 NVR"""
        go_version, el_nvr_map = extract_and_validate_golang_nvrs("4.16", ["golang-1.20.12-2.el8"])
        self.assertEqual(go_version, "1.20.12")
        self.assertEqual(el_nvr_map, {8: "golang-1.20.12-2.el8"})

    def test_valid_nvrs_multiple_els(self):
        """Test with valid multiple el NVRs"""
        go_version, el_nvr_map = extract_and_validate_golang_nvrs(
            "4.16", ["golang-1.20.12-2.el8", "golang-1.20.12-2.el9"]
        )
        self.assertEqual(go_version, "1.20.12")
        self.assertEqual(el_nvr_map, {8: "golang-1.20.12-2.el8", 9: "golang-1.20.12-2.el9"})

    def test_invalid_ocp_version(self):
        """Test with invalid OCP version format"""
        with self.assertRaisesRegex(ValueError, "Invalid OCP version"):
            extract_and_validate_golang_nvrs("invalid", ["golang-1.20.12-2.el8"])

    def test_unsupported_ocp_minor_version(self):
        """Test with unsupported OCP minor version (< 4.12)"""
        with self.assertRaisesRegex(ValueError, "Only OCP 4.12\\+ is supported"):
            extract_and_validate_golang_nvrs("4.11", ["golang-1.20.12-2.el8"])

    def test_invalid_package_name(self):
        """Test with non-golang package name"""
        with self.assertRaisesRegex(ValueError, "Only `golang` nvrs are supported"):
            extract_and_validate_golang_nvrs("4.16", ["notgolang-1.20.12-2.el8"])

    def test_mismatched_golang_versions(self):
        """Test with different golang versions in NVRs"""
        with self.assertRaisesRegex(ValueError, "All nvrs should have the same golang version"):
            extract_and_validate_golang_nvrs("4.16", ["golang-1.20.12-2.el8", "golang-1.21.0-1.el9"])

    def test_missing_el_version(self):
        """Test with NVR missing el version"""
        with self.assertRaisesRegex(ValueError, "Cannot detect an el version"):
            extract_and_validate_golang_nvrs("4.16", ["golang-1.20.12-2"])

    def test_unsupported_el_version(self):
        """Test with unsupported RHEL version"""
        with self.assertRaisesRegex(ValueError, "Unsupported RHEL version detected"):
            extract_and_validate_golang_nvrs("4.16", ["golang-1.20.12-2.el7"])

    def test_duplicate_el_version(self):
        """Test with duplicate el version in NVRs"""
        with self.assertRaisesRegex(ValueError, "Cannot have two nvrs for the same rhel version"):
            extract_and_validate_golang_nvrs("4.16", ["golang-1.20.12-2.el8", "golang-1.20.12-3.el8"])

    def test_too_many_nvrs(self):
        """Test with too many NVRs (more than supported el versions)"""
        with self.assertRaisesRegex(click.BadParameter, "There should be max 1 nvr for each supported rhel version"):
            extract_and_validate_golang_nvrs(
                "4.16", ["golang-1.20.12-2.el8", "golang-1.20.12-2.el9", "golang-1.20.12-2.el10"]
            )

    def test_el10_unsupported_before_421(self):
        """Test that el10 is rejected for OCP versions before 4.21"""
        with self.assertRaisesRegex(ValueError, "Unsupported RHEL version detected"):
            extract_and_validate_golang_nvrs("4.20", ["golang-1.20.12-2.el10"])

    def test_el10_supported_from_421(self):
        """Test that el10 is accepted for OCP 4.21+"""
        go_version, el_nvr_map = extract_and_validate_golang_nvrs(
            "4.21", ["golang-1.20.12-2.el8", "golang-1.20.12-2.el9", "golang-1.20.12-2.el10"]
        )
        self.assertEqual(go_version, "1.20.12")
        self.assertEqual(
            el_nvr_map,
            {
                8: "golang-1.20.12-2.el8",
                9: "golang-1.20.12-2.el9",
                10: "golang-1.20.12-2.el10",
            },
        )

    def test_el_with_minor_version_suffix(self):
        """Test NVRs with RHEL minor version suffix like el8_10, el9_5"""
        go_version, el_nvr_map = extract_and_validate_golang_nvrs(
            "4.16", ["golang-1.26.3-1.el8_10", "golang-1.26.3-1.el9_6"]
        )
        self.assertEqual(go_version, "1.26.3")
        self.assertEqual(el_nvr_map, {8: "golang-1.26.3-1.el8_10", 9: "golang-1.26.3-1.el9_6"})

    def test_el_minor_version_unsupported_major(self):
        """Test that el7_9 is still rejected even with minor version suffix"""
        with self.assertRaisesRegex(ValueError, "Unsupported RHEL version detected"):
            extract_and_validate_golang_nvrs("4.16", ["golang-1.20.12-2.el7_9"])

    def test_trailing_garbage_after_el_suffix_rejected(self):
        """A trailing space (or other garbage) after the el suffix must not be silently accepted."""
        with self.assertRaisesRegex(ValueError, "Invalid golang NVR"):
            extract_and_validate_golang_nvrs("4.16", ["golang-1.25.14-4.el9 "])

    def test_path_qualified_nvr_rejected(self):
        with self.assertRaisesRegex(ValueError, "Invalid golang NVR"):
            extract_and_validate_golang_nvrs("4.21", ["some/dir/golang-1.25.14-4.el9_6"])

    def test_el8_module_release_accepted(self):
        go_version, el_nvr_map = extract_and_validate_golang_nvrs(
            "4.20", ["golang-1.24.6-1.module+el8.10.0+23407+428597c7"]
        )
        self.assertEqual(go_version, "1.24.6")
        self.assertEqual(el_nvr_map, {8: "golang-1.24.6-1.module+el8.10.0+23407+428597c7"})


class TestGetLatestNvrInTag(unittest.TestCase):
    """Test the get_latest_nvr_in_tag function"""

    def test_package_found_in_tag(self):
        """Test when package is found in tag"""
        mock_koji_session = Mock()
        mock_koji_session.listTagged.return_value = [{"nvr": "golang-1.20.12-2.el8"}]

        result = get_latest_nvr_in_tag("rhaos-4.16-rhel-8-build", "golang", mock_koji_session)

        self.assertEqual(result, "golang-1.20.12-2.el8")
        mock_koji_session.listTagged.assert_called_once_with(
            "rhaos-4.16-rhel-8-build", latest=True, package="golang", inherit=False
        )

    def test_package_not_found_in_tag(self):
        """Test when package is not found in tag"""
        mock_koji_session = Mock()
        mock_koji_session.listTagged.return_value = []

        result = get_latest_nvr_in_tag("rhaos-4.16-rhel-8-build", "golang", mock_koji_session)

        self.assertIsNone(result)


class TestIsLatest(unittest.TestCase):
    """Test the is_latest function"""

    def test_build_is_latest(self):
        """Test when build is the latest"""
        mock_koji_session = Mock()
        mock_koji_session.getLatestBuilds.return_value = [{"nvr": "golang-1.20.12-2.el8"}]

        result = is_latest("4.16", 8, "golang-1.20.12-2.el8", mock_koji_session)

        self.assertTrue(result)
        mock_koji_session.getLatestBuilds.assert_called_once_with("rhaos-4.16-rhel-8-build", package="golang")

    def test_build_is_not_latest(self):
        """Test when build is not the latest"""
        mock_koji_session = Mock()
        mock_koji_session.getLatestBuilds.return_value = [{"nvr": "golang-1.20.13-1.el8"}]

        result = is_latest("4.16", 8, "golang-1.20.12-2.el8", mock_koji_session)

        self.assertFalse(result)

    def test_no_latest_build_found(self):
        """Test when no latest build is found in tag"""
        mock_koji_session = Mock()
        mock_koji_session.getLatestBuilds.return_value = []

        with self.assertRaisesRegex(ValueError, "Cannot find latest golang build"):
            is_latest("4.16", 8, "golang-1.20.12-2.el8", mock_koji_session)


class TestIsAvailable(IsolatedAsyncioTestCase):
    """Test the is_available async function"""

    @patch("artcommonlib.exectools.cmd_assert_async", return_value=0)
    async def test_build_is_available(self, mock_cmd_assert):
        result = await is_available("4.16", 8, "golang-1.20.12-2.el8")

        self.assertTrue(result)
        mock_cmd_assert.assert_called_once()

    @patch("artcommonlib.exectools.cmd_assert_async", return_value=1)
    async def test_build_is_not_available(self, mock_cmd_assert):
        with self.assertLogs("pyartcd.pipelines.update_golang", level="INFO") as cm:
            result = await is_available("4.16", 8, "golang-1.20.12-2.el8")

        self.assertFalse(result)
        self.assertIn("could not be confirmed available", cm.output[0])


class TestIsLatestAndAvailable(IsolatedAsyncioTestCase):
    """Test the is_latest_and_available wrapper"""

    @patch("pyartcd.pipelines.update_golang.is_available", new_callable=AsyncMock, return_value=True)
    @patch("pyartcd.pipelines.update_golang.is_latest", return_value=True)
    async def test_latest_and_available(self, mock_is_latest, mock_is_available):
        mock_koji_session = Mock()
        result = await is_latest_and_available("4.16", 8, "golang-1.20.12-2.el8", mock_koji_session)
        self.assertTrue(result)
        mock_is_latest.assert_called_once_with("4.16", 8, "golang-1.20.12-2.el8", mock_koji_session)
        mock_is_available.assert_called_once_with("4.16", 8, "golang-1.20.12-2.el8")

    @patch("pyartcd.pipelines.update_golang.is_available", new_callable=AsyncMock)
    @patch("pyartcd.pipelines.update_golang.is_latest", return_value=False)
    async def test_not_latest_short_circuits(self, mock_is_latest, mock_is_available):
        mock_koji_session = Mock()
        result = await is_latest_and_available("4.16", 8, "golang-1.20.12-2.el8", mock_koji_session)
        self.assertFalse(result)
        mock_is_available.assert_not_called()

    @patch("pyartcd.pipelines.update_golang.is_available", new_callable=AsyncMock, return_value=False)
    @patch("pyartcd.pipelines.update_golang.is_latest", return_value=True)
    async def test_latest_but_not_available(self, mock_is_latest, mock_is_available):
        mock_koji_session = Mock()
        result = await is_latest_and_available("4.16", 8, "golang-1.20.12-2.el8", mock_koji_session)
        self.assertFalse(result)


class TestMoveGolangBugs(IsolatedAsyncioTestCase):
    """Test the move_golang_bugs async function"""

    def setUp(self):
        self.enterContext(patch.dict(os.environ))
        os.environ.pop('QUAY_AUTH_FILE', None)

    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_move_golang_bugs_with_cves(self, mock_cmd_assert):
        """Test moving golang bugs with CVEs"""
        await move_golang_bugs(
            ocp_version="4.16",
            cves=["CVE-2024-1234", "CVE-2024-5678"],
            nvrs=["golang-1.20.12-2.el8"],
            components=["openshift-golang-builder-container"],
            force_update_tracker=False,
            dry_run=False,
        )

        expected_cmd = [
            "elliott",
            "--group",
            "openshift-4.16",
            "--assembly",
            "stream",
            "find-bugs:golang",
            "--analyze",
            "--update-tracker",
            "--cve-id",
            "CVE-2024-1234",
            "--cve-id",
            "CVE-2024-5678",
            "--fixed-in-nvr",
            "golang-1.20.12-2.el8",
            "--component",
            "openshift-golang-builder-container",
        ]
        mock_cmd_assert.assert_called_once_with(expected_cmd, log_stdout=True)

    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_move_golang_bugs_with_force_update(self, mock_cmd_assert):
        """Test moving golang bugs with force update tracker"""
        await move_golang_bugs(
            ocp_version="4.16",
            cves=["CVE-2024-1234"],
            force_update_tracker=True,
            dry_run=False,
        )

        mock_cmd_assert.assert_called_once()
        call_args = mock_cmd_assert.call_args[0][0]
        self.assertIn("--force-update-tracker", call_args)

    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_move_golang_bugs_dry_run(self, mock_cmd_assert):
        """Test moving golang bugs in dry-run mode"""
        await move_golang_bugs(
            ocp_version="4.16",
            cves=["CVE-2024-1234"],
            dry_run=True,
        )

        mock_cmd_assert.assert_called_once()
        call_args = mock_cmd_assert.call_args[0][0]
        self.assertIn("--dry-run", call_args)

    @patch('artcommonlib.exectools.cmd_assert_async')
    @patch('artcommonlib.registry_config.exectools.cmd_gather')
    async def test_move_golang_bugs_authenticates_component_and_builder_reads(self, mock_login, mock_elliott):
        temp_dir = Path(self.enterContext(tempfile.TemporaryDirectory()))
        redhat_auth_file = temp_dir / 'redhat.json'
        redhat_auth = {REGISTRY_REDHAT_IO: {'auth': 'redhat-test-auth'}}
        redhat_auth_file.write_text(json.dumps({'auths': redhat_auth}))
        quay_auth_file = temp_dir / 'quay.json'
        quay_auth = {REGISTRY_QUAY_OCP_RELEASE_DEV: {'auth': 'quay-test-auth'}}
        quay_auth_file.write_text(json.dumps({'auths': quay_auth}))
        os.environ.update(
            KONFLUX_OPERATOR_INDEX_AUTH_FILE=str(redhat_auth_file),
            QUAY_AUTH_FILE=str(quay_auth_file),
        )

        def check_elliott_config(command, *, log_stdout):
            self.assertTrue(log_stdout)
            self.assertTrue(command[1].startswith('--registry-config='))
            auth_file = Path(command[1].removeprefix('--registry-config='))
            self.assertEqual(json.loads(auth_file.read_text()), {'auths': redhat_auth | quay_auth})

        mock_elliott.side_effect = check_elliott_config
        await move_golang_bugs(ocp_version='4.19')

        mock_login.assert_not_called()
        mock_elliott.assert_awaited_once()
        auth_file = Path(mock_elliott.call_args.args[0][1].removeprefix('--registry-config='))
        self.assertFalse(auth_file.exists())

    @patch('artcommonlib.exectools.cmd_assert_async')
    @patch('pyartcd.pipelines.update_golang.RegistryConfig')
    async def test_move_golang_bugs_rpms_only_skips_component_auth_config(self, mock_registry_config, mock_elliott):
        os.environ['QUAY_AUTH_FILE'] = '/quay/auth.json'
        await move_golang_bugs(ocp_version='4.20', rpms_only=True)

        mock_registry_config.assert_not_called()
        mock_elliott.assert_awaited_once()
        self.assertIn('--rpms-only', mock_elliott.call_args.args[0])


class TestUpdateGolangPipeline(IsolatedAsyncioTestCase):
    """Test the UpdateGolangPipeline class"""

    def setUp(self):
        """Set up test environment"""
        os.environ.update(
            {
                "GITHUB_TOKEN": "fake-github-token",
                "KONFLUX_SA_KUBECONFIG": "/path/to/kubeconfig",
            }
        )

    def _make_test_runtime(self, working_dir: Path | None = None):
        if working_dir is None:
            temp_dir = Path(self.enterContext(tempfile.TemporaryDirectory()))
            working_dir = temp_dir / "working"
            working_dir.mkdir()
        mock_runtime = Mock(dry_run=False, working_dir=working_dir)
        mock_runtime.new_slack_client.return_value = Mock(bind_channel=Mock(), say_in_thread=AsyncMock())
        return mock_runtime

    def _make_pipeline(self, build_system="konflux", go_nvrs=None):
        if go_nvrs is None:
            go_nvrs = ["golang-1.25.8-1.el9"]
        pipeline = UpdateGolangPipeline(
            runtime=self._make_test_runtime(),
            cves=None,
            force_update_tracker=False,
            go_nvrs=go_nvrs,
            art_jira="ART-1234",
            tag_builds=True,
            build_system=build_system,
        )
        _set_hosts(pipeline, "4.16")
        return pipeline

    def test_cli_only_offers_stream_type_assemblies(self):
        assembly_param = next(param for param in update_golang.params if param.name == "assembly")

        self.assertEqual(assembly_param.default, DEFAULT_GOLANG_ASSEMBLY)
        self.assertEqual(tuple(assembly_param.type.choices), GOLANG_ASSEMBLIES)
        with self.assertRaises(click.BadParameter):
            assembly_param.type.convert("art-1234", assembly_param, None)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_init_brew_build_system(self, mock_konflux_db):
        """Test initialization with Brew build system"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=["CVE-2024-1234"],
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            scratch=False,
            force_image_build=False,
            build_system="brew",
        )
        _set_hosts(pipeline, "4.16")

        self.assertIsNone(pipeline.ocp_version)
        self.assertEqual(pipeline.cves, ["CVE-2024-1234"])
        self.assertEqual(pipeline.go_nvrs, ["golang-1.20.12-2.el8"])
        self.assertEqual(pipeline.art_jira, "ART-1234")
        self.assertEqual(pipeline.build_system, "brew")
        self.assertFalse(pipeline.scratch)
        self.assertFalse(pipeline.force_image_build)
        self.assertTrue(pipeline.tag_builds)
        self.assertIsInstance(pipeline.koji_session, koji.ClientSession)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_init_konflux_build_system(self, mock_konflux_db):
        """Test initialization with Konflux build system"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
        )
        _set_hosts(pipeline, "4.16")

        self.assertEqual(pipeline.build_system, "konflux")
        self.assertIsNotNone(pipeline.konflux_db)
        mock_konflux_db.assert_called_once()

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_init_with_custom_kubeconfig(self, mock_konflux_db):
        """Test initialization with custom kubeconfig path"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            kubeconfig="/custom/kubeconfig",
        )
        _set_hosts(pipeline, "4.16")

        self.assertEqual(pipeline.kubeconfig, "/custom/kubeconfig")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_init_with_data_path_and_gitref(self, mock_konflux_db):
        """Test initialization with custom data path and gitref"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            data_path="/custom/data/path",
            data_gitref="my-branch",
        )
        _set_hosts(pipeline, "4.16")

        self.assertEqual(pipeline.data_path, "/custom/data/path")
        self.assertEqual(pipeline.data_gitref, "my-branch")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_existing_build_lookup_treats_legacy_builds_as_stream(self, mock_konflux_db):
        pipeline = self._make_pipeline(build_system="brew")

        self.assertTrue(pipeline._existing_build_matches_assembly("202608071200.p0.el9"))
        self.assertTrue(pipeline._existing_build_matches_assembly("202608071200.p0.assembly.stream.el9"))
        self.assertFalse(pipeline._existing_build_matches_assembly("202608071200.p0.assembly.test.el9"))

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_existing_test_build_lookup_requires_explicit_test_assembly(self, mock_konflux_db):
        pipeline = UpdateGolangPipeline(
            runtime=self._make_test_runtime(),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.25.8-1.el9"],
            art_jira="ART-1234",
            tag_builds=False,
            build_system="konflux",
            assembly="test",
        )
        _set_hosts(pipeline, "4.16")

        self.assertFalse(pipeline._existing_build_matches_assembly("202608071200.p0.el9"))
        self.assertFalse(pipeline._existing_build_matches_assembly("202608071200.p0.assembly.stream.el9"))
        self.assertTrue(pipeline._existing_build_matches_assembly("202608071200.p0.assembly.test.el9"))

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_rejects_non_stream_type_assembly(self, mock_konflux_db):
        with self.assertRaisesRegex(ValueError, "Unsupported golang assembly"):
            UpdateGolangPipeline(
                runtime=self._make_test_runtime(),
                cves=None,
                force_update_tracker=False,
                go_nvrs=["golang-1.25.8-1.el9"],
                art_jira="ART-1234",
                tag_builds=False,
                build_system="brew",
                assembly="art-1234",
            )

    def test_test_assembly_rejects_brew_build_systems(self):
        for build_system in ("brew", "both"):
            with self.subTest(build_system=build_system):
                with self.assertLogs("pyartcd.pipelines.update_golang", level="ERROR") as logs:
                    with self.assertRaisesRegex(ValueError, "Brew floating tags are updated"):
                        UpdateGolangPipeline(
                            runtime=self._make_test_runtime(),
                            cves=None,
                            force_update_tracker=False,
                            go_nvrs=["golang-1.26.5-1.el8"],
                            art_jira="ART-1234",
                            tag_builds=False,
                            build_system=build_system,
                            assembly="test",
                        )
                self.assertTrue(any("successful build" in message for message in logs.output), logs.output)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_brew_login_when_logged_out(self, mock_konflux_db):
        """Test brew_login when session is logged out"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        pipeline.koji_session = Mock()
        pipeline.koji_session.logged_in = False

        pipeline.brew_login()

        pipeline.koji_session.gssapi_login.assert_called_once()

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_brew_login_when_already_logged_in(self, mock_konflux_db):
        """Test brew_login when session is already logged in"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        pipeline.koji_session = Mock()
        pipeline.koji_session.logged_in = True

        pipeline.brew_login()

        pipeline.koji_session.gssapi_login.assert_not_called()

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_get_content_repo_url_suffix(self, mock_konflux_db):
        """Test get_content_repo_url_suffix returns plashet URL pattern"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        suffix = pipeline.get_content_repo_url_suffix(8)
        self.assertEqual(suffix, "/pub/RHOCP/plashets/4.16/stream/golang-el8/latest")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_get_content_repo_url_suffix_uses_test_assembly(self, mock_konflux_db):
        pipeline = UpdateGolangPipeline(
            runtime=self._make_test_runtime(),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.26.5-1.el8"],
            art_jira="ART-1234",
            tag_builds=False,
            build_system="konflux",
            assembly="test",
        )
        _set_hosts(pipeline, "5.0")

        self.assertEqual(
            pipeline.get_content_repo_url_suffix(8),
            "/pub/RHOCP/plashets/5.0/test/golang-el8/latest",
        )

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_verify_golang_builder_repo_formats_test_assembly(self, mock_konflux_db):
        pipeline = UpdateGolangPipeline(
            runtime=self._make_test_runtime(),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.26.5-1.el8"],
            art_jira="ART-1234",
            tag_builds=False,
            build_system="konflux",
            assembly="test",
        )
        _set_hosts(pipeline, "5.0")
        repo = Mock()
        repo.get_contents.return_value = Mock(
            decoded_content=b"""
repos:
  rhel-8-golang-rpms:
    conf:
      baseurl:
        x86_64: https://example.com/pub/RHOCP/plashets/{MAJOR}.{MINOR}/{runtime_assembly}/golang-el8/latest/x86_64/os/
"""
        )
        pipeline._get_ocp_build_data_repo_and_branch = Mock(return_value=(repo, "golang"))

        pipeline.verify_golang_builder_repo(8, "1.26.5")

        repo.get_contents.assert_called_once_with("group.yml", ref="golang")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_verify_golang_builder_repo_error_mentions_assembly_template(self, mock_konflux_db):
        pipeline = UpdateGolangPipeline(
            runtime=self._make_test_runtime(),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.26.5-1.el8"],
            art_jira="ART-1234",
            tag_builds=False,
            build_system="konflux",
            assembly="test",
        )
        _set_hosts(pipeline, "5.0")
        repo = Mock()
        repo.get_contents.return_value = Mock(
            decoded_content=b"""
repos:
  rhel-8-golang-rpms:
    conf:
      baseurl:
        x86_64: https://example.com/pub/RHOCP/plashets/{MAJOR}.{MINOR}/stream/golang-el8/latest/x86_64/os/
"""
        )
        pipeline._get_ocp_build_data_repo_and_branch = Mock(return_value=(repo, "golang"))

        with self.assertRaisesRegex(ValueError, r"\{runtime_assembly\}.*test"):
            pipeline.verify_golang_builder_repo(8, "1.26.5")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_get_module_tag(self, mock_konflux_db):
        """Test get_module_tag method"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        pipeline.koji_session = Mock()
        pipeline.koji_session.listTags.return_value = [
            {"name": "some-other-tag"},
            {"name": "module-go-toolset-rhel8-8090020240101-abcd1234"},
            {"name": "module-go-toolset-rhel8-8090020240101-abcd1234-build"},
        ]

        tag = pipeline.get_module_tag("golang-1.20.12-2.el8", 8)
        self.assertEqual(tag, "module-go-toolset-rhel8-8090020240101-abcd1234")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    def test_get_module_tag_not_found(self, mock_konflux_db):
        """Test get_module_tag when no module tag is found"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        pipeline.koji_session = Mock()
        pipeline.koji_session.listTags.return_value = [
            {"name": "some-other-tag"},
        ]

        tag = pipeline.get_module_tag("golang-1.20.12-2.el8", 8)
        self.assertIsNone(tag)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("pyartcd.pipelines.update_golang.is_available", new_callable=AsyncMock, return_value=True)
    @patch("pyartcd.pipelines.update_golang.is_latest", return_value=True)
    @patch.object(UpdateGolangPipeline, "ensure_plashet_packages_signed", new_callable=AsyncMock)
    @patch.object(UpdateGolangPipeline, "ensure_signed", new_callable=AsyncMock)
    async def test_process_build_already_latest_and_available(
        self, mock_ensure_signed, mock_ensure_pkgs_signed, mock_is_latest, mock_is_available, mock_konflux_db
    ):
        """Test process_build when build is already latest and available"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        result = await pipeline.process_build(8, "golang-1.20.12-2.el8", "4.16")

        self.assertTrue(result)
        mock_is_latest.assert_called_once_with("4.16", 8, "golang-1.20.12-2.el8", pipeline.koji_session)
        mock_is_available.assert_called_once_with("4.16", 8, "golang-1.20.12-2.el8")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("pyartcd.pipelines.update_golang.is_latest", return_value=False)
    @patch.object(UpdateGolangPipeline, "ensure_plashet_packages_signed", new_callable=AsyncMock)
    @patch.object(UpdateGolangPipeline, "ensure_signed", new_callable=AsyncMock)
    async def test_process_build_not_latest_no_tag(
        self, mock_ensure_signed, mock_ensure_pkgs_signed, mock_is_latest, mock_konflux_db
    ):
        """Test process_build when build is not latest and tag_builds is False"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=False,  # Don't tag builds
        )
        _set_hosts(pipeline, "4.16")

        result = await pipeline.process_build(8, "golang-1.20.12-2.el8", "4.16")

        self.assertFalse(result)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("pyartcd.pipelines.update_golang.is_available", new_callable=AsyncMock, side_effect=[False, False, True])
    @patch("pyartcd.pipelines.update_golang.is_latest", return_value=True)
    @patch.object(UpdateGolangPipeline, "ensure_plashet_packages_signed", new_callable=AsyncMock)
    @patch.object(UpdateGolangPipeline, "ensure_signed", new_callable=AsyncMock)
    async def test_process_build_available_after_retries(
        self, mock_ensure_signed, mock_ensure_pkgs_signed, mock_is_latest, mock_is_available, mock_konflux_db
    ):
        """Test process_build succeeds after retrying request_repo"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")
        pipeline.request_repo = AsyncMock()

        result = await pipeline.process_build(8, "golang-1.20.12-2.el8", "4.16")

        self.assertTrue(result)
        self.assertEqual(mock_is_available.call_count, 3)
        self.assertEqual(pipeline.request_repo.call_count, 2)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch(
        "artcommonlib.exectools.cmd_assert_async",
        new_callable=AsyncMock,
        side_effect=[ChildProcessError("connection timed out"), ChildProcessError("connection timed out"), 0],
    )
    async def test_request_repo_retries_command_failures(self, mock_cmd_assert, mock_konflux_db):
        mock_runtime = Mock(dry_run=False, working_dir=Path("/tmp/working"))
        mock_runtime.new_slack_client.return_value = Mock()
        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")
        original_wait = UpdateGolangPipeline.request_repo.retry.wait
        UpdateGolangPipeline.request_repo.retry.wait = wait_none()
        self.addCleanup(setattr, UpdateGolangPipeline.request_repo.retry, "wait", original_wait)

        await pipeline.request_repo(8, "golang-1.20.12-2.el8", "4.16")

        self.assertEqual(mock_cmd_assert.call_count, 3)
        mock_cmd_assert.assert_called_with(
            "brew wait-repo rhaos-4.16-rhel-8-build --build=golang-1.20.12-2.el8 --request --verbose",
            log_stdout=True,
            timeout=3600,
        )

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch(
        "artcommonlib.exectools.cmd_assert_async",
        new_callable=AsyncMock,
        side_effect=asyncio.TimeoutError,
    )
    async def test_request_repo_does_not_retry_python_timeout(self, mock_cmd_assert, mock_konflux_db):
        mock_runtime = Mock(dry_run=False, working_dir=Path("/tmp/working"))
        mock_runtime.new_slack_client.return_value = Mock()
        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        with self.assertRaises(asyncio.TimeoutError):
            await pipeline.request_repo(8, "golang-1.20.12-2.el8", "4.16")

        mock_cmd_assert.assert_awaited_once()

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_tag_build_dry_run(self, mock_konflux_db):
        """Test tag_build in dry-run mode"""
        mock_runtime = Mock(
            dry_run=True,
            working_dir=Path("/tmp/working"),
        )
        mock_slack = Mock()
        mock_slack.say_in_thread = AsyncMock()
        mock_runtime.new_slack_client.return_value = mock_slack

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        pipeline.koji_session = Mock()
        pipeline.koji_session.logged_in = True
        # Mock listTags to return empty list (no module tags for this test)
        pipeline.koji_session.listTags.return_value = []
        pipeline._rpm_buildroot_major_minor = "1.20"
        pipeline.rpm_versions = ["4.16"]

        await pipeline.tag_build(8, "golang-1.20.12-2.el8", "4.16")

        # Should not actually tag in dry-run
        pipeline.koji_session.tagBuild.assert_not_called()

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_tag_build_el9(self, mock_konflux_db):
        """Test tag_build for el9 (no module builds)"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_slack = Mock()
        mock_slack.say_in_thread = AsyncMock()
        mock_runtime.new_slack_client.return_value = mock_slack

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el9"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        pipeline.koji_session = Mock()
        pipeline.koji_session.logged_in = True
        pipeline._rpm_buildroot_major_minor = "1.20"
        pipeline.rpm_versions = ["4.16"]

        await pipeline.tag_build(9, "golang-1.20.12-2.el9", "4.16")

        pipeline.koji_session.tagBuild.assert_called_once_with("rhaos-4.16-rhel-9-override", "golang-1.20.12-2.el9")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_tag_build_el8_with_module(self, mock_konflux_db):
        """Test tag_build for el8 with module builds"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_slack = Mock()
        mock_slack.say_in_thread = AsyncMock()
        mock_runtime.new_slack_client.return_value = mock_slack

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        pipeline.koji_session = Mock()
        pipeline.koji_session.logged_in = True
        pipeline.koji_session.listTagged.return_value = [
            {"nvr": "delve-1.2.3-1.module_el8"},
            {"nvr": "go-toolset-1.20.12-1.module_el8"},
            {"nvr": "golang-1.20.12-2.el8"},
        ]
        pipeline._rpm_buildroot_major_minor = "1.20"
        pipeline.rpm_versions = ["4.16"]

        # Mock get_module_tag to return a module tag
        with patch.object(pipeline, 'get_module_tag', return_value='module-go-toolset-rhel8-123'):
            await pipeline.tag_build(8, "golang-1.20.12-2.el8", "4.16")

        # Should tag all 3 module builds into override
        self.assertEqual(pipeline.koji_session.tagBuild.call_count, 3)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("elliottlib.util.get_golang_container_nvrs_brew")
    def test_get_existing_builders_brew(self, mock_get_golang_nvrs, mock_konflux_db):
        """Test get_existing_builders_brew for Brew"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="brew",
        )
        _set_hosts(pipeline, "4.16")

        pipeline.koji_session = Mock()
        pipeline.koji_session.getPackage.return_value = {"id": 12345}
        pipeline.koji_session.listBuilds.return_value = [
            {
                "name": "openshift-golang-builder-container",
                "version": "v1.20.12",
                "release": "202403212137.el8.g144a3f8",
                "nvr": "openshift-golang-builder-container-v1.20.12-202403212137.el8.g144a3f8",
            }
        ]

        mock_get_golang_nvrs.return_value = {
            "1.20.12-2.el8": [("openshift-golang-builder-container", "v1.20.12", "202403212137.el8.g144a3f8")]
        }

        el_nvr_map = {8: "golang-1.20.12-2.el8"}
        builder_nvrs = pipeline.get_existing_builders_brew(el_nvr_map, "1.20.12")

        self.assertEqual(builder_nvrs, {8: "openshift-golang-builder-container-v1.20.12-202403212137.el8.g144a3f8"})

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("elliottlib.util.get_golang_container_nvrs_brew")
    def test_get_existing_builders_brew_ignores_non_stream_assembly(self, mock_get_golang_nvrs, mock_konflux_db):
        pipeline = UpdateGolangPipeline(
            runtime=self._make_test_runtime(),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=False,
            build_system="brew",
        )
        _set_hosts(pipeline, "4.16")
        pipeline.koji_session = Mock()
        pipeline.koji_session.getPackage.return_value = {"id": 12345}
        stream_nvr = "openshift-golang-builder-container-v1.20.12-2.assembly.stream.el8"
        named_nvr = "openshift-golang-builder-container-v1.20.12-1.assembly.art-1234.el8"
        pipeline.koji_session.listBuilds.return_value = [
            {
                "name": "openshift-golang-builder-container",
                "version": "v1.20.12",
                "release": "1.assembly.art-1234.el8",
                "nvr": named_nvr,
            },
            {
                "name": "openshift-golang-builder-container",
                "version": "v1.20.12",
                "release": "2.assembly.stream.el8",
                "nvr": stream_nvr,
            },
        ]
        mock_get_golang_nvrs.return_value = {
            "1.20.12-2.el8": [("openshift-golang-builder-container", "v1.20.12", "2.assembly.stream.el8")]
        }

        builder_nvrs = pipeline.get_existing_builders_brew({8: "golang-1.20.12-2.el8"}, "1.20.12")

        self.assertEqual(builder_nvrs, {8: stream_nvr})
        self.assertEqual(mock_get_golang_nvrs.call_count, 1)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("pyartcd.pipelines.update_golang.elliottutil.get_golang_container_nvrs_for_konflux_record")
    async def test_get_existing_builders_konflux(self, mock_get_golang_nvrs, mock_konflux_db_class):
        """Test Konflux builder lookup falls back to the legacy name on exact RPM match"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        # Create a mock KonfluxDb instance
        mock_db_instance = Mock()
        mock_konflux_db_class.return_value = mock_db_instance

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
        )
        _set_hosts(pipeline, "4.16")

        mock_build_record = Mock(spec=KonfluxBuildRecord)
        mock_build_record.nvr = "openshift-golang-builder-v1.20.12-202403212137.el8.g144a3f8"

        async def mock_search_builds(*_args, **kwargs):
            if kwargs["where"]["name"] == GOLANG_BUILDER_IMAGE_NAME:
                yield mock_build_record

        mock_db_instance.search_builds_by_fields = Mock(side_effect=mock_search_builds)

        mock_get_golang_nvrs.return_value = {
            "golang-1.20.12-2.el8": {("ignored-builder", "ignored-version", "ignored-release")}
        }

        el_nvr_map = {8: "golang-1.20.12-2.el8"}
        builder_nvrs = await pipeline.get_existing_builders_konflux(el_nvr_map, "1.20.12")

        self.assertEqual(builder_nvrs, {8: mock_build_record})
        mock_get_golang_nvrs.assert_called_once()
        self.assertEqual(mock_get_golang_nvrs.call_args.args[0], [mock_build_record])
        self.assertEqual(mock_get_golang_nvrs.call_args.kwargs, {"exact": True})
        self.assertEqual(
            [call.kwargs["where"]["name"] for call in mock_db_instance.search_builds_by_fields.call_args_list],
            [
                "openshift-golang-builder-1-20.rhel8",
                "openshift-golang-builder-1-20.rhel8",
                GOLANG_BUILDER_IMAGE_NAME,
            ],
        )

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("pyartcd.pipelines.update_golang.elliottutil.get_golang_container_nvrs_for_konflux_record")
    async def test_get_existing_builders_konflux_monobranch_names(self, mock_get_golang_nvrs, mock_konflux_db_class):
        """Test Konflux builder lookup uses the same names with the Golang monobranch enabled."""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        mock_db_instance = Mock()
        mock_konflux_db_class.return_value = mock_db_instance
        mock_build_record = Mock(
            spec=KonfluxBuildRecord,
            nvr="openshift-golang-builder-container-v1.26.5-202607272002.p2.g5a9ab9d.el8",
        )
        mock_get_golang_nvrs.return_value = {
            "golang-1.26.5-1.el8": {("ignored-builder", "ignored-version", "ignored-release")}
        }

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.26.5-1.el8", "golang-1.26.5-1.el9"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
        )
        _set_hosts(pipeline, "5.0")

        async def mock_search_builds(*_args, **kwargs):
            if kwargs["where"]["name"] == "openshift-golang-builder-1-26.rhel8":
                yield mock_build_record

        mock_db_instance.search_builds_by_fields = Mock(side_effect=mock_search_builds)

        builder_records = await pipeline.get_existing_builders_konflux(
            {8: "golang-1.26.5-1.el8", 9: "golang-1.26.5-1.el9"},
            "1.26.5",
        )

        self.assertEqual(builder_records, {8: mock_build_record})
        self.assertEqual(mock_get_golang_nvrs.call_count, 1)
        self.assertEqual(
            [call.kwargs["where"]["name"] for call in mock_db_instance.search_builds_by_fields.call_args_list],
            [
                "openshift-golang-builder-1-26.rhel8",
                "openshift-golang-builder-1-26.rhel9",
                "openshift-golang-builder-1-26.rhel9",
                GOLANG_BUILDER_IMAGE_NAME,
                GOLANG_BUILDER_IMAGE_NAME,
            ],
        )

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("pyartcd.pipelines.update_golang.elliottutil.get_golang_container_nvrs_for_konflux_record")
    async def test_get_existing_builders_konflux_stream_falls_back_to_legacy_assembly(
        self, mock_get_golang_nvrs, mock_konflux_db_class
    ):
        mock_db_instance = Mock()
        mock_konflux_db_class.return_value = mock_db_instance
        legacy_record = Mock(
            spec=KonfluxBuildRecord,
            nvr="openshift-golang-builder-container-v1.26.5-202607272002.p2.g5a9ab9d.el8",
        )
        test_record = Mock(
            spec=KonfluxBuildRecord,
            nvr="openshift-golang-builder-container-v1.26.5-202607272003.p2.assembly.test.el8",
        )
        mock_get_golang_nvrs.return_value = {
            "golang-1.26.5-1.el8": {("ignored-builder", "ignored-version", "ignored-release")}
        }
        pipeline = UpdateGolangPipeline(
            runtime=self._make_test_runtime(),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.26.5-1.el8"],
            art_jira="ART-1234",
            tag_builds=False,
            build_system="konflux",
        )
        _set_hosts(pipeline, "5.0")

        async def mock_search_builds(*_args, **kwargs):
            if "assembly" not in kwargs["where"]:
                yield test_record
                yield legacy_record

        mock_db_instance.search_builds_by_fields = Mock(side_effect=mock_search_builds)

        records = await pipeline.get_existing_builders_konflux({8: "golang-1.26.5-1.el8"}, "1.26.5")

        self.assertEqual(records, {8: legacy_record})
        mock_get_golang_nvrs.assert_called_once_with([legacy_record], ANY, exact=True)
        self.assertEqual(
            [call.kwargs["where"].get("assembly") for call in mock_db_instance.search_builds_by_fields.call_args_list],
            ["stream", None],
        )

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("pyartcd.pipelines.update_golang.elliottutil.get_golang_container_nvrs_for_konflux_record")
    async def test_get_existing_builders_konflux_test_scans_older_matching_builds(
        self, mock_get_golang_nvrs, mock_konflux_db_class
    ):
        mock_db_instance = Mock()
        mock_konflux_db_class.return_value = mock_db_instance
        newest_record = Mock(
            spec=KonfluxBuildRecord,
            nvr="openshift-golang-builder-container-v1.26.5-202608081200.p0.assembly.test.el8",
        )
        matching_record = Mock(
            spec=KonfluxBuildRecord,
            nvr="openshift-golang-builder-container-v1.26.5-202608071200.p0.assembly.test.el8",
        )

        def mock_installed_golang_nvrs(records, *_args, **_kwargs):
            installed_nvr = "golang-1.26.6-1.el8" if records[0] is newest_record else "golang-1.26.5-1.el8"
            return {installed_nvr: {("ignored-builder", "ignored-version", "ignored-release")}}

        mock_get_golang_nvrs.side_effect = mock_installed_golang_nvrs
        pipeline = UpdateGolangPipeline(
            runtime=self._make_test_runtime(),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.26.5-1.el8"],
            art_jira="ART-1234",
            tag_builds=False,
            build_system="konflux",
            assembly="test",
        )
        _set_hosts(pipeline, "5.0")

        async def mock_search_builds(*_args, **kwargs):
            self.assertEqual(kwargs["where"]["assembly"], "test")
            for record in [newest_record, matching_record][: kwargs["limit"]]:
                yield record

        mock_db_instance.search_builds_by_fields = Mock(side_effect=mock_search_builds)

        records = await pipeline.get_existing_builders_konflux({8: "golang-1.26.5-1.el8"}, "1.26.5")

        self.assertEqual(records, {8: matching_record})
        self.assertEqual(mock_get_golang_nvrs.call_count, 2)
        self.assertEqual(
            [call.args[0][0] for call in mock_get_golang_nvrs.call_args_list],
            [newest_record, matching_record],
        )
        self.assertEqual(mock_db_instance.search_builds_by_fields.call_args.kwargs["limit"], 50)
        self.assertEqual(mock_db_instance.search_builds_by_fields.call_count, 1)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("pyartcd.pipelines.update_golang.elliottutil.get_golang_container_nvrs_for_konflux_record")
    async def test_get_existing_builders_konflux_el_suffix(self, mock_get_golang_nvrs, mock_konflux_db_class):
        """Test Konflux builder lookup rejects an installed RPM that differs from the expected NVR"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        mock_db_instance = Mock()
        mock_konflux_db_class.return_value = mock_db_instance

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.25.7-1.el9"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
        )
        _set_hosts(pipeline, "4.16")

        mock_build_record = Mock(spec=KonfluxBuildRecord)
        mock_build_record.nvr = "openshift-golang-builder-v1.25.7-202602170955.g5015a16.el9"

        async def mock_search_builds(*_args, **_kwargs):
            yield mock_build_record

        mock_db_instance.search_builds_by_fields = Mock(side_effect=mock_search_builds)

        mock_get_golang_nvrs.return_value = {
            "golang-1.25.7-1.el9_5": {("openshift-golang-builder", "v1.25.7", "202602170955.g5015a16.el9")}
        }

        el_nvr_map = {9: "golang-1.25.7-1.el9"}
        builder_nvrs = await pipeline.get_existing_builders_konflux(el_nvr_map, "1.25.7")

        self.assertEqual(builder_nvrs, {})

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_rebase_brew(self, mock_cmd_assert, mock_konflux_db):
        """Test _rebase_brew method for Brew"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._rebase_brew(8, "1.20.12", "golang-1.20.12-2.el8")

        mock_cmd_assert.assert_called_once()
        cmd = mock_cmd_assert.call_args[0][0]
        self.assertIn("doozer", cmd)
        self.assertEqual(cmd[cmd.index("--assembly") + 1], "stream")
        self.assertIn("--var", cmd)
        self.assertIn("MAJOR=4", cmd)
        self.assertIn("MINOR=16", cmd)
        self.assertIn("--group", cmd)
        self.assertIn("golang", cmd)
        self.assertIn("images:rebase", cmd)
        self.assertIn("--version", cmd)
        self.assertIn("v1.20.12", cmd)
        self.assertIn("--push", cmd)
        self.assertIn("--extra-label", cmd)
        self.assertIn("io.openshift.build.golang-nvr=golang-1.20.12-2.el8", cmd)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_rebase_brew_dry_run(self, mock_cmd_assert, mock_konflux_db):
        """Test _rebase_brew method in dry-run mode"""
        mock_runtime = Mock(
            dry_run=True,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._rebase_brew(8, "1.20.12", "golang-1.20.12-2.el8")

        cmd = mock_cmd_assert.call_args[0][0]
        self.assertNotIn("--push", cmd)
        self.assertIn("--extra-label", cmd)
        self.assertIn("io.openshift.build.golang-nvr=golang-1.20.12-2.el8", cmd)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_build_brew(self, mock_cmd_assert, mock_konflux_db):
        """Test _build_brew method for Brew"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            scratch=True,
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._build_brew(8, "1.20.12")

        cmd = mock_cmd_assert.call_args[0][0]
        self.assertIn("images:build", cmd)
        self.assertEqual(cmd[cmd.index("--assembly") + 1], "stream")
        self.assertIn("--repo-type", cmd)
        self.assertIn("unsigned", cmd)
        self.assertIn("--push-to-defaults", cmd)
        self.assertIn("--scratch", cmd)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_build_brew_dry_run(self, mock_cmd_assert, mock_konflux_db):
        runtime = self._make_test_runtime()
        runtime.dry_run = True
        pipeline = UpdateGolangPipeline(
            runtime=runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._build_brew(8, "1.20.12")

        cmd = mock_cmd_assert.call_args.args[0]
        self.assertIn("--dry-run", cmd)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_rebase_konflux(self, mock_cmd_assert, mock_konflux_db):
        """Test _rebase_konflux method"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
            assembly="test",
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._rebase_konflux(8, "1.20.12", "golang-1.20.12-2.el8")

        cmd = mock_cmd_assert.call_args[0][0]
        self.assertIn("beta:images:konflux:rebase", cmd)
        self.assertEqual(cmd[cmd.index("--assembly") + 1], "test")
        self.assertIn("--extra-label", cmd)
        self.assertIn("io.openshift.build.golang-nvr=golang-1.20.12-2.el8", cmd)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_rebase_konflux_dry_run(self, mock_cmd_assert, mock_konflux_db):
        """Test _rebase_konflux method in dry-run mode"""
        mock_runtime = Mock(
            dry_run=True,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._rebase_konflux(8, "1.20.12", "golang-1.20.12-2.el8")

        cmd = mock_cmd_assert.call_args[0][0]
        self.assertNotIn("--push", cmd)
        self.assertIn("--extra-label", cmd)
        self.assertIn("io.openshift.build.golang-nvr=golang-1.20.12-2.el8", cmd)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_build_konflux(self, mock_cmd_assert, mock_konflux_db):
        """Test _build_konflux method"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
            kubeconfig="/custom/kubeconfig",
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._build_konflux(8, "1.20.12")

        cmd = mock_cmd_assert.call_args[0][0]
        self.assertIn("beta:images:konflux:build", cmd)
        self.assertEqual(cmd[cmd.index("--assembly") + 1], "stream")
        self.assertIn("--konflux-kubeconfig", cmd)
        self.assertIn("/custom/kubeconfig", cmd)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_build_konflux_dry_run(self, mock_cmd_assert, mock_konflux_db):
        """Test _build_konflux method in dry-run mode"""
        mock_runtime = Mock(
            dry_run=True,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._build_konflux(8, "1.20.12")

        cmd = mock_cmd_assert.call_args[0][0]
        self.assertIn("--dry-run", cmd)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_test_assembly_dry_run_commands_for_konflux(self, mock_cmd_assert, mock_konflux_db):
        runtime = self._make_test_runtime()
        runtime.dry_run = True
        pipeline = UpdateGolangPipeline(
            runtime=runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
            assembly="test",
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._rebase_konflux(8, "1.20.12", "golang-1.20.12-2.el8")
        await pipeline._build_konflux(8, "1.20.12")

        konflux_rebase, konflux_build = [call.args[0] for call in mock_cmd_assert.call_args_list]
        for cmd in (konflux_rebase, konflux_build):
            self.assertEqual(cmd[cmd.index("--assembly") + 1], "test")
        self.assertNotIn("--push", konflux_rebase)
        self.assertNotIn("--dry-run", konflux_rebase)
        self.assertIn("--dry-run", konflux_build)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_rebase_and_build_brew(self, mock_cmd_assert, mock_konflux_db):
        """Test _rebase_and_build_brew combines rebase and build"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._rebase_and_build_brew(8, "1.20.12", "golang-1.20.12-2.el8")

        # Should call both rebase and build
        self.assertEqual(mock_cmd_assert.call_count, 2)

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_rebase_and_build_konflux(self, mock_cmd_assert, mock_konflux_db):
        """Test _rebase_and_build_konflux combines rebase and build for Konflux"""
        mock_runtime = Mock(
            dry_run=False,
            working_dir=Path("/tmp/working"),
        )
        mock_runtime.new_slack_client.return_value = Mock()

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.20.12-2.el8"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
        )
        _set_hosts(pipeline, "4.16")

        await pipeline._rebase_and_build_konflux(8, "1.20.12", "golang-1.20.12-2.el8")

        # Should call both rebase and build
        self.assertEqual(mock_cmd_assert.call_count, 2)


class TestEnsureSigned(IsolatedAsyncioTestCase):
    """Test the ensure_signed method"""

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_already_signed_skips(self, mock_konflux_db):
        pipeline = UpdateGolangPipeline(
            runtime=Mock(dry_run=False, working_dir=Path("/tmp/working")),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.22.9-1.el9"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.18")
        pipeline.is_rpm_signed = Mock(return_value=True)
        pipeline.koji_session = Mock(logged_in=True)

        await pipeline.ensure_signed(9, "golang-1.22.9-1.el9")

        pipeline.koji_session.tagBuild.assert_not_called()

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_unsigned_sustaining_tags_for_signing(self, mock_konflux_db):
        mock_slack = Mock()
        mock_slack.say_in_thread = AsyncMock()
        mock_runtime = Mock(dry_run=False, working_dir=Path("/tmp/working"))
        mock_runtime.new_slack_client.return_value = mock_slack

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.22.9-1.el9"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.18")
        pipeline.is_rpm_signed = Mock(return_value=False)
        pipeline.koji_session = Mock(logged_in=True)
        pipeline.koji_session.listTags.return_value = []

        await pipeline.ensure_signed(9, "golang-1.22.9-1.el9")

        pipeline.koji_session.tagBuild.assert_called_once_with("rhaos-4.18-rhel-9-golang", "golang-1.22.9-1.el9")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_unsigned_sustaining_dry_run(self, mock_konflux_db):
        mock_slack = Mock()
        mock_slack.say_in_thread = AsyncMock()
        mock_runtime = Mock(dry_run=True, working_dir=Path("/tmp/working"))
        mock_runtime.new_slack_client.return_value = mock_slack

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.22.9-1.el9"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.18")
        pipeline.is_rpm_signed = Mock(return_value=False)
        pipeline.koji_session = Mock(logged_in=True)
        pipeline.koji_session.listTags.return_value = []

        await pipeline.ensure_signed(9, "golang-1.22.9-1.el9")

        pipeline.koji_session.tagBuild.assert_not_called()

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_unsigned_rhel_golang_tags_for_signing(self, mock_konflux_db):
        mock_slack = Mock()
        mock_slack.say_in_thread = AsyncMock()
        mock_runtime = Mock(dry_run=False, working_dir=Path("/tmp/working"))
        mock_runtime.new_slack_client.return_value = mock_slack

        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.25.3-1.el9"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.22")
        pipeline.is_rpm_signed = Mock(return_value=False)
        pipeline.koji_session = Mock(logged_in=True)
        pipeline.koji_session.listTags.return_value = []

        await pipeline.ensure_signed(9, "golang-1.25.3-1.el9")

        pipeline.koji_session.tagBuild.assert_called_once_with("rhaos-4.22-rhel-9-golang", "golang-1.25.3-1.el9")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_non_stream_assembly_skips_signing(self, mock_konflux_db):
        pipeline = UpdateGolangPipeline(
            runtime=Mock(dry_run=False, working_dir=Path("/tmp/working")),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.25.3-1.el9"],
            art_jira="ART-1234",
            tag_builds=False,
            build_system="konflux",
            assembly="test",
        )
        _set_hosts(pipeline, "4.22")
        pipeline.is_rpm_signed = Mock()
        pipeline.koji_session = Mock(logged_in=True)

        await pipeline.ensure_signed(9, "golang-1.25.3-1.el9")

        pipeline.is_rpm_signed.assert_not_called()
        pipeline.koji_session.tagBuild.assert_not_called()

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_unsigned_already_in_signing_tag_skips(self, mock_konflux_db):
        pipeline = UpdateGolangPipeline(
            runtime=Mock(dry_run=False, working_dir=Path("/tmp/working")),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.24.13-11.el10"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.21")
        pipeline.is_rpm_signed = Mock(return_value=False)
        pipeline.koji_session = Mock(logged_in=True)
        pipeline.koji_session.listTags.return_value = [{"name": "rhaos-4.21-rhel-10-golang"}]

        await pipeline.ensure_signed(10, "goversioninfo-1.4.0-1.el10")

        pipeline.koji_session.tagBuild.assert_not_called()


class TestEnsurePlashetPackagesSigned(IsolatedAsyncioTestCase):
    """Test the ensure_plashet_packages_signed method"""

    def _pipeline(self, assembly="stream"):
        pipeline = UpdateGolangPipeline(
            runtime=Mock(dry_run=False, working_dir=Path("/tmp/working")),
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.24.13-11.el10"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
            assembly=assembly,
        )
        _set_hosts(pipeline, "4.21")
        pipeline.koji_session = Mock(logged_in=True)
        pipeline.ensure_signed = AsyncMock()
        return pipeline

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_signs_latest_goversioninfo_from_override_tag(self, mock_konflux_db):
        pipeline = self._pipeline()
        pipeline.koji_session.listTagged.return_value = [{"nvr": "goversioninfo-1.4.0-1.el10"}]

        await pipeline.ensure_plashet_packages_signed(10)

        pipeline.koji_session.listTagged.assert_called_once_with(
            "rhaos-4.21-rhel-10-override", package="goversioninfo", latest=True, inherit=True
        )
        pipeline.ensure_signed.assert_awaited_once_with(10, "goversioninfo-1.4.0-1.el10")

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_non_stream_assembly_skips(self, mock_konflux_db):
        pipeline = self._pipeline(assembly="test")

        await pipeline.ensure_plashet_packages_signed(10)

        pipeline.koji_session.listTagged.assert_not_called()
        pipeline.ensure_signed.assert_not_awaited()

    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_no_golang_plashet_for_el_version(self, mock_konflux_db):
        pipeline = self._pipeline()
        pipeline.el_targets[7] = GolangElTarget(("4.21",), "4.21", "golang")

        await pipeline.ensure_plashet_packages_signed(7)

        pipeline.koji_session.listTagged.assert_not_called()
        pipeline.ensure_signed.assert_not_awaited()


class TestIsRpmSigned(unittest.TestCase):
    """Test the is_rpm_signed static method"""

    def test_signed_rpm_found(self):
        parsed = {"name": "golang", "version": "1.22.9", "release": "1.el9"}
        with tempfile.TemporaryDirectory() as tmpdir:
            signed_dir = Path(tmpdir) / 'packages' / 'golang' / '1.22.9' / '1.el9' / 'data' / 'signed' / 'fd431d51'
            signed_dir.mkdir(parents=True)
            with patch("pyartcd.pipelines.update_golang.Path", return_value=Path(tmpdir)):
                result = UpdateGolangPipeline.is_rpm_signed(parsed)
            self.assertTrue(result)

    def test_unsigned_rpm(self):
        parsed = {"name": "golang", "version": "1.22.9", "release": "1.el9"}
        with tempfile.TemporaryDirectory() as tmpdir:
            # Create the build path but no signed directory
            build_dir = Path(tmpdir) / 'packages' / 'golang' / '1.22.9' / '1.el9'
            build_dir.mkdir(parents=True)
            with patch("pyartcd.pipelines.update_golang.Path", return_value=Path(tmpdir)):
                result = UpdateGolangPipeline.is_rpm_signed(parsed)
            self.assertFalse(result)


class TestBuildGolangPlashets(IsolatedAsyncioTestCase):
    """Test the _build_golang_plashets method"""

    def _make_pipeline(self, dry_run=False, assembly=DEFAULT_GOLANG_ASSEMBLY):
        mock_slack = Mock()
        mock_slack.say_in_thread = AsyncMock()
        mock_runtime = Mock(dry_run=dry_run, working_dir=Path("/tmp/working"))
        mock_runtime.new_slack_client.return_value = mock_slack
        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.22.9-1.el9"],
            art_jira="ART-1234",
            tag_builds=True,
            build_system="konflux",
            assembly=assembly,
        )
        _set_hosts(pipeline, "4.18")
        return pipeline

    @patch("pyartcd.pipelines.update_golang.jenkins")
    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_monobranch_triggers_jenkins_for_each_el_version(self, mock_konflux_db, mock_jenkins):
        pipeline = self._make_pipeline()
        mock_jenkins.start_build_plashets.return_value = "SUCCESS"

        await pipeline._build_golang_plashets("1.22.9", [8, 9])

        self.assertEqual(mock_jenkins.start_build_plashets.call_count, 2)
        calls = mock_jenkins.start_build_plashets.call_args_list
        self.assertEqual(calls[0].kwargs["group"], "golang")
        self.assertEqual(calls[0].kwargs["repos"], ["rhel-8-golang-rpms"])
        self.assertEqual(calls[0].kwargs["version"], "4.18")
        self.assertEqual(calls[0].kwargs["assembly"], "stream")
        self.assertEqual(calls[1].kwargs["group"], "golang")
        self.assertEqual(calls[1].kwargs["repos"], ["rhel-9-golang-rpms"])
        self.assertEqual(calls[1].kwargs["version"], "4.18")
        self.assertEqual(calls[1].kwargs["assembly"], "stream")

    @patch("pyartcd.pipelines.update_golang.jenkins")
    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_test_assembly_triggers_test_plashet(self, mock_konflux_db, mock_jenkins):
        pipeline = self._make_pipeline(assembly="test")
        mock_jenkins.start_build_plashets.return_value = "SUCCESS"

        await pipeline._build_golang_plashets("1.22.9", [9])

        mock_jenkins.start_build_plashets.assert_called_once()
        self.assertEqual(mock_jenkins.start_build_plashets.call_args.kwargs["assembly"], "test")

    @patch("pyartcd.pipelines.update_golang.jenkins")
    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_raises_on_jenkins_failure(self, mock_konflux_db, mock_jenkins):
        pipeline = self._make_pipeline()
        mock_jenkins.start_build_plashets.return_value = "FAILURE"

        with self.assertRaisesRegex(RuntimeError, "failed with result: FAILURE"):
            await pipeline._build_golang_plashets("1.22.9", [9])

    @patch("pyartcd.pipelines.update_golang.jenkins")
    @patch("pyartcd.pipelines.update_golang.KonfluxDb")
    async def test_dry_run_passes_dry_run_flag(self, mock_konflux_db, mock_jenkins):
        pipeline = self._make_pipeline(dry_run=True)
        mock_jenkins.start_build_plashets.return_value = "SUCCESS"

        await pipeline._build_golang_plashets("1.22.9", [9])

        mock_jenkins.start_build_plashets.assert_called_once()
        self.assertTrue(mock_jenkins.start_build_plashets.call_args.kwargs["dry_run"])


class TestMonobranchDispatch(IsolatedAsyncioTestCase):
    """Test that doozer group and image methods work with monobranch"""

    def _make_pipeline(self):
        mock_runtime = Mock(dry_run=False, working_dir=Path("/tmp/working"))
        mock_runtime.new_slack_client.return_value = Mock()
        pipeline = UpdateGolangPipeline(
            runtime=mock_runtime,
            cves=None,
            force_update_tracker=False,
            go_nvrs=["golang-1.22.9-1.el9"],
            art_jira="ART-1234",
            tag_builds=True,
        )
        _set_hosts(pipeline, "4.18")
        return pipeline

    def test_doozer_group_uses_monobranch(self):
        pipeline = self._make_pipeline()
        group, image_key = pipeline._get_doozer_group_and_image(9, "1.22.9")
        self.assertEqual(group, "golang")
        self.assertEqual(image_key, "openshift-golang-builder-1-22.rhel9")

    def test_doozer_var_args_with_monobranch(self):
        pipeline = self._make_pipeline()
        args = pipeline._get_doozer_var_args(8)
        self.assertEqual(args, ['--var', 'MAJOR=4', '--var', 'MINOR=18', '--var', 'GOLANG_PLASHET_PREFIX=golang'])


# Live ocp-build-data values of 2026-12-11 (origin/openshift-X.Y:group.yml, active phases only), after
# ocp-build-data#15268 moved 4.21's RPM buildroot to 1.25.
ACTIVE_GOLANG_VARS = {
    "4.19": {"GO_LATEST": "1.23", "GO_EXTRA": "1.24"},
    "4.20": {"GO_LATEST": "1.24", "GO_EXTRA": "1.25"},
    "4.21": {"GO_LATEST": "1.24", "GO_EXTRA": "1.25", "GO_RPM_BUILDROOT": "1.25"},
    "4.22": {"GO_LATEST": "1.26", "GO_EXTRA": "1.25"},
    "4.23": {"GO_LATEST": "1.26", "GO_EXTRA": "1.26"},
    "5.0": {"GO_LATEST": "1.26", "GO_EXTRA": "1.26"},
    "5.1": {"GO_LATEST": "1.26", "GO_EXTRA": "1.26"},
    "5.2": {"GO_LATEST": "1.26", "GO_EXTRA": "1.27"},
}
# 2026-12-01 snapshot, before ocp-build-data#15268: golang 1.25 was GO_EXTRA only.
PRE_15268_GOLANG_VARS = {
    **ACTIVE_GOLANG_VARS,
    "4.21": {"GO_LATEST": "1.24", "GO_EXTRA": "1.25"},
    "5.2": {"GO_LATEST": "1.26", "GO_EXTRA": "1.26"},
}
# Brew had rhaos-X.Y-rhel-{8,9,10}-golang signing tags up to 5.0 on 2026-12-01; 5.1 and 5.2 had none.
SIGNING_TAG_VERSIONS = {"4.19", "4.20", "4.21", "4.22", "4.23", "5.0"}


def _group_yml(phase, **go_vars):
    lines = [] if phase is None else ["software_lifecycle:", f"  phase: {phase}"]
    lines.append("vars:")
    lines.extend(f"  {name}: {value}" for name, value in go_vars.items())
    return "\n".join(lines).encode()


def _mock_build_data_repo(branches):
    repo = Mock()
    repo.get_git_matching_refs.return_value = [Mock(ref=f"refs/heads/{branch}") for branch in branches]
    repo.get_contents.side_effect = lambda path, ref: Mock(decoded_content=branches[ref])
    return repo


class TestActiveGolangTargets(unittest.TestCase):
    def test_get_active_ocp_golang_vars_keeps_only_active_phases(self):
        repo = _mock_build_data_repo(
            {
                "openshift-4.11": _group_yml("eol", GO_LATEST="1.19"),
                "openshift-4.18": _group_yml("extended-support", GO_LATEST="1.22", GO_EXTRA="1.23"),
                "openshift-4.21": _group_yml("release", GO_LATEST="1.24", GO_EXTRA="1.25"),
                "openshift-4.23": _group_yml("signing", GO_LATEST="1.26", GO_EXTRA="1.26"),
                "openshift-5.2": _group_yml("pre-release", GO_LATEST="1.26", GO_RPM_BUILDROOT="1.27"),
                "openshift-4.5": _group_yml(None, GO_LATEST="1.15"),
                "openshift-4.21-hotfix": _group_yml("release", GO_LATEST="1.99"),
            }
        )

        active_vars = get_active_ocp_golang_vars(repo)

        self.assertEqual(
            active_vars,
            {
                "4.21": {"GO_LATEST": "1.24", "GO_EXTRA": "1.25"},
                "4.23": {"GO_LATEST": "1.26", "GO_EXTRA": "1.26"},
                "5.2": {"GO_LATEST": "1.26", "GO_RPM_BUILDROOT": "1.27"},
            },
        )
        repo.get_git_matching_refs.assert_called_once_with("heads/openshift-")

    def test_get_active_ocp_golang_vars_reads_unquoted_trailing_zero(self):
        repo = _mock_build_data_repo({"openshift-4.15": _group_yml("release", GO_LATEST="1.20")})

        self.assertEqual(get_active_ocp_golang_vars(repo), {"4.15": {"GO_LATEST": "1.20"}})

    def test_get_active_ocp_golang_vars_requires_go_latest(self):
        repo = _mock_build_data_repo({"openshift-4.22": _group_yml("release", GO_EXTRA="1.25")})

        with self.assertRaisesRegex(ValueError, "GO_LATEST is not set in openshift-4.22"):
            get_active_ocp_golang_vars(repo)

    def test_get_active_ocp_golang_vars_fails_on_unreadable_group(self):
        repo = _mock_build_data_repo({"openshift-4.22": b""})
        repo.get_contents.side_effect = RuntimeError("GitHub is down")

        with self.assertRaisesRegex(RuntimeError, "GitHub is down"):
            get_active_ocp_golang_vars(repo)

    def test_roles_go_extra_only_has_no_rpm_versions(self):
        self.assertEqual(rpm_buildroot_versions("1.25", PRE_15268_GOLANG_VARS), [])
        self.assertEqual(
            ocp_golang_roles("1.25", PRE_15268_GOLANG_VARS),
            {"4.20": {"GO_EXTRA"}, "4.21": {"GO_EXTRA"}, "4.22": {"GO_EXTRA"}},
        )

    def test_rpm_versions_go_latest_shared(self):
        self.assertEqual(rpm_buildroot_versions("1.24", ACTIVE_GOLANG_VARS), ["4.20"])
        self.assertEqual(rpm_buildroot_versions("1.26", ACTIVE_GOLANG_VARS), ["4.22", "4.23", "5.0", "5.1", "5.2"])
        self.assertEqual(sorted(ocp_golang_roles("1.24", ACTIVE_GOLANG_VARS)), ["4.19", "4.20", "4.21"])

    def test_roles_keep_4_21_default_builder_on_go_1_24(self):
        self.assertEqual(ocp_golang_roles("1.24", ACTIVE_GOLANG_VARS)["4.21"], {"GO_LATEST"})
        self.assertEqual(ocp_golang_roles("1.25", ACTIVE_GOLANG_VARS)["4.21"], {"GO_EXTRA", "GO_RPM_BUILDROOT"})
        self.assertEqual(rpm_buildroot_versions("1.24", ACTIVE_GOLANG_VARS), ["4.20"])
        self.assertEqual(rpm_buildroot_versions("1.25", ACTIVE_GOLANG_VARS), ["4.21"])

    def test_get_ocp_golang_vars_ignores_phase(self):
        repo = _mock_build_data_repo(
            {"openshift-4.16": _group_yml("extended-support", GO_LATEST="1.21", GO_EXTRA="1.23", GO_PREVIOUS="1.20")}
        )

        self.assertEqual(
            get_ocp_golang_vars(repo, "4.16"),
            {"4.16": {"GO_LATEST": "1.21", "GO_EXTRA": "1.23", "GO_PREVIOUS": "1.20"}},
        )

    def test_rpm_buildroot_var_wins_over_go_latest(self):
        active_vars = {"4.21": {"GO_LATEST": "1.24", "GO_EXTRA": "1.25", "GO_RPM_BUILDROOT": "1.25"}}

        self.assertEqual(rpm_buildroot_versions("1.25", active_vars), ["4.21"])
        self.assertEqual(rpm_buildroot_versions("1.24", active_vars), [])
        self.assertEqual(ocp_golang_roles("1.25", active_vars), {"4.21": {"GO_EXTRA", "GO_RPM_BUILDROOT"}})

    def test_supported_el_versions(self):
        self.assertEqual(supported_el_versions("4.20"), {8, 9})
        self.assertEqual(supported_el_versions("4.21"), {8, 9, 10})
        self.assertEqual(supported_el_versions("5.0"), {8, 9, 10})

    def test_parse_golang_nvrs_without_ocp_version(self):
        go_version, el_nvr_map = parse_golang_nvrs(
            ["golang-1.25.14-4.el8_10", "golang-1.25.14-4.el9_6", "golang-1.25.14-2.el10"], {8, 9, 10}
        )

        self.assertEqual(go_version, "1.25.14")
        self.assertEqual(
            el_nvr_map, {8: "golang-1.25.14-4.el8_10", 9: "golang-1.25.14-4.el9_6", 10: "golang-1.25.14-2.el10"}
        )


def _new_pipeline(
    go_nvrs, tag_builds=False, assembly=DEFAULT_GOLANG_ASSEMBLY, external_golang_rpms=False, ocp_version=None
):
    runtime = Mock(dry_run=False, working_dir=Path("/tmp/working"))
    runtime.new_slack_client.return_value = Mock(bind_channel=Mock(), say_in_thread=AsyncMock())
    return UpdateGolangPipeline(
        runtime=runtime,
        cves=None,
        force_update_tracker=False,
        go_nvrs=go_nvrs,
        art_jira="ART-23699",
        tag_builds=tag_builds,
        build_system="konflux",
        external_golang_rpms=external_golang_rpms,
        assembly=assembly,
        ocp_version=ocp_version,
    )


def _mock_targets(pipeline, active_vars=None, signing_tag_versions=None):
    versions = SIGNING_TAG_VERSIONS if signing_tag_versions is None else signing_tag_versions
    pipeline._load_active_ocp_golang_vars = Mock(
        return_value=ACTIVE_GOLANG_VARS if active_vars is None else active_vars
    )
    pipeline.koji_session = Mock(logged_in=True)
    pipeline.koji_session.getTag.side_effect = lambda tag: {"name": tag} if tag.split("-")[1] in versions else None
    pipeline.koji_session.listTags.return_value = []
    pipeline.koji_session.listTagged.return_value = []
    pipeline.is_rpm_signed = Mock(return_value=False)
    pipeline._validate_golang_branch = Mock()


@patch("pyartcd.pipelines.update_golang.KonfluxDb")
class TestResolveTargets(unittest.TestCase):
    def test_go_extra_only_uses_go_scoped_prefix(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el8_10", "golang-1.25.14-4.el9_6"])
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS)

        pipeline._resolve_targets("1.25", [8, 9])

        self.assertEqual(sorted(pipeline.roles), ["4.20", "4.21", "4.22"])
        self.assertEqual(pipeline.rpm_versions, [])
        self.assertIsNone(pipeline._rpm_buildroot_major_minor)
        self.assertEqual(
            pipeline.el_targets,
            {
                8: GolangElTarget((), "4.22", "golang-1.25"),
                9: GolangElTarget((), "4.22", "golang-1.25"),
            },
        )

    def test_go_latest_uses_newest_buildroot_with_signing_tags(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.26.10-1.el9_8"])
        _mock_targets(pipeline)

        pipeline._resolve_targets("1.26", [9])

        self.assertEqual(pipeline.rpm_versions, ["4.22", "4.23", "5.0", "5.1", "5.2"])
        self.assertEqual(pipeline._rpm_buildroot_major_minor, "1.26")
        self.assertEqual(pipeline.el_targets[9], GolangElTarget(("4.22", "4.23", "5.0", "5.1", "5.2"), "5.0", "golang"))

    def test_go_1_24_el9_stays_on_4_20_and_el10_moves_to_4_21(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.24.13-17.el9_6", "golang-1.24.13-11.el10"])
        _mock_targets(pipeline)

        pipeline._resolve_targets("1.24", [9, 10])

        self.assertEqual(pipeline.rpm_versions, ["4.20"])
        self.assertEqual(pipeline.el_targets[9], GolangElTarget(("4.20",), "4.20", "golang"))
        self.assertEqual(pipeline.el_targets[10], GolangElTarget((), "4.21", "golang-1.24"))

    def test_no_ocp_version_supports_el_fails(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.24.13-11.el10"])
        _mock_targets(pipeline, active_vars={"4.20": {"GO_LATEST": "1.24", "GO_EXTRA": "1.25"}})

        with self.assertRaisesRegex(ValueError, r"supports el10 for golang 1\.24"):
            pipeline._resolve_targets("1.24", [10])

    def test_new_go_major_uses_newest_active_version(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.28.0-1.el9"])
        _mock_targets(pipeline)

        pipeline._resolve_targets("1.28", [9])

        self.assertEqual(pipeline.roles, {})
        self.assertEqual(pipeline.rpm_versions, [])
        self.assertEqual(pipeline.el_targets[9], GolangElTarget((), "5.0", "golang-1.28"))

    def test_external_rpms_keep_shared_prefix(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el9_6"], external_golang_rpms=True)
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS)

        pipeline._resolve_targets("1.25", [9])

        self.assertEqual(pipeline.el_targets[9].plashet_prefix, "golang")

    def test_test_assembly_does_not_need_signing_tags(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el9_6"], assembly="test")
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS, signing_tag_versions=set())
        pipeline._resolve_targets("1.25", [9])

        pipeline._require_signing_tags()

    def test_signing_tags_only_checked_for_requested_el_versions(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el8_10", "golang-1.25.14-4.el9_6"])
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS)
        pipeline._resolve_targets("1.25", [8, 9])
        pipeline.koji_session.getTag.side_effect = lambda tag: {"name": tag} if "-rhel-8-" in tag else None

        pipeline._require_signing_tags({8})
        with self.assertRaisesRegex(ValueError, "signing tags for el\\[9\\]"):
            pipeline._require_signing_tags()

    def test_external_rpms_do_not_need_signing_tags(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el9_6"], external_golang_rpms=True)
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS, signing_tag_versions=set())

        pipeline._resolve_targets("1.25", [9])

        self.assertEqual(pipeline.el_targets[9].plashet_version, "4.22")

    def test_go_1_24_el8_el9_el10_resolved_per_rhel_version(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.24.13-17.el8_10", "golang-1.24.13-17.el9_6", "golang-1.24.13-11.el10"])
        _mock_targets(pipeline)

        pipeline._resolve_targets("1.24", [8, 9, 10])

        self.assertEqual(pipeline.roles, {"4.19": {"GO_EXTRA"}, "4.20": {"GO_LATEST"}, "4.21": {"GO_LATEST"}})
        self.assertEqual(pipeline.rpm_versions, ["4.20"])
        self.assertEqual(
            pipeline.el_targets,
            {
                8: GolangElTarget(("4.20",), "4.20", "golang"),
                9: GolangElTarget(("4.20",), "4.20", "golang"),
                10: GolangElTarget((), "4.21", "golang-1.24"),
            },
        )

    def test_go_1_25_targets_4_21_rpms(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el8_10", "golang-1.25.14-4.el9_6", "golang-1.25.14-2.el10"])
        _mock_targets(pipeline)

        pipeline._resolve_targets("1.25", [8, 9, 10])

        self.assertEqual(
            pipeline.roles, {"4.20": {"GO_EXTRA"}, "4.21": {"GO_EXTRA", "GO_RPM_BUILDROOT"}, "4.22": {"GO_EXTRA"}}
        )
        self.assertEqual(pipeline.rpm_versions, ["4.21"])
        self.assertEqual(
            pipeline.el_targets, {el_v: GolangElTarget(("4.21",), "4.21", "golang") for el_v in (8, 9, 10)}
        )

    def test_go_without_el10_role_hosts_el10_on_newest_signing_version(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.23.10-24.el10"])
        _mock_targets(pipeline)

        pipeline._resolve_targets("1.23", [10])

        self.assertEqual(pipeline.el_targets, {10: GolangElTarget((), "5.0", "golang-1.23")})


@patch("pyartcd.pipelines.update_golang.KonfluxDb")
class TestGolangBranchValidation(unittest.TestCase):
    def _repo(self, assemblies_enabled=True, images=()):
        repo = Mock()

        def get_contents(path, ref):
            if path == "group.yml":
                return Mock(decoded_content=f"assemblies:\n  enabled: {str(assemblies_enabled).lower()}\n".encode())
            if path in images:
                return Mock(decoded_content=b"")
            raise UnknownObjectException(404, {"message": "Not Found"}, {})

        repo.get_contents.side_effect = get_contents
        return repo

    def test_requires_assemblies_enabled(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.8-1.el9"])
        pipeline._get_ocp_build_data_repo_and_branch = Mock(return_value=(self._repo(False), "golang"))

        with self.assertRaisesRegex(ValueError, "Assemblies are not enabled.*golang"):
            pipeline._validate_golang_branch("1.25.8", [])

    def test_accepts_existing_builder_metadata(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.8-1.el9"])
        repo = self._repo(images={"images/openshift-golang-builder-1-25.rhel9.yml"})
        pipeline._get_ocp_build_data_repo_and_branch = Mock(return_value=(repo, "golang"))

        pipeline._validate_golang_branch("1.25.8", [9])

        repo.get_contents.assert_any_call("images/openshift-golang-builder-1-25.rhel9.yml", ref="golang")

    def test_unknown_builder_metadata_rejected(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.99.0-1.el9"])
        pipeline._get_ocp_build_data_repo_and_branch = Mock(return_value=(self._repo(), "golang"))

        with self.assertRaisesRegex(ValueError, r"has no images/openshift-golang-builder-1-99\.rhel9\.yml"):
            pipeline._validate_golang_branch("1.99.0", [9])


@patch("pyartcd.pipelines.update_golang.KonfluxDb")
class TestGoScopedPlashetHelpers(IsolatedAsyncioTestCase):
    async def test_tag_build_refuses_without_rpm_buildroot(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.20.12-2.el8"], tag_builds=True)
        pipeline.koji_session = Mock()

        with self.assertRaises(RuntimeError):
            await pipeline.tag_build(8, "golang-1.20.12-2.el8", "4.16")

        pipeline.koji_session.tagBuild.assert_not_called()

    async def test_tag_build_refuses_mismatched_major_minor(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el9"], tag_builds=True)
        pipeline.koji_session = Mock()
        _set_hosts(pipeline, "4.21")
        pipeline._rpm_buildroot_major_minor = "1.24"

        with self.assertRaises(RuntimeError):
            await pipeline.tag_build(9, "golang-1.25.14-4.el9", "4.21")

        pipeline.koji_session.tagBuild.assert_not_called()

    async def test_tag_build_refuses_non_buildroot_version(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.24.13-17.el9_6"], tag_builds=True)
        pipeline.koji_session = Mock()
        _set_hosts(pipeline, "4.20")
        pipeline._rpm_buildroot_major_minor = "1.24"

        with self.assertRaisesRegex(RuntimeError, r"rhaos-4\.21-rhel-9-override"):
            await pipeline.tag_build(9, "golang-1.24.13-17.el9_6", "4.21")

        pipeline.koji_session.tagBuild.assert_not_called()

    async def test_tag_build_refuses_el_without_buildroot_on_that_version(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.24.13-17.el9_6", "golang-1.24.13-11.el10"], tag_builds=True)
        pipeline.koji_session = Mock()
        pipeline.el_targets = {
            9: GolangElTarget(("4.20",), "4.20", "golang"),
            10: GolangElTarget((), "4.21", "golang-1.24"),
        }
        pipeline._rpm_buildroot_major_minor = "1.24"

        with self.assertRaisesRegex(RuntimeError, r"rhaos-4\.20-rhel-10-override"):
            await pipeline.tag_build(10, "golang-1.24.13-11.el10", "4.20")
        pipeline.koji_session.tagBuild.assert_not_called()

    async def test_ensure_signed_requires_resolved_version(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el9_6"])
        pipeline.koji_session = Mock()

        with self.assertRaisesRegex(RuntimeError, "no OCP version was resolved"):
            await pipeline.ensure_signed(9, "golang-1.25.14-4.el9_6")

        pipeline.koji_session.tagBuild.assert_not_called()

    def test_doozer_var_args_carry_plashet_prefix(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el9_6"])
        _set_hosts(pipeline, "4.16")
        self.assertEqual(
            pipeline._get_doozer_var_args(9),
            ['--var', 'MAJOR=4', '--var', 'MINOR=16', '--var', 'GOLANG_PLASHET_PREFIX=golang'],
        )

        _set_hosts(pipeline, "5.0", "golang-1.25", rpm_versions=())
        self.assertEqual(
            pipeline._get_doozer_var_args(9),
            ['--var', 'MAJOR=5', '--var', 'MINOR=0', '--var', 'GOLANG_PLASHET_PREFIX=golang-1.25'],
        )

    def test_content_repo_url_suffix_uses_go_scoped_prefix(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el9_6"])
        _set_hosts(pipeline, "4.22", "golang-1.25", rpm_versions=())

        self.assertEqual(
            pipeline.get_content_repo_url_suffix(9), "/pub/RHOCP/plashets/4.22/stream/golang-1.25-el9/latest"
        )

    def test_verify_golang_builder_repo_requires_prefix_placeholder(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el9_6"])
        _set_hosts(pipeline, "4.22", "golang-1.25", rpm_versions=())
        base = "https://example.com/pub/RHOCP/plashets/{MAJOR}.{MINOR}/{runtime_assembly}"
        for segment, error in (("{GOLANG_PLASHET_PREFIX}-el9", None), ("golang-el9", "GOLANG_PLASHET_PREFIX")):
            with self.subTest(segment=segment):
                repo = Mock()
                repo.get_contents.return_value = Mock(
                    decoded_content=(
                        f"repos:\n  rhel-9-golang-rpms:\n    conf:\n      baseurl:\n"
                        f"        x86_64: {base}/{segment}/latest/x86_64/os/\n"
                    ).encode()
                )
                pipeline._get_ocp_build_data_repo_and_branch = Mock(return_value=(repo, "golang"))
                if error:
                    with self.assertRaisesRegex(ValueError, error):
                        pipeline.verify_golang_builder_repo(9, "1.25.14")
                else:
                    pipeline.verify_golang_builder_repo(9, "1.25.14")

    @patch("pyartcd.pipelines.update_golang.jenkins")
    async def test_build_golang_plashets_forwards_override_nvrs_per_el(self, mock_jenkins, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el8_10", "golang-1.25.14-4.el9_6"])
        pipeline.el_targets = {
            8: GolangElTarget((), "4.20", "golang-1.25"),
            9: GolangElTarget((), "4.22", "golang-1.25"),
        }
        mock_jenkins.start_build_plashets.return_value = "SUCCESS"

        await pipeline._build_golang_plashets(
            "1.25.14", [8, 9], override_nvrs={8: "golang-1.25.14-4.el8_10", 9: "golang-1.25.14-4.el9_6"}
        )
        await pipeline._build_golang_plashets("1.25.14", [9])

        calls = mock_jenkins.start_build_plashets.call_args_list
        self.assertEqual([c.kwargs["version"] for c in calls], ["4.20", "4.22", "4.22"])
        self.assertEqual(
            [c.kwargs["override_nvrs"] for c in calls],
            [["golang-1.25.14-4.el8_10"], ["golang-1.25.14-4.el9_6"], None],
        )

    async def test_go_scoped_plashet_test_assembly_requires_signed_rpms(self, mock_konflux_db):
        pipeline = _new_pipeline(["golang-1.25.14-4.el9_6"], assembly="test")
        _set_hosts(pipeline, "4.22")
        pipeline.is_rpm_signed = Mock(return_value=False)
        pipeline._build_golang_plashets = AsyncMock()

        with self.assertRaisesRegex(ValueError, "needs .*golang-1.25.14-4.el9_6.* to be signed already"):
            await pipeline._build_go_scoped_plashets("1.25.14", {9: "golang-1.25.14-4.el9_6"})

        pipeline._build_golang_plashets.assert_not_awaited()


@patch("pyartcd.pipelines.update_golang.kinit", new_callable=AsyncMock)
@patch("pyartcd.pipelines.update_golang.move_golang_bugs", new_callable=AsyncMock)
@patch("pyartcd.pipelines.update_golang.KonfluxDb")
@patch.dict(os.environ, {"BUILD_ID": ""})
class TestVersionAgnosticRun(IsolatedAsyncioTestCase):
    def _builder(self, go_version, el_v):
        return Mock(nvr=f"openshift-golang-builder-container-v{go_version}-202612010000.p0.el{el_v}")

    async def test_run_913_replay_go_extra_never_tags_buildroots(self, mock_konflux_db, move_bugs, mock_kinit):
        """golang-builder #913 tagged golang-1.25.14-4 into rhaos-4.21-rhel-{8,9}-override although 4.21 builds RPMs
        with 1.24. A GO_EXTRA-only version must only reach -golang signing tags and a go-scoped plashet."""
        nvrs = {8: "golang-1.25.14-4.el8_10", 9: "golang-1.25.14-4.el9_6"}
        pipeline = _new_pipeline(list(nvrs.values()), tag_builds=True)
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS)
        pipeline.process_build = AsyncMock(return_value=True)
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.verify_golang_builder_repo = Mock()
        pipeline._rebase_and_build_konflux = AsyncMock()
        builders = {el_v: self._builder("1.25.14", el_v) for el_v in nvrs}
        pipeline.get_existing_builders_konflux = AsyncMock(side_effect=[{}, builders])

        await pipeline.run()

        pipeline.process_build.assert_not_awaited()
        tagged = [c.args for c in pipeline.koji_session.tagBuild.call_args_list]
        self.assertEqual(tagged, [("rhaos-4.22-rhel-8-golang", nvrs[8]), ("rhaos-4.22-rhel-9-golang", nvrs[9])])
        pipeline._build_golang_plashets.assert_awaited_once_with("1.25.14", nvrs.keys(), override_nvrs=nvrs)
        self.assertEqual({t.plashet_version for t in pipeline.el_targets.values()}, {"4.22"})
        self.assertEqual({t.plashet_prefix for t in pipeline.el_targets.values()}, {"golang-1.25"})
        pipeline._rebase_and_build_konflux.assert_has_awaits([call(8, "1.25.14", nvrs[8]), call(9, "1.25.14", nvrs[9])])
        self.assertEqual([c.kwargs["ocp_version"] for c in move_bugs.await_args_list], ["4.20", "4.21", "4.22"])
        pipeline._slack_client.bind_channel.assert_called_once_with("#art-release")

    async def test_run_validates_builder_metadata_only_for_missing_el_versions(
        self, mock_konflux_db, move_bugs, mock_kinit
    ):
        """Missing images/*.yml for an el version that already has an existing builder must not abort the run."""
        nvrs = {8: "golang-1.25.14-4.el8_10", 9: "golang-1.25.14-4.el9_6"}
        pipeline = _new_pipeline(list(nvrs.values()), tag_builds=True)
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS)
        pipeline.process_build = AsyncMock(return_value=True)
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.verify_golang_builder_repo = Mock()
        pipeline._rebase_and_build_konflux = AsyncMock()
        existing_builder_9 = {9: self._builder("1.25.14", 9)}
        pipeline.get_existing_builders_konflux = AsyncMock(
            side_effect=[existing_builder_9, {**existing_builder_9, 8: self._builder("1.25.14", 8)}]
        )

        await pipeline.run()

        pipeline._validate_golang_branch.assert_has_calls([call("1.25.14", ()), call("1.25.14", {8})])
        pipeline._rebase_and_build_konflux.assert_awaited_once_with(8, "1.25.14", nvrs[8])

    async def test_run_go_extra_verifies_data_before_building_plashets(self, mock_konflux_db, move_bugs, mock_kinit):
        pipeline = _new_pipeline(["golang-1.25.11-1.el8_10"])
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS)
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.verify_golang_builder_repo = Mock(side_effect=ValueError("Content repo URLs do not look correct"))
        pipeline._rebase_and_build_konflux = AsyncMock()
        pipeline.get_existing_builders_konflux = AsyncMock(return_value={})

        with self.assertRaisesRegex(ValueError, "do not look correct"):
            await pipeline.run()

        pipeline._build_golang_plashets.assert_not_awaited()
        pipeline._rebase_and_build_konflux.assert_not_awaited()
        pipeline.koji_session.tagBuild.assert_not_called()

    async def test_run_go_extra_reuses_existing_builder(self, mock_konflux_db, move_bugs, mock_kinit):
        pipeline = _new_pipeline(["golang-1.25.11-1.el8_10"])
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS)
        pipeline.process_build = AsyncMock()
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.get_existing_builders_konflux = AsyncMock(return_value={8: self._builder("1.25.11", 8)})

        await pipeline.run()

        pipeline.process_build.assert_not_awaited()
        pipeline._build_golang_plashets.assert_not_awaited()
        pipeline.koji_session.tagBuild.assert_not_called()
        pipeline.get_existing_builders_konflux.assert_awaited_once_with({8: "golang-1.25.11-1.el8_10"}, "1.25.11")
        self.assertEqual(move_bugs.await_count, 3)

    async def test_run_no_signing_tags_reuses_all_existing_builders(self, mock_konflux_db, move_bugs, mock_kinit):
        """No signing tags anywhere is fine when every builder already exists: no plashet ever gets built."""
        nvrs = {8: "golang-1.25.11-1.el8_10", 9: "golang-1.25.11-1.el9_6"}
        pipeline = _new_pipeline(list(nvrs.values()))
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS, signing_tag_versions=set())
        pipeline.process_build = AsyncMock()
        pipeline._build_golang_plashets = AsyncMock()
        pipeline._build_go_scoped_plashets = AsyncMock()
        builders = {el_v: self._builder("1.25.11", el_v) for el_v in nvrs}
        pipeline.get_existing_builders_konflux = AsyncMock(return_value=builders)

        await pipeline.run()

        pipeline.process_build.assert_not_awaited()
        pipeline._build_golang_plashets.assert_not_awaited()
        pipeline._build_go_scoped_plashets.assert_not_awaited()
        pipeline.koji_session.tagBuild.assert_not_called()

    async def test_run_go_extra_no_signing_tags_builder_missing_raises(self, mock_konflux_db, move_bugs, mock_kinit):
        pipeline = _new_pipeline(["golang-1.25.11-1.el8_10"])
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS, signing_tag_versions=set())
        pipeline._build_golang_plashets = AsyncMock()
        pipeline._build_go_scoped_plashets = AsyncMock()
        pipeline.verify_golang_builder_repo = Mock()
        pipeline.get_existing_builders_konflux = AsyncMock(return_value={})

        with self.assertRaisesRegex(ValueError, "signing tags"):
            await pipeline.run()

        pipeline._build_golang_plashets.assert_not_awaited()
        pipeline._build_go_scoped_plashets.assert_not_awaited()

    async def test_run_verifies_and_builds_go_scoped_plashets_only_for_missing_el(
        self, mock_konflux_db, move_bugs, mock_kinit
    ):
        """EL9's builder already exists: it must never be re-verified, and the go-scoped plashet
        forced in by the missing-builder path must only cover the actually-missing EL8."""
        nvrs = {8: "golang-1.25.11-1.el8_10", 9: "golang-1.25.11-1.el9_6"}
        pipeline = _new_pipeline(list(nvrs.values()))
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS)
        pipeline._build_go_scoped_plashets = AsyncMock()
        pipeline._rebase_and_build_konflux = AsyncMock()

        def _verify(el_v, go_version):
            if el_v == 9:
                raise AssertionError("verify_golang_builder_repo must not be called for el9")

        pipeline.verify_golang_builder_repo = Mock(side_effect=_verify)
        builder9 = self._builder("1.25.11", 9)
        builder8 = self._builder("1.25.11", 8)
        pipeline.get_existing_builders_konflux = AsyncMock(side_effect=[{9: builder9}, {8: builder8, 9: builder9}])

        await pipeline.run()

        pipeline.verify_golang_builder_repo.assert_called_once_with(8, "1.25.11")
        pipeline._build_go_scoped_plashets.assert_awaited_once_with("1.25.11", {8: nvrs[8]})
        pipeline._rebase_and_build_konflux.assert_awaited_once_with(8, "1.25.11", nvrs[8])

    async def test_run_go_extra_external_rpms_skip_plashets(self, mock_konflux_db, move_bugs, mock_kinit):
        pipeline = _new_pipeline(["golang-1.25.11-1.el8_10"], external_golang_rpms=True)
        _mock_targets(pipeline, active_vars=PRE_15268_GOLANG_VARS)
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.verify_golang_builder_repo = Mock()
        pipeline._rebase_and_build_konflux = AsyncMock()
        pipeline.get_existing_builders_konflux = AsyncMock(side_effect=[{}, {8: self._builder("1.25.11", 8)}])

        await pipeline.run()

        pipeline._build_golang_plashets.assert_not_awaited()
        pipeline.verify_golang_builder_repo.assert_not_called()
        pipeline.koji_session.tagBuild.assert_not_called()
        self.assertEqual(pipeline.el_targets[8].plashet_prefix, "golang")
        pipeline._rebase_and_build_konflux.assert_awaited_once_with(8, "1.25.11", "golang-1.25.11-1.el8_10")

    @patch("pyartcd.pipelines.update_golang.is_available", new_callable=AsyncMock, return_value=True)
    @patch("pyartcd.pipelines.update_golang.is_latest", return_value=False)
    async def test_run_go_1_24_el9_tags_only_4_20(
        self, mock_is_latest, mock_is_available, mock_konflux_db, move_bugs, mock_kinit
    ):
        nvr = "golang-1.24.13-17.el9_6"
        pipeline = _new_pipeline([nvr], tag_builds=True)
        _mock_targets(pipeline)
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.get_existing_builders_konflux = AsyncMock(return_value={9: self._builder("1.24.13", 9)})

        await pipeline.run()

        tags = sorted(c.args[0] for c in pipeline.koji_session.tagBuild.call_args_list)
        self.assertEqual(tags, ["rhaos-4.20-rhel-9-golang", "rhaos-4.20-rhel-9-override"])
        pipeline._build_golang_plashets.assert_awaited_once_with("1.24.13", {9: nvr}.keys(), override_nvrs={9: nvr})
        self.assertEqual(pipeline.el_targets[9].plashet_version, "4.20")
        self.assertEqual([c.kwargs["ocp_version"] for c in move_bugs.await_args_list], ["4.19", "4.20", "4.21"])

    async def test_run_rpm_only_buildroot_skips_builder_images(self, mock_konflux_db, move_bugs, mock_kinit):
        nvr = "golang-1.26.5-1.el9"
        pipeline = _new_pipeline([nvr], tag_builds=True)
        _mock_targets(pipeline, active_vars={"4.21": {"GO_LATEST": "1.24", "GO_RPM_BUILDROOT": "1.26"}})
        pipeline.process_build = AsyncMock(return_value=True)
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.get_existing_builders_konflux = AsyncMock()

        await pipeline.run()

        pipeline.process_build.assert_awaited_once_with(9, nvr, "4.21")
        pipeline._build_golang_plashets.assert_awaited_once()
        pipeline.get_existing_builders_konflux.assert_not_awaited()
        pipeline._validate_golang_branch.assert_called_once_with("1.26.5", ())

    async def test_run_includes_el10_builders(self, mock_konflux_db, move_bugs, mock_kinit):
        for els in ([10], [9, 10]):
            with self.subTest(els=els):
                rpm_nvrs = {el: f"golang-1.26.5-1.el{el}" for el in els}
                pipeline = _new_pipeline(list(rpm_nvrs.values()))
                _mock_targets(pipeline)
                pipeline.process_build = AsyncMock(return_value=True)
                pipeline._build_golang_plashets = AsyncMock()
                records = {el: self._builder("1.26.5", el) for el in els}
                pipeline.get_existing_builders_konflux = AsyncMock(side_effect=[{}, records])
                pipeline.verify_golang_builder_repo = Mock()
                pipeline._rebase_and_build_konflux = AsyncMock()

                await pipeline.run()

                self.assertEqual(
                    pipeline.process_build.await_args_list,
                    [call(el, nvr, v) for v in pipeline.rpm_versions for el, nvr in rpm_nvrs.items()],
                )
                self.assertEqual({t.plashet_version for t in pipeline.el_targets.values()}, {"5.0"})
                self.assertEqual(list(pipeline._build_golang_plashets.await_args.args[1]), els)
                pipeline.verify_golang_builder_repo.assert_has_calls([call(el, "1.26.5") for el in els])
                pipeline._rebase_and_build_konflux.assert_has_awaits(
                    [call(el, "1.26.5", nvr) for el, nvr in rpm_nvrs.items()]
                )

    async def test_run_test_assembly_skips_production_operations(self, mock_konflux_db, move_bugs, mock_kinit):
        pipeline = _new_pipeline(["golang-1.26.5-1.el8"], assembly="test")
        _mock_targets(pipeline)
        pipeline.process_build = AsyncMock(return_value=True)
        pipeline._build_go_scoped_plashets = AsyncMock()
        builder = Mock(nvr="openshift-golang-builder-container-v1.26.5-202608071200.p0.assembly.test.el8")
        pipeline.get_existing_builders_konflux = AsyncMock(return_value={8: builder})

        await pipeline.run()

        # A test assembly must never tag RPMs into a production buildroot override tag, even
        # when it happens to match an active RPM buildroot's golang major.minor.
        pipeline.process_build.assert_not_awaited()
        pipeline._build_go_scoped_plashets.assert_awaited_once()
        pipeline.koji_session.tagBuild.assert_not_called()
        move_bugs.assert_not_awaited()

    async def test_run_test_assembly_never_tags_production_buildroot(self, mock_konflux_db, move_bugs, mock_kinit):
        """Regression test for a test-assembly run that would otherwise write to a production
        -override buildroot tag when tag_builds is set and the NVR isn't yet the buildroot's latest."""
        nvr = "golang-1.26.5-1.el8"
        pipeline = _new_pipeline([nvr], tag_builds=True, assembly="test")
        _mock_targets(pipeline)
        pipeline.is_rpm_signed = Mock(return_value=True)
        pipeline._build_golang_plashets = AsyncMock()
        builder = Mock(nvr="openshift-golang-builder-container-v1.26.5-202608071200.p0.assembly.test.el8")
        pipeline.get_existing_builders_konflux = AsyncMock(return_value={8: builder})

        with patch("pyartcd.pipelines.update_golang.is_latest", return_value=False):
            await pipeline.run()

        pipeline.koji_session.tagBuild.assert_not_called()

    async def test_run_new_go_major_builds_builder_without_tagging(self, mock_konflux_db, move_bugs, mock_kinit):
        nvr = "golang-1.28.0-1.el9"
        pipeline = _new_pipeline([nvr], tag_builds=True)
        _mock_targets(pipeline)
        pipeline.process_build = AsyncMock()
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.verify_golang_builder_repo = Mock()
        pipeline._rebase_and_build_konflux = AsyncMock()
        pipeline.get_existing_builders_konflux = AsyncMock(side_effect=[{}, {9: self._builder("1.28.0", 9)}])

        await pipeline.run()

        pipeline.process_build.assert_not_awaited()
        self.assertEqual(
            [c.args for c in pipeline.koji_session.tagBuild.call_args_list], [("rhaos-5.0-rhel-9-golang", nvr)]
        )
        pipeline._build_golang_plashets.assert_awaited_once_with("1.28.0", {9: nvr}.keys(), override_nvrs={9: nvr})
        self.assertEqual(pipeline.el_targets[9].plashet_prefix, "golang-1.28")
        move_bugs.assert_not_awaited()


@patch("pyartcd.pipelines.update_golang.kinit", new_callable=AsyncMock)
@patch("pyartcd.pipelines.update_golang.move_golang_bugs", new_callable=AsyncMock)
@patch("pyartcd.pipelines.update_golang.KonfluxDb")
@patch.dict(os.environ, {"BUILD_ID": ""})
class TestMerged421GolangConfig(IsolatedAsyncioTestCase):
    """4.21 after ocp-build-data#15268: GO_LATEST 1.24, GO_EXTRA 1.25, GO_RPM_BUILDROOT 1.25."""

    def _builder(self, go_version, el_v):
        return Mock(nvr=f"openshift-golang-builder-container-v{go_version}-202612110000.p0.el{el_v}")

    @patch("pyartcd.pipelines.update_golang.is_available", new_callable=AsyncMock, return_value=True)
    @patch("pyartcd.pipelines.update_golang.is_latest", return_value=False)
    async def test_run_go_1_24_tags_4_20_and_scopes_el10_to_4_21(
        self, mock_is_latest, mock_is_available, mock_konflux_db, move_bugs, mock_kinit
    ):
        nvrs = {8: "golang-1.24.13-17.el8_10", 9: "golang-1.24.13-17.el9_6", 10: "golang-1.24.13-11.el10"}
        pipeline = _new_pipeline(list(nvrs.values()), tag_builds=True)
        _mock_targets(pipeline)
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.verify_golang_builder_repo = Mock()
        pipeline._rebase_and_build_konflux = AsyncMock()
        existing = {8: self._builder("1.24.13", 8), 9: self._builder("1.24.13", 9)}
        pipeline.get_existing_builders_konflux = AsyncMock(
            side_effect=[existing, {**existing, 10: self._builder("1.24.13", 10)}]
        )

        await pipeline.run()

        tags = sorted(c.args[0] for c in pipeline.koji_session.tagBuild.call_args_list)
        self.assertEqual(
            tags,
            [
                "rhaos-4.20-rhel-8-golang",
                "rhaos-4.20-rhel-8-override",
                "rhaos-4.20-rhel-9-golang",
                "rhaos-4.20-rhel-9-override",
                "rhaos-4.21-rhel-10-golang",
            ],
        )
        self.assertEqual(
            pipeline._build_golang_plashets.await_args_list,
            [
                call("1.24.13", {8: nvrs[8], 9: nvrs[9]}.keys(), override_nvrs={8: nvrs[8], 9: nvrs[9]}),
                call("1.24.13", {10: nvrs[10]}.keys(), override_nvrs={10: nvrs[10]}),
            ],
        )
        pipeline._rebase_and_build_konflux.assert_awaited_once_with(10, "1.24.13", nvrs[10])
        self.assertEqual(
            pipeline._get_doozer_var_args(10),
            ['--var', 'MAJOR=4', '--var', 'MINOR=21', '--var', 'GOLANG_PLASHET_PREFIX=golang-1.24'],
        )
        self.assertEqual(
            pipeline._get_doozer_var_args(9),
            ['--var', 'MAJOR=4', '--var', 'MINOR=20', '--var', 'GOLANG_PLASHET_PREFIX=golang'],
        )
        self.assertEqual([c.kwargs["ocp_version"] for c in move_bugs.await_args_list], ["4.19", "4.20", "4.21"])

    async def test_run_go_1_24_el10_only_signs_on_4_21_without_tagging_its_buildroot(
        self, mock_konflux_db, move_bugs, mock_kinit
    ):
        nvr = "golang-1.24.13-11.el10"
        pipeline = _new_pipeline([nvr], tag_builds=True)
        _mock_targets(pipeline)
        pipeline.process_build = AsyncMock()
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.verify_golang_builder_repo = Mock()
        pipeline._rebase_and_build_konflux = AsyncMock()
        pipeline.get_existing_builders_konflux = AsyncMock(side_effect=[{}, {10: self._builder("1.24.13", 10)}])

        await pipeline.run()

        pipeline.process_build.assert_not_awaited()
        self.assertEqual(
            [c.args for c in pipeline.koji_session.tagBuild.call_args_list], [("rhaos-4.21-rhel-10-golang", nvr)]
        )
        pipeline._build_golang_plashets.assert_awaited_once_with("1.24.13", {10: nvr}.keys(), override_nvrs={10: nvr})
        self.assertEqual(pipeline.el_targets, {10: GolangElTarget((), "4.21", "golang-1.24")})

    @patch("pyartcd.pipelines.update_golang.is_available", new_callable=AsyncMock, return_value=True)
    @patch("pyartcd.pipelines.update_golang.is_latest", return_value=False)
    async def test_run_go_1_25_tags_only_4_21_and_leaves_build_data_alone(
        self, mock_is_latest, mock_is_available, mock_konflux_db, move_bugs, mock_kinit
    ):
        nvrs = {8: "golang-1.25.14-4.el8_10", 9: "golang-1.25.14-4.el9_6", 10: "golang-1.25.14-2.el10"}
        pipeline = _new_pipeline(list(nvrs.values()), tag_builds=True)
        _mock_targets(pipeline)
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.get_existing_builders_konflux = AsyncMock(
            return_value={el_v: self._builder("1.25.14", el_v) for el_v in nvrs}
        )

        with patch("pyartcd.pipelines.update_golang.get_github_client_for_org") as github_client:
            await pipeline.run()

        override_tags = sorted(
            c.args[0] for c in pipeline.koji_session.tagBuild.call_args_list if c.args[0].endswith("-override")
        )
        self.assertEqual(
            override_tags, ["rhaos-4.21-rhel-10-override", "rhaos-4.21-rhel-8-override", "rhaos-4.21-rhel-9-override"]
        )
        self.assertTrue(all(c.args[0].startswith("rhaos-4.21-") for c in pipeline.koji_session.tagBuild.call_args_list))
        pipeline._build_golang_plashets.assert_awaited_once_with("1.25.14", nvrs.keys(), override_nvrs=nvrs)
        self.assertEqual(pipeline.roles["4.21"], {"GO_EXTRA", "GO_RPM_BUILDROOT"})
        self.assertEqual([c.kwargs["ocp_version"] for c in move_bugs.await_args_list], ["4.20", "4.21", "4.22"])
        # 4.21's default builder (rhel-9-golang, GO_LATEST 1.24) stays put: nothing reads or writes ocp-build-data.
        github_client.assert_not_called()


@patch("pyartcd.pipelines.update_golang.kinit", new_callable=AsyncMock)
@patch("pyartcd.pipelines.update_golang.move_golang_bugs", new_callable=AsyncMock)
@patch("pyartcd.pipelines.update_golang.KonfluxDb")
@patch.dict(os.environ, {"BUILD_ID": ""})
class TestExplicitOcpVersion(IsolatedAsyncioTestCase):
    def _builder(self, go_version, el_v):
        return Mock(nvr=f"openshift-golang-builder-container-v{go_version}-202612110000.p0.el{el_v}")

    def _pipeline(self, go_nvrs, ocp_version, go_vars, tag_builds=False):
        pipeline = _new_pipeline(go_nvrs, tag_builds=tag_builds, ocp_version=ocp_version)
        _mock_targets(pipeline, signing_tag_versions=SIGNING_TAG_VERSIONS | {ocp_version})
        pipeline._load_explicit_ocp_golang_vars = Mock(return_value={ocp_version: go_vars})
        return pipeline

    @patch("pyartcd.pipelines.update_golang.is_available", new_callable=AsyncMock, return_value=True)
    @patch("pyartcd.pipelines.update_golang.is_latest", return_value=False)
    async def test_explicit_4_18_tags_only_4_18_buildroot(
        self, mock_is_latest, mock_is_available, mock_konflux_db, move_bugs, mock_kinit
    ):
        nvrs = {8: "golang-1.22.12-5.el8_10", 9: "golang-1.22.12-5.el9_4"}
        pipeline = self._pipeline(list(nvrs.values()), "4.18", {"GO_LATEST": "1.22", "GO_EXTRA": "1.23"}, True)
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.get_existing_builders_konflux = AsyncMock(
            return_value={el_v: self._builder("1.22.12", el_v) for el_v in nvrs}
        )

        await pipeline.run()

        self.assertEqual(
            sorted(c.args[0] for c in pipeline.koji_session.tagBuild.call_args_list),
            [
                "rhaos-4.18-rhel-8-golang",
                "rhaos-4.18-rhel-8-override",
                "rhaos-4.18-rhel-9-golang",
                "rhaos-4.18-rhel-9-override",
            ],
        )
        pipeline._load_active_ocp_golang_vars.assert_not_called()
        self.assertEqual([c.kwargs["ocp_version"] for c in move_bugs.await_args_list], ["4.18"])
        pipeline._slack_client.bind_channel.assert_called_once_with("4.18")

    async def test_explicit_tag_builds_rejects_non_buildroot_go(self, mock_konflux_db, move_bugs, mock_kinit):
        pipeline = self._pipeline(
            ["golang-1.24.13-17.el9_6"],
            "4.21",
            {"GO_LATEST": "1.24", "GO_EXTRA": "1.25", "GO_RPM_BUILDROOT": "1.25"},
            True,
        )

        with self.assertRaisesRegex(
            ValueError, r"must match openshift-4\.21 group\.yml GO_RPM_BUILDROOT major\.minor \(1\.25\)"
        ):
            await pipeline.run()

        pipeline.koji_session.tagBuild.assert_not_called()

    async def test_explicit_rejects_go_not_in_group_vars(self, mock_konflux_db, move_bugs, mock_kinit):
        pipeline = self._pipeline(["golang-1.25.14-4.el9_6"], "4.18", {"GO_LATEST": "1.22", "GO_EXTRA": "1.23"})

        with self.assertRaisesRegex(ValueError, "must match one of openshift-4.18 group.yml vars"):
            await pipeline.run()

    async def test_explicit_rejects_el10_before_4_21(self, mock_konflux_db, move_bugs, mock_kinit):
        pipeline = self._pipeline(["golang-1.22.12-5.el10"], "4.18", {"GO_LATEST": "1.22", "GO_EXTRA": "1.23"})

        with self.assertRaisesRegex(ValueError, "Unsupported RHEL version detected"):
            await pipeline.run()

    async def test_explicit_go_extra_with_tag_builds_rejected(self, mock_konflux_db, move_bugs, mock_kinit):
        pipeline = self._pipeline(["golang-1.23.12-3.el9_4"], "4.18", {"GO_LATEST": "1.22", "GO_EXTRA": "1.23"}, True)

        with self.assertRaisesRegex(
            ValueError, r"must match openshift-4\.18 group\.yml GO_LATEST major\.minor \(1\.22\)"
        ):
            await pipeline.run()

        pipeline.koji_session.tagBuild.assert_not_called()

    async def test_explicit_go_extra_builds_go_scoped_plashet_on_that_version(
        self, mock_konflux_db, move_bugs, mock_kinit
    ):
        nvr = "golang-1.23.12-3.el9_4"
        pipeline = self._pipeline([nvr], "4.18", {"GO_LATEST": "1.22", "GO_EXTRA": "1.23"})
        pipeline.process_build = AsyncMock()
        pipeline._build_golang_plashets = AsyncMock()
        pipeline.verify_golang_builder_repo = Mock()
        pipeline._rebase_and_build_konflux = AsyncMock()
        pipeline.get_existing_builders_konflux = AsyncMock(side_effect=[{}, {9: self._builder("1.23.12", 9)}])

        await pipeline.run()

        pipeline.process_build.assert_not_awaited()
        self.assertEqual(
            [c.args for c in pipeline.koji_session.tagBuild.call_args_list], [("rhaos-4.18-rhel-9-golang", nvr)]
        )
        pipeline._build_golang_plashets.assert_awaited_once_with("1.23.12", {9: nvr}.keys(), override_nvrs={9: nvr})
        self.assertEqual(pipeline.el_targets, {9: GolangElTarget((), "4.18", "golang-1.23")})
        self.assertEqual([c.kwargs["ocp_version"] for c in move_bugs.await_args_list], ["4.18"])


class TestUpdateGolangCli(unittest.TestCase):
    def test_deprecated_flags_are_hidden_and_build_system_defaults_to_konflux(self):
        params = {param.name: param for param in update_golang.params}

        for name in ("skip_pr", "bump_go_latest"):
            self.assertTrue(params[name].hidden, name)
            self.assertFalse(params[name].required, name)
        self.assertFalse(params["ocp_version"].hidden)
        self.assertFalse(params["ocp_version"].required)
        self.assertEqual(params["build_system"].default, "konflux")

    def test_scratch_requires_brew(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            with patch("pyartcd.pipelines.update_golang.UpdateGolangPipeline") as pipeline_class:
                result = CliRunner().invoke(
                    update_golang,
                    ["--scratch", "--art-jira", "ART-23699", "golang-1.25.14-4.el9_6"],
                    obj=Mock(spec=Runtime, dry_run=True),
                )
        finally:
            loop.close()
            asyncio.set_event_loop(None)

        self.assertNotEqual(result.exit_code, 0)
        self.assertIn("--scratch only applies to Brew image builds", result.output)
        pipeline_class.assert_not_called()

    def test_deprecated_flags_are_ignored(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            with (
                patch("pyartcd.pipelines.update_golang.UpdateGolangPipeline") as pipeline_class,
                self.assertLogs("pyartcd.pipelines.update_golang", level="WARNING") as logs,
            ):
                pipeline_class.return_value.run = AsyncMock()
                result = CliRunner().invoke(
                    update_golang,
                    [
                        "--skip-pr",
                        "--bump-go-latest",
                        "--art-jira",
                        "ART-23699",
                        "golang-1.25.14-4.el9_6",
                    ],
                    obj=Mock(spec=Runtime, dry_run=True),
                )
        finally:
            loop.close()
            asyncio.set_event_loop(None)

        self.assertEqual(result.exit_code, 0, result.output or str(result.exception))
        kwargs = pipeline_class.call_args.kwargs
        self.assertFalse({"skip_pr", "bump_go_latest"} & kwargs.keys())
        self.assertIsNone(pipeline_class.call_args.kwargs["ocp_version"])
        self.assertEqual(kwargs["build_system"], "konflux")
        self.assertEqual(kwargs["go_nvrs"], ("golang-1.25.14-4.el9_6",))
        for flag in ("--skip-pr", "--bump-go-latest"):
            self.assertTrue(any(f"{flag} is deprecated and ignored" in line for line in logs.output), flag)

    def test_ocp_version_is_passed_to_pipeline(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            with patch("pyartcd.pipelines.update_golang.UpdateGolangPipeline") as pipeline_class:
                pipeline_class.return_value.run = AsyncMock()
                result = CliRunner().invoke(
                    update_golang,
                    ["--ocp-version", "4.18", "--art-jira", "ART-23699", "golang-1.22.12-5.el9_4"],
                    obj=Mock(spec=Runtime, dry_run=True),
                )
        finally:
            loop.close()
            asyncio.set_event_loop(None)

        self.assertEqual(result.exit_code, 0, result.output or str(result.exception))
        self.assertEqual(pipeline_class.call_args.kwargs["ocp_version"], "4.18")

    def test_ocp_version_format_validated(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            with patch("pyartcd.pipelines.update_golang.UpdateGolangPipeline") as pipeline_class:
                pipeline_class.return_value.run = AsyncMock()
                result = CliRunner().invoke(
                    update_golang,
                    ["--ocp-version", "4", "--art-jira", "ART-23699", "golang-1.22.12-5.el9_4"],
                    obj=Mock(spec=Runtime, dry_run=True),
                )
        finally:
            loop.close()
            asyncio.set_event_loop(None)

        self.assertNotEqual(result.exit_code, 0)
        self.assertIn("Invalid OCP version", result.output)
        pipeline_class.assert_not_called()


if __name__ == "__main__":
    unittest.main()
