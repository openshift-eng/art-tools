import traceback
import unittest
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import elliottlib.cli.find_bugs_sweep_cli as sweep_cli
from artcommonlib.constants import SHIPMENT_DATA_URL_TEMPLATE
from artcommonlib.model import Model
from click.testing import CliRunner
from elliottlib import constants, errata
from elliottlib.bzutil import JIRABugTracker
from elliottlib.cli.common import Runtime, cli
from elliottlib.cli.find_bugs_sweep_cli import (
    FindBugsMode,
    categorize_bugs_by_type,
    extras_bugs,
    get_assembly_bug_ids,
    get_builds_by_advisory_kind,
)
from elliottlib.exceptions import ElliottFatalError
from flexmock import flexmock


class TestFindBugsMode(unittest.TestCase):
    def test_find_bugs_mode_search(self):
        config = {
            'target_release': ['4.3.0', '4.3.z'],
            'product': "product",
            'server': "server",
        }
        bug_ids = [1, 2]

        client = flexmock()
        flexmock(client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(client)
        flexmock(JIRABugTracker).should_receive("search").and_return(bug_ids)

        bug_tracker = JIRABugTracker(config)
        find_bugs = FindBugsMode(status=['foo', 'bar'], cve_only=False)
        find_bugs.include_status(['alpha'])
        find_bugs.exclude_status(['foo'])
        bugs = find_bugs.search(bug_tracker_obj=bug_tracker)
        self.assertEqual(bug_ids, bugs)

    def test_find_bugs_mode_cutoff_status_defaults_to_status(self):
        # By default, a mode's cutoff floor matches its search statuses (no behavior change for other modes).
        find_bugs = FindBugsMode(status=['MODIFIED', 'ON_QA'], cve_only=False)
        self.assertEqual(find_bugs.cutoff_status, find_bugs.status)
        self.assertEqual(find_bugs.cutoff_status, {'MODIFIED', 'ON_QA'})

    def test_find_bugs_sweep_cutoff_status_loosened(self):
        # ART-25075: the sweep searches for VERIFIED-now but accepts ON_QA-or-higher at the basis.time cutoff.
        find_bugs = sweep_cli.FindBugsSweep()
        self.assertEqual(find_bugs.status, {'VERIFIED'})
        self.assertEqual(find_bugs.cutoff_status, {'ON_QA', 'VERIFIED'})

    def test_include_status_extends_cutoff_status(self):
        # ART-25075: an explicitly included status must be accepted both in the search and at the cutoff,
        # otherwise the extra bugs would be searched but dropped by the cutoff filter.
        find_bugs = sweep_cli.FindBugsSweep()
        find_bugs.include_status(['MODIFIED'])
        self.assertIn('MODIFIED', find_bugs.status)
        self.assertIn('MODIFIED', find_bugs.cutoff_status)
        self.assertEqual(find_bugs.status, {'VERIFIED', 'MODIFIED'})
        self.assertEqual(find_bugs.cutoff_status, {'ON_QA', 'VERIFIED', 'MODIFIED'})

    def test_exclude_status_shrinks_cutoff_status(self):
        # exclude_status keeps the two sets in sync by removing from both.
        find_bugs = sweep_cli.FindBugsSweep()
        find_bugs.exclude_status(['ON_QA'])
        self.assertNotIn('ON_QA', find_bugs.cutoff_status)
        self.assertEqual(find_bugs.status, {'VERIFIED'})
        self.assertEqual(find_bugs.cutoff_status, {'VERIFIED'})


class FindBugsSweepTestCase(unittest.IsolatedAsyncioTestCase):
    def test_filter_art_managed_jira_trackers(self):
        runtime = MagicMock()
        payload_image = MagicMock(is_payload=True)
        payload_image.get_component_name.return_value = "payload-container"
        non_payload_image = MagicMock(is_payload=False)
        non_payload_image.get_component_name.return_value = "non-payload-container"
        runtime.image_metas.return_value = [payload_image, non_payload_image]

        non_tracker = flexmock(id="OCPBUGS-0", is_tracker_bug=lambda: False)
        payload_tracker = flexmock(
            id="OCPBUGS-1", is_tracker_bug=lambda: True, whiteboard_component="payload-container"
        )
        non_payload_tracker = flexmock(
            id="OCPBUGS-2", is_tracker_bug=lambda: True, whiteboard_component="non-payload-container"
        )
        filtered_image_tracker = flexmock(
            id="OCPBUGS-7", is_tracker_bug=lambda: True, whiteboard_component="unmanaged-container"
        )
        rpm_tracker = flexmock(id="OCPBUGS-3", is_tracker_bug=lambda: True, whiteboard_component="openshift-clients")
        rhcos_tracker = flexmock(id="OCPBUGS-4", is_tracker_bug=lambda: True, whiteboard_component="rhcos")
        builder_tracker = flexmock(
            id="OCPBUGS-5",
            is_tracker_bug=lambda: True,
            whiteboard_component=constants.GOLANG_BUILDER_CVE_COMPONENT,
        )
        delivery_repo_tracker = flexmock(
            id="OCPBUGS-6", is_tracker_bug=lambda: True, whiteboard_component="openshift5/payload-image-rhel9"
        )

        with patch.object(
            sweep_cli,
            "normalize_component_by_ocp_delivery_repo",
            side_effect=lambda runtime, name: "payload-container" if name.startswith("openshift5/") else name,
        ):
            actual = sweep_cli.filter_art_managed_jira_trackers(
                runtime,
                [
                    non_tracker,
                    payload_tracker,
                    non_payload_tracker,
                    filtered_image_tracker,
                    rpm_tracker,
                    rhcos_tracker,
                    builder_tracker,
                    delivery_repo_tracker,
                ],
            )

        self.assertEqual(
            [bug.id for bug in actual],
            ["OCPBUGS-0", "OCPBUGS-1", "OCPBUGS-2", "OCPBUGS-3", "OCPBUGS-4", "OCPBUGS-5", "OCPBUGS-6"],
        )

    def test_filter_art_managed_jira_trackers_requires_whiteboard_component(self):
        runtime = MagicMock()
        image_meta = MagicMock()
        image_meta.get_component_name.return_value = "payload-container"
        runtime.image_metas.return_value = [image_meta]
        bug = flexmock(id="OCPBUGS-1", is_tracker_bug=lambda: True, whiteboard_component=None)

        with self.assertRaisesRegex(ValueError, "doesn't have a valid whiteboard component"):
            sweep_cli.filter_art_managed_jira_trackers(runtime, [bug])

    def test_filter_art_managed_jira_trackers_filters_unmapped_delivery_repo(self):
        runtime = MagicMock()
        payload_image = MagicMock()
        payload_image.get_component_name.return_value = "payload-container"
        runtime.image_metas.return_value = [payload_image]

        tracker = flexmock(
            id="OCPBUGS-8",
            is_tracker_bug=lambda: True,
            whiteboard_component="openshift5/unmapped-image-rhel9",
        )

        with patch.object(
            sweep_cli,
            "normalize_component_by_ocp_delivery_repo",
            side_effect=lambda runtime, name: name,
        ):
            actual = sweep_cli.filter_art_managed_jira_trackers(runtime, [tracker])

        self.assertEqual(actual, [])

    @patch("elliottlib.cli.find_bugs_sweep_cli.assembly_own_issues_config")
    @patch("elliottlib.cli.find_bugs_sweep_cli.assembly_targeted_fixes_only", return_value=True)
    @patch("elliottlib.cli.find_bugs_sweep_cli.get_assembly_bug_ids")
    async def test_get_bugs_sweep_targeted_fixes_only_skips_jira_search(
        self, mock_get_bug_ids, mock_targeted_fixes_only, mock_own_issues
    ):
        """When targeted_fixes_only=true, Jira search must not run; only explicit includes are returned."""
        included_bug = flexmock(id="OCPBUGS-84781")
        mock_own_issues.return_value = flexmock(include=[{"id": "OCPBUGS-84781"}], exclude=[])
        mock_get_bug_ids.return_value = ({"OCPBUGS-84781"}, set())

        find_bugs_obj = sweep_cli.FindBugsSweep()
        find_bugs_obj.search = Mock(return_value=[])
        bug_tracker = MagicMock(type="jira")
        bug_tracker.get_bugs = Mock(return_value=[included_bug])
        runtime = MagicMock(debug=False)

        actual = await sweep_cli.get_bugs_sweep(runtime, find_bugs_obj, bug_tracker)

        find_bugs_obj.search.assert_not_called()
        mock_own_issues.assert_called_once_with(runtime.get_releases_config(), runtime.assembly)
        mock_get_bug_ids.assert_called_once_with(runtime, bug_tracker_type="jira", use_own_only=True)
        self.assertEqual([b.id for b in actual], ["OCPBUGS-84781"])

    @patch("elliottlib.cli.find_bugs_sweep_cli.assembly_own_issues_config")
    @patch("elliottlib.cli.find_bugs_sweep_cli.assembly_targeted_fixes_only", return_value=True)
    @patch("elliottlib.cli.find_bugs_sweep_cli.get_assembly_bug_ids")
    async def test_get_bugs_sweep_targeted_fixes_only_fails_without_include(
        self, mock_get_bug_ids, mock_targeted_fixes_only, mock_own_issues
    ):
        """When targeted_fixes_only=true but issues.include is empty, raise ValueError."""
        mock_own_issues.return_value = flexmock(include=[], exclude=[])
        find_bugs_obj = sweep_cli.FindBugsSweep()
        bug_tracker = MagicMock(type="jira")
        runtime = MagicMock(debug=False)

        with self.assertRaises(ValueError, msg="targeted_fixes_only=true but issues.include is empty"):
            await sweep_cli.get_bugs_sweep(runtime, find_bugs_obj, bug_tracker)

    @patch("elliottlib.cli.find_bugs_sweep_cli.assembly_own_issues_config")
    @patch("elliottlib.cli.find_bugs_sweep_cli.assembly_targeted_fixes_only", return_value=True)
    @patch("elliottlib.cli.find_bugs_sweep_cli.get_assembly_bug_ids")
    async def test_get_bugs_sweep_targeted_fixes_only_fails_with_exclude(
        self, mock_get_bug_ids, mock_targeted_fixes_only, mock_own_issues
    ):
        """When targeted_fixes_only=true but issues.exclude is non-empty, raise ValueError."""
        mock_own_issues.return_value = flexmock(include=[{"id": "OCPBUGS-1"}], exclude=[{"id": "OCPBUGS-2"}])
        find_bugs_obj = sweep_cli.FindBugsSweep()
        bug_tracker = MagicMock(type="jira")
        runtime = MagicMock(debug=False)

        with self.assertRaises(ValueError, msg="targeted_fixes_only=true but issues.exclude is non-empty"):
            await sweep_cli.get_bugs_sweep(runtime, find_bugs_obj, bug_tracker)

    @patch("elliottlib.cli.find_bugs_sweep_cli.get_bug_ids_from_open_shipment_mrs", return_value=set())
    @patch("elliottlib.cli.find_bugs_sweep_cli.get_assembly_bug_ids", return_value=(set(), set()))
    @patch("elliottlib.cli.find_bugs_sweep_cli.get_sweep_cutoff_timestamp", new_callable=AsyncMock, return_value=0)
    async def test_get_bugs_sweep_opt_out_skips_art_managed_filter(self, *_):
        runtime = MagicMock(debug=False)
        bug = flexmock(id="OCPBUGS-1")
        find_bugs_obj = sweep_cli.FindBugsSweep(art_managed_trackers_only=False)
        find_bugs_obj.search = Mock(return_value=[bug])
        bug_tracker = MagicMock(type="jira")
        bug_tracker.filter_attached_bugs = AsyncMock(return_value=[])

        with patch.object(sweep_cli, "filter_art_managed_jira_trackers") as filter_mock:
            actual = await sweep_cli.get_bugs_sweep(runtime, find_bugs_obj, bug_tracker)

        self.assertEqual(actual, [bug])
        filter_mock.assert_not_called()

    @patch("elliottlib.cli.find_bugs_sweep_cli.get_bug_ids_from_open_shipment_mrs")
    @patch("elliottlib.cli.find_bugs_sweep_cli.get_assembly_bug_ids", return_value=(set(), set()))
    @patch("elliottlib.cli.find_bugs_sweep_cli.get_sweep_cutoff_timestamp", new_callable=AsyncMock, return_value=0)
    async def test_get_bugs_sweep_filters_shipment_bugs(self, mock_cutoff, mock_bug_ids, mock_shipment_bugs):
        """When filter_attached_bugs=True, bugs in open shipment MRs should be filtered out."""
        runtime = MagicMock(debug=False, group="openshift-4.18", assembly="4.18.40")

        bug_keep = flexmock(id="OCPBUGS-1")
        bug_filter = flexmock(id="OCPBUGS-2")

        find_bugs_obj = sweep_cli.FindBugsSweep(art_managed_trackers_only=False)
        find_bugs_obj.search = Mock(return_value=[bug_keep, bug_filter])

        bug_tracker = MagicMock(type="jira")
        bug_tracker.filter_attached_bugs = AsyncMock(return_value=[])

        mock_shipment_bugs.return_value = {"OCPBUGS-2"}

        actual = await sweep_cli.get_bugs_sweep(runtime, find_bugs_obj, bug_tracker, filter_attached_bugs=True)

        self.assertEqual([b.id for b in actual], ["OCPBUGS-1"])
        mock_shipment_bugs.assert_called_once_with(
            shipment_data_url=SHIPMENT_DATA_URL_TEMPLATE,
            group="openshift-4.18",
            releases_config=runtime.get_releases_config(),
            current_assembly="4.18.40",
        )

    @patch("elliottlib.cli.find_bugs_sweep_cli.get_bug_ids_from_open_shipment_mrs")
    @patch("elliottlib.cli.find_bugs_sweep_cli.get_assembly_bug_ids", return_value=(set(), set()))
    @patch("elliottlib.cli.find_bugs_sweep_cli.get_sweep_cutoff_timestamp", new_callable=AsyncMock, return_value=0)
    async def test_get_bugs_sweep_no_filter_skips_both(self, mock_cutoff, mock_bug_ids, mock_shipment_bugs):
        """When filter_attached_bugs=False, skip both errata and shipment filtering."""
        runtime = MagicMock(debug=False)
        bug = flexmock(id="OCPBUGS-1")

        find_bugs_obj = sweep_cli.FindBugsSweep(art_managed_trackers_only=False)
        find_bugs_obj.search = Mock(return_value=[bug])

        bug_tracker = MagicMock(type="jira")
        bug_tracker.filter_attached_bugs = AsyncMock(return_value=[])

        actual = await sweep_cli.get_bugs_sweep(runtime, find_bugs_obj, bug_tracker, filter_attached_bugs=False)

        self.assertEqual([b.id for b in actual], ["OCPBUGS-1"])
        bug_tracker.filter_attached_bugs.assert_not_called()
        mock_shipment_bugs.assert_not_called()

    @patch('elliottlib.bzutil.JIRABugTracker.filter_attached_bugs')
    @patch('elliottlib.cli.find_bugs_sweep_cli.FindBugsSweep.search')
    def test_find_bugs_sweep_report_jira(self, search_mock, jira_filter_mock):
        # jira mocks
        jira_bug = flexmock(
            id='OCPBUGS-1',
            component='OLM',
            status='ON_QA',
            summary='summary',
            created_days_ago=lambda: 7,
        )

        runner = CliRunner()

        # common mocks
        flexmock(Runtime).should_receive("initialize").and_return(None)
        flexmock(Runtime).should_receive("get_major_minor").and_return(4, 6)
        flexmock(Runtime).should_receive("get_releases_config").and_return(MagicMock())
        flexmock(sweep_cli).should_receive("get_assembly_bug_ids").and_return(set(), set())
        flexmock(sweep_cli).should_receive("get_bug_ids_from_open_shipment_mrs").and_return(set())
        flexmock(Runtime).should_receive("get_default_advisories").and_return({})
        flexmock(sweep_cli).should_receive("get_builds_by_advisory_kind")
        flexmock(sweep_cli).should_receive("categorize_bugs_by_type").and_return({"image": {jira_bug}}, [])

        flexmock(JIRABugTracker).should_receive("get_config").and_return({'target_release': ['4.6.z']})
        client = flexmock()
        flexmock(client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(client)
        search_mock.return_value = [jira_bug]
        jira_filter_mock.return_value = []

        result = runner.invoke(
            cli, ['-g', 'openshift-4.6', 'find-bugs:sweep', '--no-art-managed-trackers-only', '--report']
        )
        if result.exit_code != 0:
            exc_type, exc_value, exc_traceback = result.exc_info
            t = "\n".join(traceback.format_exception(exc_type, exc_value, exc_traceback))
            self.fail(t)
        self.assertIn('OCPBUGS-1', result.output)

    @patch('elliottlib.bzutil.JIRABugTracker.filter_attached_bugs')
    @patch('elliottlib.cli.find_bugs_sweep_cli.get_sweep_cutoff_timestamp')
    def test_find_bugs_sweep_brew_event(self, *_):
        runner = CliRunner()
        bugs = [flexmock(id='BZ1', status='ON_QA')]
        flexmock(Runtime).should_receive("initialize").and_return(None)
        flexmock(Runtime).should_receive("get_major_minor").and_return(4, 6)
        flexmock(Runtime).should_receive("get_releases_config").and_return(MagicMock())

        # jira mocks
        flexmock(JIRABugTracker).should_receive("get_config").and_return({'target_release': ['4.6.z']})
        client = flexmock()
        flexmock(client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(client)
        flexmock(JIRABugTracker).should_receive("search").and_return(bugs)
        flexmock(JIRABugTracker).should_receive("filter_bugs_by_cutoff_event").and_return([])

        # common mocks
        flexmock(sweep_cli).should_receive("get_assembly_bug_ids").and_return(set(), set())
        flexmock(sweep_cli).should_receive("get_bug_ids_from_open_shipment_mrs").and_return(set())
        flexmock(Runtime).should_receive("get_default_advisories").and_return({})

        result = runner.invoke(
            cli,
            ['-g', 'openshift-4.6', '--assembly', '4.6.52', 'find-bugs:sweep', '--no-art-managed-trackers-only'],
        )
        if result.exit_code != 0:
            exc_type, exc_value, exc_traceback = result.exc_info
            t = "\n".join(traceback.format_exception(exc_type, exc_value, exc_traceback))
            self.fail(t)

    @patch('elliottlib.bzutil.JIRABugTracker.filter_attached_bugs')
    def test_find_bugs_sweep_advisory_jira(self, jira_filter_mock):
        runner = CliRunner()
        bugs = [
            flexmock(
                id='BZ1',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: False,
                component='whatever',
                sub_component='whatever',
            )
        ]
        advisory_id = 123

        # common mocks
        flexmock(Runtime).should_receive("initialize")
        flexmock(Runtime).should_receive("get_major_minor").and_return(4, 6)
        flexmock(Runtime).should_receive("get_releases_config").and_return(MagicMock())
        flexmock(sweep_cli).should_receive("get_assembly_bug_ids").and_return(set(), set())
        flexmock(sweep_cli).should_receive("get_bug_ids_from_open_shipment_mrs").and_return(set())
        flexmock(Runtime).should_receive("get_default_advisories").and_return({})
        flexmock(sweep_cli).should_receive("get_builds_by_advisory_kind").and_return({})

        # jira mocks
        flexmock(JIRABugTracker).should_receive("get_config").and_return({'target_release': ['4.6.z']})
        client = flexmock()
        flexmock(client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(client)
        flexmock(JIRABugTracker).should_receive("search").and_return(bugs)
        flexmock(JIRABugTracker).should_receive("attach_bugs").with_args(
            [b.id for b in bugs], advisory_id=advisory_id, noop=False, verbose=False
        )
        jira_filter_mock.return_value = []

        result = runner.invoke(
            cli,
            ['-g', 'openshift-4.6', 'find-bugs:sweep', '--no-art-managed-trackers-only', '--add', str(advisory_id)],
        )
        if result.exit_code != 0:
            exc_type, exc_value, exc_traceback = result.exc_info
            t = "\n".join(traceback.format_exception(exc_type, exc_value, exc_traceback))
            self.fail(t)

    @patch('elliottlib.bzutil.JIRABugTracker.filter_attached_bugs')
    def test_find_bugs_sweep_advisory_type(self, jira_filter_mock):
        runner = CliRunner()
        bugs = [flexmock(id='OCPBUGS-1')]

        # common mocks
        flexmock(Runtime).should_receive("initialize")
        flexmock(Runtime).should_receive("get_major_minor").and_return(4, 6)
        flexmock(Runtime).should_receive("get_releases_config").and_return(MagicMock())
        flexmock(sweep_cli).should_receive("get_assembly_bug_ids").and_return(set(), set())
        flexmock(sweep_cli).should_receive("get_bug_ids_from_open_shipment_mrs").and_return(set())
        flexmock(Runtime).should_receive("get_default_advisories").and_return({'image': 123})
        flexmock(sweep_cli).should_receive("get_builds_by_advisory_kind")
        flexmock(sweep_cli).should_receive("categorize_bugs_by_type").and_return({"image": set(bugs)}, [])

        # jira mocks
        flexmock(JIRABugTracker).should_receive("get_config").and_return({'target_release': ['4.6.z']})
        client = flexmock()
        flexmock(client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(client)
        flexmock(JIRABugTracker).should_receive("search").and_return(bugs)
        flexmock(JIRABugTracker).should_receive("advisory_bug_ids").and_return([])
        jira_filter_mock.return_value = []
        flexmock(JIRABugTracker).should_receive("attach_bugs").with_args(
            [b.id for b in bugs], advisory_id=123, noop=False, verbose=False
        )

        result = runner.invoke(
            cli,
            [
                '-g',
                'openshift-4.6',
                'find-bugs:sweep',
                '--no-art-managed-trackers-only',
                '--use-default-advisory',
                'image',
            ],
        )
        if result.exit_code != 0:
            exc_type, exc_value, exc_traceback = result.exc_info
            t = "\n".join(traceback.format_exception(exc_type, exc_value, exc_traceback))
            self.fail(t)

    @patch('elliottlib.bzutil.JIRABugTracker.filter_attached_bugs')
    def test_find_bugs_sweep_default_advisories(self, jira_filter_mock):
        runner = CliRunner()
        image_bugs = [flexmock(id=1), flexmock(id=2)]
        rpm_bugs = [flexmock(id=3), flexmock(id=4)]
        extras_bugs = [flexmock(id=5), flexmock(id=6)]

        # common mocks
        flexmock(Runtime).should_receive("initialize").and_return(None)
        flexmock(Runtime).should_receive("get_major_minor").and_return(4, 6)
        flexmock(Runtime).should_receive("get_releases_config").and_return(MagicMock())
        flexmock(sweep_cli).should_receive("get_assembly_bug_ids").and_return(set(), set())
        flexmock(sweep_cli).should_receive("get_bug_ids_from_open_shipment_mrs").and_return(set())
        flexmock(sweep_cli).should_receive("get_builds_by_advisory_kind")
        flexmock(sweep_cli).should_receive("categorize_bugs_by_type").and_return(
            {
                "image": set(image_bugs),
                "rpm": set(rpm_bugs),
                "extras": set(extras_bugs),
            },
            [],
        )
        flexmock(Runtime).should_receive("get_default_advisories").and_return(
            {'image': 123, 'rpm': 123, 'extras': 123, 'metadata': 123}
        )

        # jira mocks
        flexmock(JIRABugTracker).should_receive("get_config").and_return({'target_release': ['4.6.z']})
        client = flexmock()
        flexmock(client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(client)
        flexmock(JIRABugTracker).should_receive("search").and_return(image_bugs + rpm_bugs + extras_bugs)
        flexmock(JIRABugTracker).should_receive("attach_bugs").times(3).and_return()
        jira_filter_mock.return_value = []

        result = runner.invoke(
            cli,
            [
                '-g',
                'openshift-4.6',
                'find-bugs:sweep',
                '--no-art-managed-trackers-only',
                '--into-default-advisories',
            ],
        )
        if result.exit_code != 0:
            exc_type, exc_value, exc_traceback = result.exc_info
            t = "\n".join(traceback.format_exception(exc_type, exc_value, exc_traceback))
            self.fail(t)


class TestCategorizeBugsByType(unittest.TestCase):
    def setUp(self):
        self.major_version = 4
        self.minor_version = 11
        self.runtime = MagicMock(get_default_advisories=MagicMock(return_value={"rpm": -1, "image": -1}))
        self.runtime.group_config = Model({})

    def test_required_builds_reject_empty_special_tracker_paths(self):
        for component in ('microshift', constants.GOLANG_BUILDER_CVE_COMPONENT):
            for builds in ({}, {'image': []}, {'rpm': ['example-rpm-1-1']}):
                for permissive in (False, True):
                    with self.subTest(component=component, builds=builds, permissive=permissive):
                        tracker = Mock(id='OCPBUGS-1', whiteboard_component=component)
                        tracker.is_tracker_bug.return_value = True
                        tracker.has_valid_target_version_in_summary.return_value = True
                        with self.assertRaisesRegex(ValueError, 'No attached builds found.*OCPBUGS-1'):
                            categorize_bugs_by_type(
                                self.runtime,
                                [tracker],
                                builds,
                                self.major_version,
                                self.minor_version,
                                permissive=permissive,
                                require_tracker_builds=True,
                            )

    def test_special_tracker_exceptions_are_preserved_by_default(self):
        for component in ('microshift', constants.GOLANG_BUILDER_CVE_COMPONENT):
            with self.subTest(component=component):
                tracker = Mock(id='OCPBUGS-1', whiteboard_component=component)
                tracker.is_tracker_bug.return_value = True
                tracker.has_valid_target_version_in_summary.return_value = True
                result, issues = categorize_bugs_by_type(
                    self.runtime, [tracker], {'image': []}, self.major_version, self.minor_version
                )
                self.assertEqual(issues, [])
                self.assertEqual(result['image'], {tracker} if component != 'microshift' else set())
                self.assertEqual(result['microshift'], set())

    def test_required_builds_allow_special_trackers_with_applicable_builds(self):
        for component, kind, nvr in (
            (constants.GOLANG_BUILDER_CVE_COMPONENT, 'image', 'example-container-1-1'),
            ('microshift', 'microshift', 'microshift-1-1'),
        ):
            with self.subTest(component=component):
                tracker = Mock(id='OCPBUGS-1', whiteboard_component=component)
                tracker.is_tracker_bug.return_value = True
                tracker.has_valid_target_version_in_summary.return_value = True
                result, issues = categorize_bugs_by_type(
                    self.runtime,
                    [tracker],
                    {kind: [nvr]},
                    self.major_version,
                    self.minor_version,
                    require_tracker_builds=True,
                )
                self.assertEqual(result[kind], {tracker})
                self.assertEqual(issues, [])

    def test_categorize_no_trackers(self):
        bugs = [
            # extras bug
            flexmock(
                id='OCPBUGS-0',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: False,
                component='',
            ),
            # image bug
            flexmock(
                id='OCPBUGS-1',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: False,
                component='',
            ),
            # image bug
            flexmock(
                id='OCPBUGS-2',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: False,
                component='',
            ),
            # microshift bug
            flexmock(
                id='OCPBUGS-3',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: False,
                component='MicroShift',
            ),
        ]

        flexmock(sweep_cli).should_receive("extras_bugs").and_return({bugs[0]})

        expected = {
            'rpm': set(),
            'image': {bugs[1].id, bugs[2].id},
            'extras': {bugs[0].id},
            'metadata': set(),
            'microshift': {bugs[3].id},
        }

        bugs_by_kind, issues = categorize_bugs_by_type(
            runtime=self.runtime,
            bugs=bugs,
            builds_by_advisory_kind=None,
            major_version=self.major_version,
            minor_version=self.minor_version,
        )
        self.assertEqual(issues, [])
        for kind in expected:
            self.assertEqual(expected[kind], set(b.id for b in bugs_by_kind[kind]))

    def test_categorize_with_trackers_no_builds(self):
        bugs = [
            # valid tracker
            flexmock(
                id='OCPBUGS-0',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: True,
                whiteboard_component='foo',
                component='',
                summary='',
            ),
            # valid tracker
            flexmock(
                id='OCPBUGS-1',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: True,
                whiteboard_component='bar',
                component='',
                summary='',
            ),
            # valid tracker
            flexmock(
                id='OCPBUGS-2',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: True,
                whiteboard_component='buzz',
                component='',
                summary='',
            ),
            # valid extras non-tracker bug
            flexmock(
                id='OCPBUGS-3',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: False,
                component='',
                summary='',
            ),
            # valid microshift non-tracker bug
            flexmock(
                id='OCPBUGS-4',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: False,
                component='MicroShift',
                summary='',
            ),
        ]

        flexmock(sweep_cli).should_receive("extras_bugs").and_return({bugs[3]})

        expected = {
            'rpm': set(),
            'image': {bugs[0].id, bugs[1].id, bugs[2].id},
            'extras': {bugs[3].id},
            'metadata': set(),
            'microshift': {bugs[4].id},
        }

        bugs_by_kind, issues = categorize_bugs_by_type(
            runtime=self.runtime,
            bugs=bugs,
            builds_by_advisory_kind=None,
            major_version=self.major_version,
            minor_version=self.minor_version,
        )
        self.assertEqual(issues, [])
        for kind in expected:
            self.assertEqual(expected[kind], set(b.id for b in bugs_by_kind[kind]))

    def test_categorize_with_trackers_and_builds(self):
        bugs = [
            # valid extras tracker
            flexmock(
                id='OCPBUGS-0',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: True,
                whiteboard_component='foo',
                component='',
                summary='',
                is_attached=False,
            ),
            # valid rpm tracker
            flexmock(
                id='OCPBUGS-1',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: True,
                whiteboard_component='bar',
                component='',
                summary='',
                is_attached=False,
            ),
            # valid image tracker
            flexmock(
                id='OCPBUGS-2',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: True,
                whiteboard_component='buzz',
                component='',
                summary='',
                is_attached=False,
            ),
            # valid extras non-tracker bug
            flexmock(
                id='OCPBUGS-3',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: False,
                component='',
                summary='',
            ),
            # valid microshift non-tracker bug
            flexmock(
                id='OCPBUGS-4',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: False,
                component='MicroShift',
                summary='',
            ),
        ]

        flexmock(sweep_cli).should_receive("extras_bugs").and_return({bugs[0], bugs[3]})

        builds_by_advisory_kind = {
            'image': {f"{bugs[2].whiteboard_component}-version-release.el9"},
            'rpm': {f"{bugs[1].whiteboard_component}-version-release.el9"},
            'extras': {f"{bugs[0].whiteboard_component}-version-release.el9"},
            'microshift': {},
        }

        expected = {
            'rpm': {bugs[1].id},
            'image': {bugs[2].id},
            'extras': {bugs[0].id, bugs[3].id},
            'metadata': set(),
            'microshift': {bugs[4].id},
        }

        bugs_by_kind, issues = categorize_bugs_by_type(
            runtime=self.runtime,
            bugs=bugs,
            builds_by_advisory_kind=builds_by_advisory_kind,
            major_version=self.major_version,
            minor_version=self.minor_version,
        )
        self.assertEqual(issues, [])
        for kind in expected:
            self.assertEqual(expected[kind], set(b.id for b in bugs_by_kind[kind]))

    def test_categorize_rhcos_tracker_with_new_pscomponent_versions(self):
        """Test that RHCOS tracker bugs with any 'openshift/ose-rhel-coreos-{N}' pscomponent
        value are correctly matched to image builds containing RHCOS brew components."""
        for pscomponent in (
            "openshift/ose-rhel-coreos-8",
            "openshift/ose-rhel-coreos-9",
            "openshift/ose-rhel-coreos-10",
        ):
            with self.subTest(pscomponent=pscomponent):
                bugs = [
                    flexmock(
                        id='OCPBUGS-10',
                        is_tracker_bug=lambda: True,
                        is_invalid_tracker_bug=lambda: False,
                        has_valid_target_version_in_summary=lambda *_: True,
                        whiteboard_component=pscomponent,
                        component='',
                        summary='',
                        is_attached=False,
                    ),
                ]

                flexmock(sweep_cli).should_receive("extras_bugs").and_return(set())
                flexmock(sweep_cli).should_receive("normalize_component_by_ocp_delivery_repo").and_return(pscomponent)

                builds_by_advisory_kind = {
                    'image': {'rhcos-x86_64-version-release.el9', 'rhcos-aarch64-version-release.el9'},
                    'rpm': set(),
                    'extras': set(),
                    'microshift': set(),
                }

                bugs_by_kind, issues = categorize_bugs_by_type(
                    runtime=self.runtime,
                    bugs=bugs,
                    builds_by_advisory_kind=builds_by_advisory_kind,
                    major_version=self.major_version,
                    minor_version=self.minor_version,
                )
                self.assertEqual(issues, [])
                self.assertEqual({b.id for b in bugs_by_kind['image']}, {'OCPBUGS-10'})

    def test_raise_fake_trackers(self):
        bugs = [
            flexmock(
                id='OCPBUGS-5',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: True,
                component='',
            ),
            flexmock(
                id='OCPBUGS-6',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: False,
                component='',
            ),
        ]
        flexmock(sweep_cli).should_receive("extras_bugs").and_return({bugs[0]})
        with self.assertRaisesRegex(ElliottFatalError, 'look like CVE trackers'):
            categorize_bugs_by_type(
                runtime=self.runtime,
                bugs=bugs,
                builds_by_advisory_kind=None,
                major_version=self.major_version,
                minor_version=self.minor_version,
            )

    def test_raise_tracker_bad_summary(self):
        bugs = [
            flexmock(
                id='OCPBUGS-5',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: False,
                whiteboard_component='foo',
                component='',
            )
        ]
        flexmock(sweep_cli).should_receive("extras_bugs").and_return({bugs[0]})
        with self.assertRaisesRegex(ElliottFatalError, 'invalid summary'):
            categorize_bugs_by_type(
                runtime=self.runtime,
                bugs=bugs,
                builds_by_advisory_kind=None,
                major_version=self.major_version,
                minor_version=self.minor_version,
            )

    def test_ignore_bad_trackers(self):
        bugs = [
            # valid tracker
            flexmock(
                id='OCPBUGS-2',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: True,
                whiteboard_component='buzz',
                component='',
                summary='',
                is_attached=False,
            ),
            # bad summary tracker
            flexmock(
                id='OCPBUGS-4',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: False,
                whiteboard_component='foo',
                component='',
            ),
            # invalid tracker
            flexmock(
                id='OCPBUGS-5',
                is_tracker_bug=lambda: False,
                is_invalid_tracker_bug=lambda: True,
                component='',
            ),
        ]
        builds_by_advisory_kind = {
            'image': {},
            'rpm': {f"{bugs[1].whiteboard_component}-version-release.el9"},
            'extras': {f"{bugs[0].whiteboard_component}-version-release.el9"},
            'microshift': {},
        }

        flexmock(sweep_cli).should_receive("extras_bugs").and_return({bugs[0]})

        expected = {
            'image': set(),
            'rpm': set(),
            'extras': {bugs[0].id},
            'metadata': set(),
            'microshift': set(),
        }

        bugs_by_kind, issues = categorize_bugs_by_type(
            runtime=self.runtime,
            bugs=bugs,
            builds_by_advisory_kind=builds_by_advisory_kind,
            major_version=self.major_version,
            minor_version=self.minor_version,
            permissive=True,
        )
        for kind in expected:
            self.assertEqual(expected[kind], set(b.id for b in bugs_by_kind[kind]))

        self.assertEqual(
            issues,
            [
                "Bug(s) ['OCPBUGS-5'] look like CVE trackers, but really are not.",
                "Tracker Bug(s) ['OCPBUGS-4'] have invalid summary.",
            ],
        )

    def test_categorize_raises_when_tracker_build_not_found(self):
        bugs = [
            flexmock(
                id='OCPBUGS-20',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: True,
                whiteboard_component='missing-package',
                component='',
                summary='',
                is_attached=False,
            ),
        ]
        flexmock(sweep_cli).should_receive("extras_bugs").and_return(set())

        builds_by_advisory_kind = {
            'image': set(),
            'rpm': set(),
            'extras': set(),
            'microshift': set(),
        }

        with self.assertRaisesRegex(ValueError, 'No attached builds found'):
            categorize_bugs_by_type(
                runtime=self.runtime,
                bugs=bugs,
                builds_by_advisory_kind=builds_by_advisory_kind,
                major_version=self.major_version,
                minor_version=self.minor_version,
            )

    def test_categorize_skips_build_check_when_already_attached(self):
        bugs = [
            flexmock(
                id='OCPBUGS-21',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: True,
                whiteboard_component='missing-package',
                component='',
                summary='',
                is_attached=True,
            ),
        ]
        flexmock(sweep_cli).should_receive("extras_bugs").and_return(set())

        builds_by_advisory_kind = {
            'image': set(),
            'rpm': set(),
            'extras': set(),
            'microshift': set(),
        }

        bugs_by_kind, issues = categorize_bugs_by_type(
            runtime=self.runtime,
            bugs=bugs,
            builds_by_advisory_kind=builds_by_advisory_kind,
            major_version=self.major_version,
            minor_version=self.minor_version,
        )
        self.assertEqual(issues, [])
        for kind_bugs in bugs_by_kind.values():
            self.assertNotIn(bugs[0], kind_bugs)

    def test_categorize_already_attached_tracker_still_matches_real_build(self):
        """An already-attached tracker whose build only appears in a kind checked later in
        the loop (e.g. 'image', checked after 'rpm') must still land in that kind's bucket -
        the is_attached bypass must not short-circuit matching via the early-exit check."""
        bugs = [
            flexmock(
                id='OCPBUGS-22',
                is_tracker_bug=lambda: True,
                is_invalid_tracker_bug=lambda: False,
                has_valid_target_version_in_summary=lambda *_: True,
                whiteboard_component='foo-container',
                component='',
                summary='',
                is_attached=True,
            ),
        ]
        flexmock(sweep_cli).should_receive("extras_bugs").and_return(set())

        builds_by_advisory_kind = {
            'rpm': set(),
            'image': {'foo-container-1-1.el9'},
            'extras': set(),
            'microshift': set(),
        }

        bugs_by_kind, issues = categorize_bugs_by_type(
            runtime=self.runtime,
            bugs=bugs,
            builds_by_advisory_kind=builds_by_advisory_kind,
            major_version=self.major_version,
            minor_version=self.minor_version,
        )
        self.assertEqual(issues, [])
        self.assertIn(bugs[0], bugs_by_kind['image'])


class TestGenAssemblyBugIDs(unittest.TestCase):
    @patch("elliottlib.cli.find_bugs_sweep_cli.assembly_issues_config")
    def test_gen_assembly_bug_ids_jira(self, assembly_issues_config: Mock):
        assembly_issues_config.return_value = flexmock(
            include=[{"id": 1}, {"id": "OCPBUGS-2"}], exclude=[{"id": "2"}, {"id": "OCPBUGS-3"}]
        )
        runtime = flexmock(get_releases_config=lambda: None, assembly="foo")
        expected = ({"OCPBUGS-2"}, {"OCPBUGS-3"})
        actual = get_assembly_bug_ids(runtime, "jira")
        self.assertEqual(actual, expected)

    @patch("elliottlib.cli.find_bugs_sweep_cli.assembly_issues_config")
    def test_gen_assembly_bug_ids_bz(self, assembly_issues_config: Mock):
        assembly_issues_config.return_value = flexmock(
            include=[{"id": 1}, {"id": "OCPBUGS-2"}], exclude=[{"id": "2"}, {"id": "OCPBUGS-3"}]
        )
        runtime = flexmock(get_releases_config=lambda: None, assembly="foo")
        expected = ({1}, {"2"})
        actual = get_assembly_bug_ids(runtime, "bugzilla")
        self.assertEqual(actual, expected)

    @patch("elliottlib.cli.find_bugs_sweep_cli.assembly_own_issues_config")
    def test_gen_assembly_bug_ids_use_own_only(self, assembly_own_issues_config: Mock):
        """When use_own_only=True, get_assembly_bug_ids uses assembly_own_issues_config (no inheritance)."""
        assembly_own_issues_config.return_value = flexmock(include=[{"id": "OCPBUGS-99999"}], exclude=[])
        runtime = flexmock(get_releases_config=lambda: None, assembly="child_assembly")
        included, excluded = get_assembly_bug_ids(runtime, "jira", use_own_only=True)
        self.assertEqual(included, {"OCPBUGS-99999"})
        self.assertEqual(excluded, set())
        assembly_own_issues_config.assert_called_once()


class TestExtrasBugs(unittest.TestCase):
    def test_payload_bug(self):
        bugs = [flexmock(id='123', component='Payload Component', sub_component='Subcomponent')]
        self.assertEqual(len(extras_bugs(bugs)), 0)

    def test_extras_bug(self):
        bugs = [flexmock(id='123', component='Metering Operator', sub_component='Subcomponent')]
        self.assertEqual(len(extras_bugs(bugs)), 1)

    def test_subcomponent_bug(self):
        bugs = [flexmock(id='123', component='Networking', sub_component='SR-IOV')]
        self.assertEqual(len(extras_bugs(bugs)), 1)

    def test_nonsubcomponent_bug(self):
        bugs = [flexmock(id='123', component='Networking', sub_component='Not SR-IOV')]
        self.assertEqual(len(extras_bugs(bugs)), 0)


class TestGetBuildsByAdvisoryKind(unittest.TestCase):
    @patch('elliottlib.shipment_utils.get_shipment_configs_from_mr')
    @patch('elliottlib.cli.find_bugs_sweep_cli.errata.get_advisory_nvrs_flattened', return_value=['rpm-1-1'])
    def test_rhcos_snapshot_builds_are_exposed_under_image(self, get_et_nvrs, get_shipments):
        runtime = Mock(assembly='5.1.0')
        runtime.get_default_advisories.return_value = {'rpm': 123}
        mr_url = 'https://gitlab.com/example/shipment/-/merge_requests/123'
        runtime.get_releases_config.return_value = Model(
            {'releases': {'5.1.0': {'assembly': {'group': {'shipment': {'url': mr_url}}}}}}
        )
        nvrs = [
            f'{component}-5.1.0-202612170000.p0'
            for component in (
                'rhcos-node-image',
                'rhcos-node-image-rhel10',
                'rhcos-node-extensions',
                'rhcos-node-extensions-rhel10',
            )
        ]
        get_shipments.return_value = {'image': Mock(shipment=Mock(snapshot=Mock(nvrs=nvrs)))}

        result = get_builds_by_advisory_kind(runtime)

        self.assertEqual(result, {'rpm': ['rpm-1-1'], 'image': nvrs})
        get_et_nvrs.assert_called_once_with(123)
        get_shipments.assert_called_once_with(mr_url)

    @patch('elliottlib.cli.find_bugs_sweep_cli.assembly_config_struct')
    def test_get_builds_brew_only(self, mock_assembly_config):
        """Test with brew advisories and no shipment URL"""
        runtime = flexmock(assembly='4.16.0')
        runtime.should_receive("get_default_advisories").and_return(
            {'rpm': 12345, 'image': 12346, 'extras': 12347, 'metadata': 12348}
        )
        runtime.should_receive("get_releases_config").and_return({})
        mock_assembly_config.return_value = {'shipment': {}}

        flexmock(errata).should_receive("get_advisory_nvrs_flattened").with_args(12345).and_return(
            ['rpm-package-1-1.0.0-1.el9']
        )
        flexmock(errata).should_receive("get_advisory_nvrs_flattened").with_args(12346).and_return(
            ['image1-container-v1.0.0-1', 'image2-container-v1.0.0-1']
        )
        flexmock(errata).should_receive("get_advisory_nvrs_flattened").with_args(12347).and_return(
            ['extras-package-1.0.0-1.el9']
        )
        flexmock(errata).should_receive("get_advisory_nvrs_flattened").with_args(12348).and_return(
            ['metadata-package-1.0.0-1.el9']
        )

        expected = {
            'rpm': ['rpm-package-1-1.0.0-1.el9'],
            'image': ['image1-container-v1.0.0-1', 'image2-container-v1.0.0-1'],
            'extras': ['extras-package-1.0.0-1.el9'],
            'metadata': ['metadata-package-1.0.0-1.el9'],
        }

        result = get_builds_by_advisory_kind(runtime)
        self.assertEqual(result, expected)

    @patch('elliottlib.cli.find_bugs_sweep_cli.assembly_config_struct')
    def test_get_builds_empty_advisories_no_shipment(self, mock_assembly_config):
        """Test with no brew advisories and no shipment URL"""
        runtime = flexmock(assembly='4.16.0')
        runtime.should_receive("get_default_advisories").and_return({})
        runtime.should_receive("get_releases_config").and_return({})
        mock_assembly_config.return_value = {'shipment': {}}

        result = get_builds_by_advisory_kind(runtime)
        self.assertEqual(result, {})

    @patch('elliottlib.cli.find_bugs_sweep_cli.assembly_config_struct')
    @patch('elliottlib.cli.find_bugs_sweep_cli.get_builds_from_mr')
    def test_get_builds_shipment_only(self, mock_get_builds, mock_assembly_config):
        """Test with no brew advisories and shipment URL present"""
        runtime = flexmock(assembly='4.16.0')
        runtime.should_receive("get_default_advisories").and_return({})
        runtime.should_receive("get_releases_config").and_return({})

        mock_assembly_config.return_value = {
            'shipment': {'url': 'https://gitlab.com/example/shipment/-/merge_requests/123'}
        }

        mock_get_builds.return_value = {
            'image': ['konflux-image-container-v1.0.0-1'],
            'extras': ['konflux-extras-1.0.0-1.el9'],
        }

        expected = {
            'image': ['konflux-image-container-v1.0.0-1'],
            'extras': ['konflux-extras-1.0.0-1.el9'],
        }

        result = get_builds_by_advisory_kind(runtime)
        self.assertEqual(result, expected)
        mock_get_builds.assert_called_once_with('https://gitlab.com/example/shipment/-/merge_requests/123')

    @patch('elliottlib.cli.find_bugs_sweep_cli.assembly_config_struct')
    @patch('elliottlib.cli.find_bugs_sweep_cli.get_builds_from_mr')
    def test_get_builds_merged_from_both_sources(self, mock_get_builds, mock_assembly_config):
        """Test with both brew advisories and shipment URL - builds are merged"""
        runtime = flexmock(assembly='4.16.0')
        runtime.should_receive("get_default_advisories").and_return({'rpm': 12345, 'image': 12346})
        runtime.should_receive("get_releases_config").and_return({})

        flexmock(errata).should_receive("get_advisory_nvrs_flattened").with_args(12345).and_return(
            ['rpm-package-1-1.0.0-1.el9']
        )
        flexmock(errata).should_receive("get_advisory_nvrs_flattened").with_args(12346).and_return(
            ['brew-image-container-v1.0.0-1']
        )

        mock_assembly_config.return_value = {
            'shipment': {'url': 'https://gitlab.com/example/shipment/-/merge_requests/123'}
        }
        mock_get_builds.return_value = {
            'image': ['konflux-image-container-v1.0.0-1'],
            'extras': ['konflux-extras-1.0.0-1.el9'],
        }

        result = get_builds_by_advisory_kind(runtime)
        self.assertEqual(result['rpm'], ['rpm-package-1-1.0.0-1.el9'])
        self.assertEqual(result['image'], ['brew-image-container-v1.0.0-1', 'konflux-image-container-v1.0.0-1'])
        self.assertEqual(result['extras'], ['konflux-extras-1.0.0-1.el9'])


if __name__ == '__main__':
    unittest.main()
