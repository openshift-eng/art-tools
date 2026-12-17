import unittest
from unittest.mock import MagicMock, Mock, patch

from artcommonlib.jira_config import JIRA_DOMAIN_NAME
from elliottlib.cli.process_release_from_fbc_bugs_cli import (
    GOLANG_BUILDER_DELIVERY_REPO,
    _extract_cve_id_from_labels,
    _extract_flaw_bug_ids_from_labels,
    _extract_pscomponent_from_labels,
    _extract_rustsec_id_from_labels,
    process_bugs,
)

PATCH_CREATE_TRACKER = "elliottlib.cli.process_release_from_fbc_bugs_cli._create_jira_tracker"
PATCH_GET_DELIVERY_REPO = "elliottlib.cli.process_release_from_fbc_bugs_cli.get_component_by_delivery_repo"
PATCH_GET_KONFLUX_COMPONENT = "elliottlib.cli.process_release_from_fbc_bugs_cli.get_konflux_component_by_component"
PATCH_GET_BUILDER_COMPONENTS = "elliottlib.cli.process_release_from_fbc_bugs_cli._get_golang_builder_components"


class TestLabelExtraction(unittest.TestCase):
    """Tests for the label-based extraction helpers."""

    def test_extract_cve_id_found(self):
        labels = ["SecurityTracking", "CVE-2025-12345", "pscomponent:oadp/oadp-velero-rhel9"]
        self.assertEqual(_extract_cve_id_from_labels(labels), "CVE-2025-12345")

    def test_extract_cve_id_not_found(self):
        labels = ["SecurityTracking", "pscomponent:oadp/oadp-velero-rhel9"]
        self.assertIsNone(_extract_cve_id_from_labels(labels))

    def test_extract_rustsec_id(self):
        labels = ["SecurityTracking", "RUSTSEC-2026-0404", "flaw:bz#2560751"]
        self.assertEqual(_extract_rustsec_id_from_labels(labels), "RUSTSEC-2026-0404")

    def test_extract_rustsec_id_requires_complete_advisory_id(self):
        for label in ["RustSec", "RUSTSEC", "RUSTSEC-2026-404", "RUSTSEC-2026-0404-extra", "CWE-416"]:
            with self.subTest(label=label):
                self.assertIsNone(_extract_rustsec_id_from_labels([label]))
        self.assertIsNone(_extract_rustsec_id_from_labels([]))

    def test_extract_flaw_bug_ids(self):
        labels = ["flaw:bz#98765", "CVE-2025-12345", "flaw:bz#11111"]
        self.assertEqual(_extract_flaw_bug_ids_from_labels(labels), [98765, 11111])

    def test_extract_flaw_bug_ids_none(self):
        labels = ["CVE-2025-12345", "SecurityTracking"]
        self.assertEqual(_extract_flaw_bug_ids_from_labels(labels), [])

    def test_extract_pscomponent(self):
        labels = ["CVE-2025-12345", "pscomponent:oadp/oadp-velero-rhel9"]
        self.assertEqual(_extract_pscomponent_from_labels(labels), "oadp/oadp-velero-rhel9")

    def test_extract_pscomponent_not_found(self):
        labels = ["CVE-2025-12345", "SecurityTracking"]
        self.assertIsNone(_extract_pscomponent_from_labels(labels))


class TestProcessReleaseFromFbcBugs(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.mock_runtime = Mock()
        self.mock_runtime.image_metas.return_value = []

    def _make_jira_bug(self, key, is_vulnerability=False, labels=None):
        """Helper to create a mocked JIRABug with labels."""
        bug = MagicMock()
        bug.id = key
        bug.is_type_vulnerability.return_value = is_vulnerability
        bug.bug.fields.labels = labels or []
        return bug

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_regular_bugs_produce_rhba(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        """Non-vulnerability JIRAs should produce an RHBA advisory."""
        bug1 = self._make_jira_bug("OADP-1111")
        bug2 = self._make_jira_bug("OADP-2222")

        mock_tracker = Mock()
        mock_tracker.get_bug.side_effect = lambda k: {"OADP-1111": bug1, "OADP-2222": bug2}[k]
        mock_create_tracker.return_value = mock_tracker

        result = await process_bugs(self.mock_runtime, ["OADP-1111", "OADP-2222"])

        self.assertEqual(result.type, "RHBA")
        self.assertIsNone(result.cves)
        self.assertIsNotNone(result.issues)
        fixed_ids = [i.id for i in result.issues.fixed]
        self.assertIn("OADP-1111", fixed_ids)
        self.assertIn("OADP-2222", fixed_ids)
        for issue in result.issues.fixed:
            self.assertEqual(issue.source, JIRA_DOMAIN_NAME)
        mock_get_delivery.assert_not_called()
        mock_get_konflux.assert_not_called()

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_cve_bug_produces_rhsa(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        """A Vulnerability JIRA with CVE labels should produce RHSA with CVE associations and flaw bugs."""
        mock_get_delivery.return_value = "oadp-velero-container"
        mock_get_konflux.return_value = "oadp-1-4-oadp-velero"

        cve_bug = self._make_jira_bug(
            "OADP-7223",
            is_vulnerability=True,
            labels=["SecurityTracking", "CVE-2025-12345", "pscomponent:oadp/oadp-velero-rhel9", "flaw:bz#98765"],
        )

        mock_tracker = Mock()
        mock_tracker.get_bug.return_value = cve_bug
        mock_create_tracker.return_value = mock_tracker

        result = await process_bugs(self.mock_runtime, ["OADP-7223"])

        self.assertEqual(result.type, "RHSA")
        self.assertIsNotNone(result.cves)
        self.assertEqual(len(result.cves), 1)
        self.assertEqual(result.cves[0].key, "CVE-2025-12345")
        self.assertEqual(result.cves[0].component, "oadp-1-4-oadp-velero")

        mock_get_delivery.assert_called_once_with(self.mock_runtime, "oadp/oadp-velero-rhel9")
        mock_get_konflux.assert_called_once_with(self.mock_runtime, "oadp-velero-container")

        self.assertIsNotNone(result.issues)
        fixed_by_source = {(i.id, i.source) for i in result.issues.fixed}
        self.assertIn(("98765", "bugzilla.redhat.com"), fixed_by_source)
        self.assertIn(("OADP-7223", JIRA_DOMAIN_NAME), fixed_by_source)

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_mixed_cve_and_regular_bugs(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        """A mix of CVE and regular bugs should produce RHSA."""
        mock_get_delivery.return_value = "oadp-velero-container"
        mock_get_konflux.return_value = "oadp-1-4-oadp-velero"

        cve_bug = self._make_jira_bug(
            "OADP-7223",
            is_vulnerability=True,
            labels=["CVE-2025-12345", "pscomponent:oadp/oadp-velero-rhel9", "flaw:bz#98765"],
        )
        regular_bug = self._make_jira_bug("OADP-6707")

        mock_tracker = Mock()
        mock_tracker.get_bug.side_effect = lambda k: {"OADP-7223": cve_bug, "OADP-6707": regular_bug}[k]
        mock_create_tracker.return_value = mock_tracker

        result = await process_bugs(self.mock_runtime, ["OADP-7223", "OADP-6707"])

        self.assertEqual(result.type, "RHSA")
        self.assertEqual(len(result.cves), 1)

        fixed_ids = {i.id for i in result.issues.fixed}
        self.assertIn("OADP-7223", fixed_ids)
        self.assertIn("OADP-6707", fixed_ids)
        self.assertIn("98765", fixed_ids)

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_rustsec_without_cve_retains_security_and_flaw_references(
        self, mock_create_tracker, mock_get_delivery, mock_get_konflux
    ):
        bug = self._make_jira_bug(
            "MTA-8698",
            is_vulnerability=True,
            labels=["RUSTSEC-2026-0404", "SecurityTracking", "flaw:bz#2560751"],
        )
        mock_create_tracker.return_value.get_bug.return_value = bug

        result = await process_bugs(self.mock_runtime, ["MTA-8698"])

        self.assertEqual(result.type, "RHSA")
        self.assertIsNone(result.cves)
        self.assertNotIn("cves", result.model_dump(exclude_unset=True, exclude_none=True))
        self.assertEqual(
            {(i.id, i.source) for i in result.issues.fixed},
            {("MTA-8698", JIRA_DOMAIN_NAME), ("2560751", "bugzilla.redhat.com")},
        )
        mock_get_delivery.assert_not_called()
        mock_get_konflux.assert_not_called()

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_mixed_rustsec_cve_and_regular_bugs(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        mock_get_delivery.return_value = "mta-agent-base-container"
        mock_get_konflux.return_value = "mta-8-3-mta-agent-base"
        bugs = {
            "MTA-8698": self._make_jira_bug(
                "MTA-8698", is_vulnerability=True, labels=["RUSTSEC-2026-0404", "flaw:bz#2560751"]
            ),
            "MTA-9998": self._make_jira_bug(
                "MTA-9998",
                is_vulnerability=True,
                labels=[
                    "RUSTSEC-2026-0402",
                    "CVE-2026-12345",
                    "pscomponent:mta/mta-agent-base-rhel9",
                    "flaw:bz#12345",
                ],
            ),
            "MTA-9999": self._make_jira_bug("MTA-9999"),
        }
        mock_create_tracker.return_value.get_bug.side_effect = bugs.__getitem__

        result = await process_bugs(self.mock_runtime, list(bugs))

        self.assertEqual(result.type, "RHSA")
        self.assertEqual([(c.key, c.component) for c in result.cves], [("CVE-2026-12345", "mta-8-3-mta-agent-base")])
        self.assertEqual({i.id for i in result.issues.fixed}, {*bugs, "2560751", "12345"})
        mock_get_delivery.assert_called_once_with(self.mock_runtime, "mta/mta-agent-base-rhel9")
        mock_get_konflux.assert_called_once_with(self.mock_runtime, "mta-agent-base-container")

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_rustsec_label_does_not_bypass_cve_validation(
        self, mock_create_tracker, mock_get_delivery, mock_get_konflux
    ):
        mock_get_delivery.return_value = None
        for component_labels, expected_error in [
            ([], "no pscomponent label"),
            (["pscomponent:unknown/repo"], "not found in delivery_repo_names"),
        ]:
            with self.subTest(component_labels=component_labels):
                bug = self._make_jira_bug(
                    "MTA-9998",
                    is_vulnerability=True,
                    labels=["RUSTSEC-2026-0402", "CVE-2026-12345", *component_labels],
                )
                mock_create_tracker.return_value.get_bug.return_value = bug
                with self.assertRaisesRegex(RuntimeError, expected_error):
                    await process_bugs(self.mock_runtime, ["MTA-9998"])
        mock_get_konflux.assert_not_called()

    @patch(PATCH_CREATE_TRACKER)
    async def test_generic_or_malformed_rustsec_label_does_not_bypass_missing_cve(self, mock_create_tracker):
        for label in ["RustSec", "RUSTSEC-2026-404", "RUSTSEC-2026-0404-extra", "CWE-416"]:
            with self.subTest(label=label):
                mock_create_tracker.return_value.get_bug.return_value = self._make_jira_bug(
                    "MTA-8698", is_vulnerability=True, labels=[label, "SecurityTracking", "flaw:bz#2560751"]
                )
                with self.assertRaisesRegex(RuntimeError, "no CVE label or valid RUSTSEC"):
                    await process_bugs(self.mock_runtime, ["MTA-8698"])

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_cve_without_cve_label_raises(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        """A Vulnerability JIRA without a CVE label should raise RuntimeError."""
        bug = self._make_jira_bug(
            "OADP-9999",
            is_vulnerability=True,
            labels=["SecurityTracking", "pscomponent:oadp/oadp-velero-rhel9"],
        )

        mock_tracker = Mock()
        mock_tracker.get_bug.return_value = bug
        mock_create_tracker.return_value = mock_tracker

        with self.assertRaises(RuntimeError) as ctx:
            await process_bugs(self.mock_runtime, ["OADP-9999"])

        self.assertIn("OADP-9999", str(ctx.exception))
        self.assertIn("no CVE label", str(ctx.exception))

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_cve_without_pscomponent_label_raises(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        """A Vulnerability with CVE label but no pscomponent label should raise RuntimeError."""
        bug = self._make_jira_bug(
            "OADP-8888",
            is_vulnerability=True,
            labels=["CVE-2025-99999", "SecurityTracking"],
        )

        mock_tracker = Mock()
        mock_tracker.get_bug.return_value = bug
        mock_create_tracker.return_value = mock_tracker

        with self.assertRaises(RuntimeError) as ctx:
            await process_bugs(self.mock_runtime, ["OADP-8888"])

        self.assertIn("OADP-8888", str(ctx.exception))
        self.assertIn("no pscomponent label", str(ctx.exception))

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_unmapped_delivery_repo_raises(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        """When pscomponent can't be found in delivery_repo_names, should raise RuntimeError."""
        mock_get_delivery.return_value = None

        bug = self._make_jira_bug(
            "OADP-7777",
            is_vulnerability=True,
            labels=["CVE-2025-11111", "pscomponent:unknown/unknown-container"],
        )

        mock_tracker = Mock()
        mock_tracker.get_bug.return_value = bug
        mock_create_tracker.return_value = mock_tracker

        with self.assertRaises(RuntimeError) as ctx:
            await process_bugs(self.mock_runtime, ["OADP-7777"])

        self.assertIn("OADP-7777", str(ctx.exception))
        self.assertIn("unknown/unknown-container", str(ctx.exception))

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_unmapped_konflux_component_raises(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        """When distgit component can't be mapped to a Konflux component, should raise RuntimeError."""
        mock_get_delivery.return_value = "some-container"
        mock_get_konflux.return_value = None

        bug = self._make_jira_bug(
            "OADP-7777",
            is_vulnerability=True,
            labels=["CVE-2025-11111", "pscomponent:oadp/some-rhel9"],
        )

        mock_tracker = Mock()
        mock_tracker.get_bug.return_value = bug
        mock_create_tracker.return_value = mock_tracker

        with self.assertRaises(RuntimeError) as ctx:
            await process_bugs(self.mock_runtime, ["OADP-7777"])

        self.assertIn("OADP-7777", str(ctx.exception))
        self.assertIn("some-container", str(ctx.exception))

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_multiple_mapping_errors_all_reported(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        """All CVE mapping errors should be collected and reported in a single RuntimeError."""
        mock_get_delivery.return_value = None

        bug1 = self._make_jira_bug(
            "OADP-1111",
            is_vulnerability=True,
            labels=["CVE-2025-00001", "pscomponent:unknown/repo-a"],
        )
        bug2 = self._make_jira_bug(
            "OADP-2222",
            is_vulnerability=True,
            labels=["CVE-2025-00002", "pscomponent:unknown/repo-b"],
        )

        mock_tracker = Mock()
        mock_tracker.get_bug.side_effect = lambda k: {"OADP-1111": bug1, "OADP-2222": bug2}[k]
        mock_create_tracker.return_value = mock_tracker

        with self.assertRaises(RuntimeError) as ctx:
            await process_bugs(self.mock_runtime, ["OADP-1111", "OADP-2222"])

        error_msg = str(ctx.exception)
        self.assertIn("2 CVE(s)", error_msg)
        self.assertIn("OADP-1111", error_msg)
        self.assertIn("OADP-2222", error_msg)

    @patch(PATCH_GET_BUILDER_COMPONENTS)
    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_golang_builder_cve_fans_out(
        self, mock_create_tracker, mock_get_delivery, mock_get_konflux, mock_get_builder
    ):
        """A golang builder CVE should fan out to all components using the builder."""
        mock_get_delivery.return_value = None
        mock_get_builder.return_value = ["oadp-1-4-oadp-operator", "oadp-1-4-oadp-velero"]

        bug = self._make_jira_bug(
            "OADP-7902",
            is_vulnerability=True,
            labels=[
                "CVE-2026-32281",
                f"pscomponent:{GOLANG_BUILDER_DELIVERY_REPO}",
                "flaw:bz#2456333",
            ],
        )

        mock_tracker = Mock()
        mock_tracker.get_bug.return_value = bug
        mock_create_tracker.return_value = mock_tracker

        result = await process_bugs(self.mock_runtime, ["OADP-7902"])

        self.assertEqual(result.type, "RHSA")
        self.assertEqual(len(result.cves), 2)
        cve_components = {c.component for c in result.cves}
        self.assertEqual(cve_components, {"oadp-1-4-oadp-operator", "oadp-1-4-oadp-velero"})
        for cve in result.cves:
            self.assertEqual(cve.key, "CVE-2026-32281")

        flaw_ids = {i.id for i in result.issues.fixed if i.source == "bugzilla.redhat.com"}
        self.assertIn("2456333", flaw_ids)

    @patch(PATCH_GET_BUILDER_COMPONENTS)
    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_golang_builder_cve_no_consumers_raises(
        self, mock_create_tracker, mock_get_delivery, mock_get_konflux, mock_get_builder
    ):
        """A golang builder CVE with no builder-consuming components should raise RuntimeError."""
        mock_get_delivery.return_value = None
        mock_get_builder.return_value = []

        bug = self._make_jira_bug(
            "OADP-7902",
            is_vulnerability=True,
            labels=["CVE-2026-32281", f"pscomponent:{GOLANG_BUILDER_DELIVERY_REPO}"],
        )

        mock_tracker = Mock()
        mock_tracker.get_bug.return_value = bug
        mock_create_tracker.return_value = mock_tracker

        with self.assertRaises(RuntimeError) as ctx:
            await process_bugs(self.mock_runtime, ["OADP-7902"])

        self.assertIn("OADP-7902", str(ctx.exception))
        self.assertIn("no components use the builder", str(ctx.exception))

    @patch(PATCH_GET_BUILDER_COMPONENTS)
    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_golang_builder_cve_mixed_with_regular(
        self, mock_create_tracker, mock_get_delivery, mock_get_konflux, mock_get_builder
    ):
        """A golang builder CVE and a regular CVE should both produce associations."""
        mock_get_delivery.side_effect = lambda _rt, repo: {
            "oadp/oadp-velero-rhel9": "oadp-velero-container",
        }.get(repo)
        mock_get_konflux.side_effect = lambda _rt, comp: {
            "oadp-velero-container": "oadp-1-4-oadp-velero",
        }.get(comp)
        mock_get_builder.return_value = ["oadp-1-4-oadp-operator", "oadp-1-4-oadp-velero"]

        builder_bug = self._make_jira_bug(
            "OADP-7902",
            is_vulnerability=True,
            labels=["CVE-2026-32281", f"pscomponent:{GOLANG_BUILDER_DELIVERY_REPO}", "flaw:bz#2456333"],
        )
        regular_cve = self._make_jira_bug(
            "OADP-7792",
            is_vulnerability=True,
            labels=["CVE-2026-32280", "pscomponent:oadp/oadp-velero-rhel9", "flaw:bz#2456339"],
        )

        mock_tracker = Mock()
        mock_tracker.get_bug.side_effect = lambda k: {"OADP-7902": builder_bug, "OADP-7792": regular_cve}[k]
        mock_create_tracker.return_value = mock_tracker

        result = await process_bugs(self.mock_runtime, ["OADP-7902", "OADP-7792"])

        self.assertEqual(result.type, "RHSA")
        self.assertEqual(len(result.cves), 3)

        builder_cves = [c for c in result.cves if c.key == "CVE-2026-32281"]
        self.assertEqual(len(builder_cves), 2)

        regular_cves = [c for c in result.cves if c.key == "CVE-2026-32280"]
        self.assertEqual(len(regular_cves), 1)
        self.assertEqual(regular_cves[0].component, "oadp-1-4-oadp-velero")

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_empty_jira_list(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        """Empty/whitespace JIRA IDs should produce RHBA with no issues."""
        mock_tracker = Mock()
        mock_create_tracker.return_value = mock_tracker

        result = await process_bugs(self.mock_runtime, ["", "  ", ""])

        self.assertEqual(result.type, "RHBA")
        self.assertIsNone(result.issues)
        self.assertIsNone(result.cves)

    @patch(PATCH_GET_KONFLUX_COMPONENT)
    @patch(PATCH_GET_DELIVERY_REPO)
    @patch(PATCH_CREATE_TRACKER)
    async def test_multiple_cves(self, mock_create_tracker, mock_get_delivery, mock_get_konflux):
        """Multiple CVE bugs should all appear in the CVE associations list."""
        mock_get_delivery.side_effect = lambda _rt, repo: {
            "oadp/oadp-velero-rhel9": "oadp-velero-container",
            "oadp/oadp-operator-rhel9": "oadp-operator-container",
        }.get(repo)
        mock_get_konflux.side_effect = lambda _rt, comp: {
            "oadp-velero-container": "oadp-1-4-oadp-velero",
            "oadp-operator-container": "oadp-1-4-oadp-operator",
        }.get(comp)

        cve1 = self._make_jira_bug(
            "OADP-1001",
            is_vulnerability=True,
            labels=["CVE-2025-00001", "pscomponent:oadp/oadp-velero-rhel9", "flaw:bz#11111"],
        )
        cve2 = self._make_jira_bug(
            "OADP-1002",
            is_vulnerability=True,
            labels=["CVE-2025-00002", "pscomponent:oadp/oadp-operator-rhel9", "flaw:bz#22222"],
        )

        mock_tracker = Mock()
        mock_tracker.get_bug.side_effect = lambda k: {"OADP-1001": cve1, "OADP-1002": cve2}[k]
        mock_create_tracker.return_value = mock_tracker

        result = await process_bugs(self.mock_runtime, ["OADP-1001", "OADP-1002"])

        self.assertEqual(result.type, "RHSA")
        self.assertEqual(len(result.cves), 2)
        cve_keys = {c.key for c in result.cves}
        self.assertEqual(cve_keys, {"CVE-2025-00001", "CVE-2025-00002"})

        flaw_ids = {i.id for i in result.issues.fixed if i.source == "bugzilla.redhat.com"}
        self.assertEqual(flaw_ids, {"11111", "22222"})


if __name__ == "__main__":
    unittest.main()
