"""
Utility functions and object abstractions for general interactions
with BugTrackers
"""

import asyncio
import itertools
import os
import re
import urllib.parse
import xmlrpc.client
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import cached_property
from time import sleep
from typing import Dict, Iterable, List, Optional

import bugzilla
import requests
from artcommonlib import logutil
from artcommonlib.assembly import AssemblyTypes
from artcommonlib.jira_config import JIRA_EMAIL, verify_jira_client
from artcommonlib.util import is_ocp_delivery_repo
from errata_tool import Erratum
from errata_tool.bug import Bug as ErrataBug
from errata_tool.jira_issue import JiraIssue as ErrataJira
from jira import JIRA, Issue, JIRAError
from koji import ClientSession
from tenacity import retry, stop_after_attempt, wait_fixed

from elliottlib import constants, errata, exceptions
from elliottlib.cli import cli_opts
from elliottlib.errata_async import AsyncErrataAPI
from elliottlib.metadata import Metadata
from elliottlib.util import (
    chunk,
    get_component_by_delivery_repo,
    isolate_timestamp_in_release,
)

logger = logutil.get_logger(__name__)

# Product Security pscomponent values used for RHCOS tracker bugs.
# PS is transitioning from "rhcos" to "openshift/ose-rhel-coreos-{N}" (where N is
# a RHEL major version, e.g. 8, 9, 10); both the legacy value and the new pattern
# must be accepted for backward compatibility.
_RHCOS_PSCOMPONENT_RE = re.compile(r"^(rhcos|openshift/ose-rhel-coreos-\d+)$")


def is_rhcos_pscomponent(value: str) -> bool:
    """Return True if *value* is a recognised RHCOS pscomponent name.

    Matches the legacy ``"rhcos"`` label as well as the new
    ``"openshift/ose-rhel-coreos-{N}"`` pattern (any RHEL version).
    """
    return bool(_RHCOS_PSCOMPONENT_RE.match(value))


@dataclass(frozen=True)
class BugValidationResult:
    """Result of bug validation with ok status and reason for failure."""

    ok: bool
    reason: str

    def __bool__(self) -> bool:
        return self.ok


# This is easier to patch in unit tests
def datetime_now():
    return datetime.now(timezone.utc)


def get_jira_bz_bug_ids(bug_ids):
    ids = cli_opts.id_convert_str(bug_ids)
    jira_ids = {b for b in ids if JIRABug.looks_like_a_jira_bug(b)}
    bz_ids = {int(b) for b in ids if not JIRABug.looks_like_a_jira_bug(b)}
    return jira_ids, bz_ids


class Bug:
    def __init__(self, bug_obj):
        self.bug = bug_obj

    def __str__(self):
        return str(self.id)

    def __repr__(self):
        return f'{self.__class__.__name__}:{self.id}'

    @property
    def id(self):
        raise NotImplementedError

    def created_days_ago(self):
        created_date = self.creation_time_parsed()
        return (datetime_now() - created_date).days

    def creation_time_parsed(self):
        raise NotImplementedError

    @property
    def corresponding_flaw_bug_ids(self):
        raise NotImplementedError

    @property
    def whiteboard_component(self):
        raise NotImplementedError

    def all_advisory_ids(self):
        raise NotImplementedError

    def is_tracker_bug(self):
        raise NotImplementedError

    def is_invalid_tracker_bug(self):
        raise NotImplementedError

    def is_flaw_bug(self):
        return self.product == "Security Response" and self.component in ("vulnerability", "vulnerability-draft")

    def is_vulnerability_draft_bug(self):
        return self.product == "Security Response" and self.component == "vulnerability-draft"

    def make_summary_with_target_version(self, major_version: int, minor_version: int) -> str:
        """Given an OCPBUGS bug summary and the major and minor version numbers,
        ensure that the summary starts/ends with the correct target version.
        :param summary: The bug summary string
        :param major_version: The major version number (e.g., 4 for 4.18)
        :param minor_version: The minor version number (e.g., 18 for 4.18)
        :return: The summary with the correct version prefix/suffix
        """
        if self.has_valid_target_version_in_summary(major_version, minor_version):
            # If the summary already has the correct version, return it as is
            return self.summary
        expected_suffix = f"[openshift-{major_version}.{minor_version}]"
        version_suffix_pattern = r"\[openshift[^\]]*\]"
        if m := re.search(version_suffix_pattern, self.summary):
            found = m.group(0)
            new_s = self.summary.replace(found, expected_suffix)
        else:
            new_s = f"{self.summary} {expected_suffix}"
        return new_s

    def has_valid_target_version_in_summary(self, major_version: int, minor_version: int):
        """Check if the bug summary has the correct OCP version."""
        accepted_tags = [
            f"[openshift-{major_version}.{minor_version}]",
            f"[openshift-{major_version}.{minor_version}.z]",
            f"[openshift-{major_version}.{minor_version}.0]",
        ]
        for tag in accepted_tags:
            if self.summary.endswith(tag) or self.summary.startswith(tag):
                return True
        return False

    def is_ocp_bug(self):
        raise NotImplementedError

    @property
    def component(self):
        raise NotImplementedError

    @property
    def product(self):
        raise NotImplementedError

    @property
    def bug_class(self) -> str:
        raise NotImplementedError

    @property
    def cve_id(self):
        if not (self.is_tracker_bug() or self.is_flaw_bug()):
            return None
        cve_id = re.search(r'CVE-\d+-\d+', self.summary)
        if cve_id:
            return cve_id.group()
        return None

    @staticmethod
    def get_target_release(bugs: List) -> str:
        """
        Pass in a list of bugs and get their target release version back.
        Raises exception if different MAJOR.MINOR target releases are found.

        :param bugs: List[Bug] instance
        """
        invalid_bugs = []

        # capture target_release -> bug ids
        target_releases = dict()

        # There can be multiple target_release values for a MAJOR.MINOR
        # so capture unique MAJOR.MINOR versions found
        target_release_versions = set()

        if not bugs:
            raise ValueError("bugs should be a non empty list")

        for bug in bugs:
            # make sure it's a list with a valid str value
            field_exists = isinstance(bug.target_release, list) and len(bug.target_release) > 0
            if not field_exists:
                invalid_bugs.append(bug)
                continue

            target_rel = re.match(r'(\d+\.\d+)(?:\.[0|z])?', bug.target_release[0])
            if not target_rel:
                invalid_bugs.append(bug)
                continue

            # capture the MAJOR.MINOR version
            target_release_versions.add(target_rel.group(1))

            tr = bug.target_release[0]
            if tr not in target_releases:
                target_releases[tr] = set()
            target_releases[tr].add(bug.id)

        if invalid_bugs:
            err = 'target_release should be a list with a string matching regex (digit+.digit+(.[0|z])?)'
            for b in invalid_bugs:
                err += f'\n bug: {b.id}, target_release: {b.target_release} '
            raise ValueError(err)

        if len(target_release_versions) != 1:
            err = (
                f'Found target_releases for different MAJOR.MINOR versions: {target_releases}. '
                'There should be only 1 MAJOR.MINOR version for all bugs. Fix the offending bug(s) and try again.'
            )
            raise ValueError(err)

        return sorted(target_releases.keys())[0]


class BugzillaBug(Bug):
    def __getattr__(self, attr):
        if attr in self.__dict__:
            return getattr(self, attr)
        return getattr(self.bug, attr)

    def __init__(self, bug_obj):
        super().__init__(bug_obj)

    @property
    def id(self):
        return self.bug.id

    @property
    def product(self):
        return self.bug.product

    @property
    def component(self):
        return self.bug.component

    @property
    def target_release(self):
        return self.bug.target_release

    @property
    def sub_component(self):
        if hasattr(self.bug, 'sub_component'):
            return self.bug.sub_component
        else:
            return None

    @property
    def corresponding_flaw_bug_ids(self):
        return self.bug.blocks

    @property
    def bug_class(self):
        return 'bugzilla'

    @property
    def whiteboard_component(self):
        """Get whiteboard component value of a bug.

        An OCP cve tracker has a whiteboard value "component:<component_name>"
        to indicate which component the bug belongs to.

        :returns: a string if a value is found, otherwise None
        """
        marker = r'component:\s*(\S+)'
        tmp = re.search(marker, self.bug.whiteboard)
        if tmp and len(tmp.groups()) == 1:
            component_name = tmp.groups()[0]
            return component_name
        return None

    def is_tracker_bug(self):
        has_keywords = set(constants.TRACKER_BUG_KEYWORDS).issubset(set(self.keywords))
        has_whiteboard_component = bool(self.whiteboard_component)

        if not (has_keywords and has_whiteboard_component):
            missing = []
            if not has_keywords:
                missing_keywords = set(constants.TRACKER_BUG_KEYWORDS) - set(self.keywords)
                missing.append(f"- This bug lacks the required keyword(s): {missing_keywords}")
            if not has_whiteboard_component:
                missing.append("- Missing Whiteboard component")
            return BugValidationResult(ok=False, reason="\n".join(missing))

        return BugValidationResult(ok=True, reason="")

    def is_invalid_tracker_bug(self):
        tracker_result = self.is_tracker_bug()
        if tracker_result.ok:
            return BugValidationResult(ok=False, reason="")

        if 'WeaknessTracking' in self.keywords:
            # See e.g. https://bugzilla.redhat.com/show_bug.cgi?id=2092289. This bug is not a CVE tracker
            return BugValidationResult(ok=False, reason="")

        has_cve_in_summary = bool(re.search(r'CVE-\d+-\d+', self.summary))
        has_keywords = set(constants.TRACKER_BUG_KEYWORDS).issubset(set(self.keywords))

        if not (has_keywords or has_cve_in_summary):
            return BugValidationResult(ok=False, reason="")

        properties = []
        if has_cve_in_summary:
            properties.append("- Has CVE identifier in summary so this is registered as a bug")
        properties.append(tracker_result.reason)

        return BugValidationResult(ok=True, reason="\n".join(properties))

    def all_advisory_ids(self):
        return ErrataBug(self.id).all_advisory_ids

    def is_ocp_bug(self):
        return self.product == constants.BUGZILLA_PRODUCT_OCP

    def creation_time_parsed(self):
        return datetime.strptime(str(self.bug.creation_time), '%Y%m%dT%H:%M:%S').replace(tzinfo=timezone.utc)


class JIRABug(Bug):
    def __getattr__(self, attr):
        if attr in self.__dict__:
            return getattr(self, attr)
        return getattr(self.bug.fields, attr)

    def __init__(self, bug_obj: Issue):
        super().__init__(bug_obj)

    @property
    def id(self):
        return self.bug.key

    @property
    def weburl(self):
        return self.bug.permalink()

    @property
    def component(self):
        try:
            component0 = self.bug.fields.components[0].name
            return component0.split('/')[0].strip()
        except IndexError:
            logger.error('No component set for bug %s', self.bug.key)
            raise

    @property
    def status(self):
        return self.bug.fields.status.name

    @property
    def security_level(self):
        try:
            return self.bug.fields.security
        except AttributeError:
            return None

    def is_tracker_bug(self):
        has_whiteboard_component = bool(self.whiteboard_component)

        if self.is_type_vulnerability():
            if not has_whiteboard_component:
                return BugValidationResult(ok=False, reason="- Missing Whiteboard component")
            return BugValidationResult(ok=True, reason="")

        has_keywords = set(constants.TRACKER_BUG_KEYWORDS).issubset(set(self.keywords))
        has_linked_flaw = bool(self.corresponding_flaw_bug_ids)

        if not (has_keywords and has_whiteboard_component and has_linked_flaw):
            missing = []
            if not has_keywords:
                missing_keywords = set(constants.TRACKER_BUG_KEYWORDS) - set(self.keywords)
                missing.append(f"- This bug lacks the required keyword(s): {missing_keywords}")
            if not has_whiteboard_component:
                missing.append("- Missing Whiteboard component")
            if not has_linked_flaw:
                missing.append("- Missing flaw bug links")
            return BugValidationResult(ok=False, reason="\n".join(missing))

        return BugValidationResult(ok=True, reason="")

    def is_invalid_tracker_bug(self):
        tracker_result = self.is_tracker_bug()
        if tracker_result.ok:
            return BugValidationResult(ok=False, reason="")

        if 'WeaknessTracking' in self.keywords:
            # See e.g. https://issues.redhat.com/browse/OCPBUGS-5804. This is not to be regarded a tracking bug.
            return BugValidationResult(ok=False, reason="")
        if 'art:cloned-kernel-bug' in self.keywords:
            # Bugs for advance-shipped kernel builds should not be regarded as a tracker. They might look like one,
            # but they are not invalid.
            # Context in this thread: https://redhat-internal.slack.com/archives/C04SCM5AYE4/p1685524912511489?thread_ts=1685489306.568039&cid=C04SCM5AYE4
            # This is likely not the end state, but at least for the time being.
            return BugValidationResult(ok=False, reason="")

        has_cve_in_summary = bool(re.search(r'CVE-\d+-\d+', self.summary))
        has_keywords = set(constants.TRACKER_BUG_KEYWORDS).issubset(set(self.keywords))
        has_linked_flaw = bool(self.corresponding_flaw_bug_ids)

        if not (has_keywords or has_cve_in_summary or has_linked_flaw):
            return BugValidationResult(ok=False, reason="")

        properties = []
        if has_cve_in_summary:
            properties.append("- Has CVE identifier in summary so this is registered as a bug")
        properties.append(tracker_result.reason)
        return BugValidationResult(ok=True, reason="\n".join(properties))

    @property
    def summary(self):
        return self.bug.fields.summary

    def update_summary(self, new_summary, noop=False):
        if noop:
            logger.info(f"Would have updated summary: {new_summary}")
            return
        else:
            # Update summary field
            self.bug.update(fields={"summary": new_summary})

    @property
    def blocks(self):
        return self._get_blocks()

    @property
    def keywords(self):
        return self.bug.fields.labels

    @property
    def corresponding_flaw_bug_ids(self):
        flaw_bug_ids = []
        for label in self.bug.fields.labels:
            if str(label).startswith("flaw"):
                match = re.match(r'flaw:bz#(\d+)', label)
                if match:
                    flaw_bug_ids.append(match[1])
        return [int(f) for f in flaw_bug_ids]

    @property
    def version(self):
        return [x.name for x in self.bug.fields.versions]

    @property
    def target_release(self):
        tr_field = getattr(self.bug.fields, JIRABugTracker.field_target_version)
        if not tr_field:
            raise ValueError(f'bug {self.id} does not have `Target Version` field set')
        if len(tr_field) > 1:
            # Some bugs (e.g. OCPBUGS-39183) have multiple target versions set. This is not expected.
            # Usually when this happens, we edit the bug to remove the incorrect target versions.
            # However in some cases, those incorrect target versions have the archived flag set to True,
            # which means we can't remove them.
            # To work around this, we'll filter out the archived target versions.
            active_target_versions = [x.name for x in tr_field if not x.archived]
            if active_target_versions:
                return active_target_versions
        return [x.name for x in tr_field]

    @property
    def sub_component(self):
        component0 = self.bug.fields.components[0].name
        split = component0.split('/')
        if len(split) < 2:
            return None
        return split[1].strip()

    @property
    def resolution(self):
        return str(self.bug.fields.resolution)

    @property
    def depends_on(self):
        return self._get_depends()

    @property
    def release_blocker(self):
        return self._get_release_blocker()

    @property
    def severity(self):
        return self._get_severity()

    @property
    def product(self):
        return self.bug.fields.project.key

    @property
    def bug_class(self):
        return 'jira'

    @property
    def cve_id(self):
        if self.is_type_vulnerability():
            return getattr(self.bug.fields, JIRABugTracker.field_cve_id)
        if not (self.is_tracker_bug() or self.is_flaw_bug()):
            return None
        cve_id = re.search(r'CVE-\d+-\d+', self.summary)
        if cve_id:
            return cve_id.group()
        return None

    @property
    def alias(self):
        # TODO: See usage. this can be correct or incorrect based in usage.
        return self.bug.fields.labels

    _ART_PSCOMPONENT_RE = re.compile(r'art:pscomponent:\s*(\S+)')
    _PSCOMPONENT_RE = re.compile(r'pscomponent:\s*(\S+)')

    @cached_property
    def whiteboard_component(self):
        """Get whiteboard component value of a bug.

        An OCP cve tracker uses custom field "Downstream Component Name"
        or a label "pscomponent:<component_name>"
        to indicate which component the bug belongs to.

        Note ART has the ability to overwrite this field for ART's build pipeline
        with label "art:pscomponent:<component_name>".

        :returns: a string if a value is found, otherwise None
        """
        labels = getattr(self.bug.fields, 'labels', None) or []
        # If label "art:pscomponent:<component_name>" is set,
        # return the component name from the label
        pscomponent = next((m.group(1) for label in labels if (m := self._ART_PSCOMPONENT_RE.match(label))), None)
        if pscomponent:
            return self._normalize_component(pscomponent)
        # If this bug is of type vulnerability, return the component name from the custom "Downstream Component Name" field
        if self.is_type_vulnerability() and (
            pscomponent := getattr(self.bug.fields, JIRABugTracker.field_cve_component, None)
        ):
            return self._normalize_component(pscomponent)
        # Fall back to the label "pscomponent:<component_name>"
        pscomponent = next((m.group(1) for label in labels if (m := self._PSCOMPONENT_RE.match(label))), None)
        if pscomponent:
            return self._normalize_component(pscomponent)
        return pscomponent

    @staticmethod
    def _normalize_component(component: str) -> str:
        """Normalize a component name.

        Some bugs have a duplicated component value in the format
        "component/component" (e.g. "openshift-golang-builder-container/openshift-golang-builder-container").
        This method normalizes such values by removing the duplicate prefix.
        """
        if '/' in component:
            parts = component.split('/', 1)
            if parts[0] == parts[1]:
                return parts[0]
        return component

    def _get_release_blocker(self):
        # release blocker can be ['None','Approved'=='+','Proposed'=='?','Rejected'=='-']
        field = getattr(self.bug.fields, JIRABugTracker.field_release_blocker)
        if field:
            return field.value == 'Approved'
        return False

    def _get_blocked_reason(self):
        field = getattr(self.bug.fields, JIRABugTracker.field_blocked_reason)
        if field:
            return field.value
        return None

    def _get_severity(self):
        field = getattr(self.bug.fields, JIRABugTracker.field_severity)
        if field:
            if "Urgent" in field.value:
                return "Urgent"
            if "High" in field.value:
                return "High"
            if "Medium" in field.value:
                return "Medium"
            if "Low" in field.value:
                return "Low"
        return None

    def all_advisory_ids(self):
        return ErrataJira(self.id).all_advisory_ids

    def creation_time_parsed(self):
        return datetime.strptime(str(self.bug.fields.created), '%Y-%m-%dT%H:%M:%S.%f%z')

    def is_ocp_bug(self):
        return self.bug.fields.project.key == "OCPBUGS" and not self.is_placeholder_bug()

    def is_type_vulnerability(self):
        return self.bug.fields.issuetype.name == "Vulnerability"

    def is_placeholder_bug(self):
        return ('Placeholder' in self.summary) and (self.component == 'Release') and ('Automation' in self.keywords)

    def _get_blocks(self):
        blocks = []
        for link in self.bug.fields.issuelinks:
            # link "blocks"
            if link.type.name == "Blocks" and hasattr(link, "outwardIssue"):
                blocks.append(link.outwardIssue.key)
            # link "is depended on by"
            if link.type.name == "Depend" and hasattr(link, "inwardIssue"):
                blocks.append(link.inwardIssue.key)
        return blocks

    def _get_depends(self):
        depends = []
        for link in self.bug.fields.issuelinks:
            # link "is blocked by"
            if link.type.name == "Blocks" and hasattr(link, "inwardIssue"):
                depends.append(link.inwardIssue.key)
            # link "depends on"
            if link.type.name == "Depend" and hasattr(link, "outwardIssue"):
                depends.append(link.outwardIssue.key)
        return depends

    @staticmethod
    def looks_like_a_jira_bug(bug_id):
        pattern = re.compile(r'\w+-\d+')
        return pattern.match(str(bug_id))


class BugTracker:
    def __init__(self, config: dict, tracker_type: str):
        self.config = config
        self._server = self.config.get('server', '')
        self.type = tracker_type

    def component_filter(self, filter_name='default') -> List:
        return self.config.get('filters', {}).get(filter_name)

    def target_release(self) -> List:
        return self.config.get('target_release')

    def search(self, status, search_filter, verbose=False, **kwargs):
        raise NotImplementedError

    def blocker_search(self, status, search_filter, verbose=False, **kwargs):
        raise NotImplementedError

    def cve_tracker_search(self, status, search_filter, verbose=False, **kwargs):
        raise NotImplementedError

    def get_bug(self, bugid, **kwargs):
        raise NotImplementedError

    def get_bugs(self, bugids: List, permissive=False, **kwargs):
        raise NotImplementedError

    def get_bugs_map(self, bugids: List, permissive: bool = False, **kwargs) -> Dict:
        id_bug_map = {}
        if not bugids:
            return id_bug_map
        bugs = self.get_bugs(bugids, permissive=permissive, **kwargs)
        for bug in bugs:
            id_bug_map[bug.id] = bug
        return id_bug_map

    def remove_bugs(self, advisory_obj, bugids: List, noop=False):
        raise NotImplementedError

    def attach_bugs(self, bugids: List, advisory_id: int = 0, advisory_obj: Erratum = None, noop=False, verbose=False):
        raise NotImplementedError

    def add_comment(self, bugid, comment: str, private: bool, noop=False):
        raise NotImplementedError

    def get_comments(self, bugid):
        """Get all comments for a bug. Must be implemented by subclasses."""
        raise NotImplementedError

    def add_invalid_summary_comment(
        self, bug: Bug, major_version: int, minor_version: int, private: bool = False, noop=False
    ):
        """Add comment explaining tracker has invalid summary format."""
        marker = "[ART-AUTOMATION: invalid-summary]"
        comment = f"""This tracker bug has an invalid summary format.

        Expected: Summary should start or end with one of:
        - [openshift-{major_version}.{minor_version}]
        - [openshift-{major_version}.{minor_version}.z]
        - [openshift-{major_version}.{minor_version}.0]

        Current summary: {bug.summary}

        ----
        {marker}
        """
        return self.add_comment_once(bug.id, comment, marker, private, noop)

    def add_invalid_tracker_comment(self, bugid: str, validation_reason: str, private: bool = False, noop=False):
        """Add comment explaining bug looks like CVE tracker but is invalid."""
        marker = "[ART-AUTOMATION: invalid-tracker]"
        comment = f"""This bug looks like a CVE tracker but is not properly configured.

{validation_reason or "Missing required tracker attributes."}

Please complete tracker setup or remove CVE/SecurityTracking indicators.

----
{marker}
"""
        return self.add_comment_once(bugid, comment, marker, private, noop)

    def add_comment_once(self, bugid, comment: str, marker: str, private: bool = False, noop=False):
        """Add a comment to a bug only if a comment with the given marker doesn't already exist."""
        # Check if we've already commented
        try:
            existing_comments = self.get_comments(bugid)
            for existing_comment in existing_comments:
                if marker in existing_comment:
                    logger.info(f"Skipping comment on {bugid} - marker '{marker}' already exists")
                    return False
        except Exception as e:
            logger.warning(f"Failed to check existing comments on {bugid}: {e}. Proceeding with comment.")

        # Add the comment
        self.add_comment(bugid, comment, private=private, noop=noop)
        return True

    def create_bug(self, bug_title, bug_description, target_status, keywords: List, noop=False):
        raise NotImplementedError

    def _update_bug_status(self, bugid, target_status):
        raise NotImplementedError

    @staticmethod
    def advisory_bug_ids(advisory_obj):
        raise NotImplementedError

    @staticmethod
    def id_convert(id_string):
        raise NotImplementedError

    def create_placeholder(self, noop=False):
        title = f"Placeholder bug for OCP {self.config.get('target_release')[0]} release"
        return self.create_bug(title, title, "VERIFIED", ["Automation"], noop)

    def create_textonly(self, bug_title, bug_description, noop=False):
        return self.create_bug(bug_title, bug_description, "VERIFIED", [], noop)

    def update_bug_status(
        self, bug: Bug, target_status: str, comment: Optional[str] = None, log_comment: bool = True, noop=False
    ):
        """Update bug status and optionally leave a comment
        :return: True if but status has been actually updated
        """
        current_status = bug.status
        action = f'changed {bug.id} from {current_status} to {target_status}'
        if current_status == target_status:
            logger.info(f'{bug.id} is already on {target_status}')
            return False
        elif noop:
            logger.info(f"Would have {action}")
        else:
            self._update_bug_status(bug.id, target_status)
            logger.info(action)

        comment_lines = []
        if log_comment:
            comment_lines.append(f'Elliott changed bug status from {current_status} to {target_status}.')
        if comment:
            comment_lines.append(comment)
        if comment_lines:
            self.add_comment(bug.id, '\n'.join(comment_lines), private=True, noop=noop)
        return True

    @staticmethod
    def get_corresponding_flaw_bugs(
        tracker_bugs: List[Bug], flaw_bug_tracker, strict: bool = True, verbose: bool = False
    ) -> (Dict, Dict):
        """Get corresponding flaw bug objects for given list of tracker bug objects.
        flaw_bug_tracker object to fetch flaw bugs from

        :return: (tracker_flaws, flaw_id_bugs): tracker_flaws is a dict with tracker bug id as key and list of flaw
        bug id as value, flaw_id_bugs is a dict with flaw bug id as key and flaw bug object as value
        """
        bug_tracker = flaw_bug_tracker
        flaw_bugs = bug_tracker.get_flaw_bugs(
            list(set(sum([t.corresponding_flaw_bug_ids for t in tracker_bugs], []))),
            strict=strict,
            verbose=verbose,
        )
        flaw_tracker_map = {bug.id: {'bug': bug, 'trackers': []} for bug in flaw_bugs}

        # Validate that each tracker has a corresponding flaw bug
        # and a whiteboard component
        trackers_with_no_flaws = set()
        trackers_with_invalid_components = set()
        for t in tracker_bugs:
            component = t.whiteboard_component
            if not component:
                trackers_with_invalid_components.add(t.id)
                continue

            flaw_bug_ids = [i for i in t.corresponding_flaw_bug_ids if i in flaw_tracker_map]
            if not len(flaw_bug_ids):
                trackers_with_no_flaws.add(t.id)
                continue

            for f_id in flaw_bug_ids:
                flaw_tracker_map[f_id]['trackers'].append(t)

        error_msg = ''
        if trackers_with_no_flaws:
            error_msg += (
                f'Cannot find any corresponding flaw bugs for these trackers: {sorted(trackers_with_no_flaws)}. '
            )

        if trackers_with_invalid_components:
            error_msg += (
                "These trackers do not have a valid whiteboard component value:"
                f" {sorted(trackers_with_invalid_components)}."
            )

        if error_msg:
            if strict:
                raise exceptions.ElliottFatalError(error_msg)
            else:
                logger.warning(error_msg)

        invalid_trackers = trackers_with_no_flaws | trackers_with_invalid_components
        tracker_flaws = {
            t.id: [b for b in t.corresponding_flaw_bug_ids if b in flaw_tracker_map]
            for t in tracker_bugs
            if t.id not in invalid_trackers
        }
        return tracker_flaws, flaw_tracker_map

    def get_tracker_bugs(self, bug_ids: List, strict: bool = False, verbose: bool = False):
        raise NotImplementedError

    def get_flaw_bugs(self, bug_ids: List, strict: bool = True, verbose: bool = False):
        raise NotImplementedError


class JIRABugTracker(BugTracker):
    JIRA_BUG_BATCH_SIZE = 50

    # Enable security level filtering in JIRA queries
    # If set to True, the JIRA queries will filter out bugs that have "Security" field value and does not match
    # the security level defined in the config.
    # If set to False, the JIRA queries will not filter by security level.
    ENABLE_SECURITY_LEVEL_FILTERING = True

    # There are several @property function defined, which requires the values to be available at compile time
    # We later override them at runtime, so that if the field name changes, we'll still get the updated one
    field_target_version = 'customfield_10855'  # "Target Version"
    field_release_blocker = 'customfield_10847'  # "Release Blocker"
    field_blocked_reason = 'customfield_10483'  # "Blocked Reason"
    field_severity = 'customfield_10840'  # "Severity"
    field_cve_id = 'customfield_10667'  # "CVE ID"
    field_cve_component = 'customfield_10669'  # "Downstream Component Name"
    field_cve_is_embargo = 'customfield_10860'  # "Embargo Status"
    field_release_notes_text = 'customfield_10783'  # "Release Notes Text"
    field_release_notes_type = 'customfield_10785'  # "Release Notes Type"
    field_security_levels = 'level'  # "Security Levels"

    @staticmethod
    def get_config(runtime) -> Dict:
        from artcommonlib.jira_config import JIRA_SERVER_URL

        bug_config = runtime.gitdata.load_data(key='bug', replace_vars=runtime.group_config.vars).data
        # construct config so that all jira_config keys become toplevel keys
        jira_config = bug_config.pop('jira_config')
        for key in jira_config:
            if key in bug_config:
                raise ValueError(f"unexpected: top level config contains same key ({key}) as jira_config")
            bug_config[key] = jira_config[key]
        # JIRA server is hardcoded (not read from bug.yml)
        bug_config['server'] = JIRA_SERVER_URL
        return bug_config

    def login(self, token_auth=None) -> JIRA:
        if not token_auth:
            token_auth = os.environ.get("JIRA_TOKEN")

            if not token_auth:
                raise ValueError(f"elliott requires login credentials for {self._server}. Set a JIRA_TOKEN env var ")
        username = self.config.get('user') or JIRA_EMAIL
        if username is None:
            raise ValueError(f"elliott requires login credentials for {self._server}. Set a JIRA_EMAIL env var ")

        client = JIRA(server=self._server, basic_auth=(username, token_auth))
        verify_jira_client(client)

        return client

    @retry(reraise=True, stop=stop_after_attempt(10), wait=wait_fixed(30))
    def _init_fields(self):
        for f in self._client.fields():
            if f['name'] == 'Target Version':
                self.field_target_version = f['id']
            if f['name'] == 'Release Blocker':
                self.field_release_blocker = f['id']
            if f['name'] == 'Blocked Reason':
                self.field_blocked_reason = f['id']
            if f['name'] == 'Severity':
                self.field_severity = f['id']
            if f['name'] == 'Release Notes Text':
                self.field_release_notes_text = f['id']
            if f['name'] == 'Release Notes Type':
                self.field_release_notes_type = f['id']

    def __init__(self, config):
        super().__init__(config, 'jira')
        self.project = self.config.get('project', '')
        self._client: JIRA = self.login()
        self._init_fields()
        self._available_target_versions = None

    @retry(reraise=True, stop=stop_after_attempt(3), wait=wait_fixed(5))
    def _get_available_target_versions(self) -> list[str]:
        """Get all available target versions for the JIRA project.

        Returns a list of target version names that exist in the JIRA project's "Target Version" custom field.
        This is cached after the first call to avoid repeated API calls.

        Uses the createmeta API for JIRA Cloud (which does not support project_issue_types/project_issue_fields),
        and the newer project_issue_types/project_issue_fields API for JIRA Server/DC.
        """
        if self._available_target_versions is not None:
            return self._available_target_versions

        try:
            if self._client.deploymentType == "Cloud":
                target_versions = self._get_target_versions_via_createmeta()
            else:
                target_versions = self._get_target_versions_via_project_issue_types()

            self._available_target_versions = target_versions
            logger.info(f"Found {len(self._available_target_versions)} target versions in JIRA project {self.project}")
            return self._available_target_versions
        except Exception as e:
            logger.error(f"Failed to fetch target versions for project {self.project}: {e}")
            self._available_target_versions = []
            return self._available_target_versions

    def _get_target_versions_via_createmeta(self) -> list[str]:
        """
        Fetch available target versions using the createmeta API (works on JIRA Cloud).

        Return Value(s):
            list[str]: List of target version names for the Bug issue type.
        """
        # Use createmeta API which is compatible with newer JIRA Cloud instances
        create_meta = self._client.createmeta(projectKeys=[self.project], expand='projects.issuetypes.fields')

        target_versions = []
        # Navigate through the createmeta structure to find target version field
        if create_meta and 'projects' in create_meta:
            for project in create_meta['projects']:
                if project.get('key') == self.project:
                    for issue_type in project.get('issuetypes', []):
                        if issue_type.get('name') == 'Bug':
                            fields = issue_type.get('fields', {})
                            target_field = fields.get(self.field_target_version)
                            if target_field and 'allowedValues' in target_field:
                                for v in target_field['allowedValues']:
                                    if 'name' in v:
                                        target_versions.append(v['name'])
                            break
                    break
        return target_versions

    def _get_target_versions_via_project_issue_types(self) -> list[str]:
        """
        Fetch available target versions using project_issue_types/project_issue_fields APIs
        (works on JIRA Server/DC 8.4+).

        Return Value(s):
            list[str]: List of target version names for the Bug issue type.
        """
        issue_types = self._client.project_issue_types(self.project)

        bug_issue_type = None
        for issue_type in issue_types:
            if getattr(issue_type, 'name', None) == 'Bug':
                bug_issue_type = issue_type
                break

        if not bug_issue_type:
            logger.warning(f"Bug issue type not found in JIRA project {self.project}")
            return []

        bug_id = getattr(bug_issue_type, 'id', None)
        fields = self._client.project_issue_fields(self.project, bug_id)

        target_versions = []
        for field in fields:
            if getattr(field, 'fieldId', None) == self.field_target_version:
                allowed_values = getattr(field, 'allowedValues', None)
                if allowed_values:
                    for v in allowed_values:
                        version_name = getattr(v, 'name', None)
                        if version_name:
                            target_versions.append(version_name)
                break
        return target_versions

    @property
    def product(self):
        return self.project

    def looks_like_a_jira_project_bug(self, bug_id) -> bool:
        pattern = re.compile(rf'{self.project}-\d+')
        return bool(pattern.match(str(bug_id)))

    def get_bug(self, bugid: str, **kwargs) -> JIRABug:
        return JIRABug(self._client.issue(bugid, **kwargs))

    def get_bugs(self, bugids: List[str], permissive=False, verbose=False, **kwargs) -> List[JIRABug]:
        invalid_bugs = [b for b in bugids if not self.looks_like_a_jira_project_bug(b)]
        if invalid_bugs:
            logger.warn(f"Cannot fetch bugs from a different project (current project: {self.project}): {invalid_bugs}")
        bugids = [b for b in bugids if self.looks_like_a_jira_project_bug(b)]
        if not bugids:
            return []

        # Split the request in chunks, in order not to fall into
        # jira.exceptions.JIRAError for request header size too large
        bugs = []
        for chunk_of_bugs in chunk(list(bugids), self.JIRA_BUG_BATCH_SIZE):
            query = self._query(bugids=chunk_of_bugs, with_target_release=False)
            if verbose:
                logger.info(query)
            bugs.extend(self._search(query))

        if len(bugs) < len(bugids):
            bugids_not_found = set(bugids) - {b.id for b in bugs}
            msg = f"Some bugs could not be fetched ({len(bugids) - len(bugs)}): {bugids_not_found}"
            if not permissive:
                raise ValueError(msg)
            else:
                logger.warn(msg)
        return bugs

    def get_bug_remote_links(self, bug: JIRABug):
        remote_links = self._client.remote_links(bug)
        link_dict = {}
        for link in remote_links:
            if link.__contains__('relationship'):
                link_dict[link.relationship] = link.object.url
        return link_dict

    def create_bug(
        self, bug_title: str, bug_description: str, target_status: str, keywords: List, noop=False
    ) -> JIRABug:
        fields = {
            'issuetype': {'name': 'Bug'},
            'components': [{'name': 'Release'}],
            'summary': bug_title,
            'labels': keywords,
            'description': bug_description,
        }
        return self.create_issue(fields=fields, target_status=target_status, noop=noop)

    def create_issue(
        self,
        fields: Dict,
        target_status: Optional[str] = None,
        target_releases: Optional[List[str]] = None,
        versions: Optional[List[str]] = None,
        noop: bool = False,
    ) -> JIRABug:
        """Create a JIRA issue, filling in tracker defaults when fields omit them.

        Args:
            fields: Raw JIRA issue fields to submit. The mapping may omit
                `project`, `versions`, and target-version fields because this
                helper fills them from tracker configuration when needed.
            target_status: Optional workflow status to transition the new issue
                to after creation.
            target_releases: Optional target-version values to use instead of the
                tracker's configured target releases.
            versions: Optional affects-version values to use instead of the
                tracker's configured versions.
            noop: If `True`, log the create request without creating the issue.

        Returns:
            JIRABug | None: The created issue wrapper, or `None` when `noop` is
            enabled.
        """
        fields = fields.copy()
        fields.setdefault('project', {'key': self.project})
        if versions is None:
            versions = self.config.get('version')
        if versions and 'versions' not in fields:
            fields['versions'] = [{'name': version} for version in versions]
        if target_releases is None:
            target_releases = self.target_release()
        if target_releases and self.field_target_version not in fields:
            fields[self.field_target_version] = [{'name': target_release} for target_release in target_releases]
        if noop:
            logger.info(f"Would have created JIRA Issue with status={target_status} and fields={fields}")
            return
        issue = self._client.create_issue(fields=fields)
        if target_status:
            self._client.transition_issue(issue, target_status)
        return JIRABug(issue)

    def _update_bug_status(self, bugid, target_status):
        return self._client.transition_issue(bugid, target_status)

    def add_comment(self, bugid: str, comment: str, private: bool, noop=False):
        if noop:
            logger.info(f"Would have added a private={private} comment to {bugid}: {comment}")
            return
        if private:
            self._client.add_comment(bugid, comment, visibility={'type': 'group', 'value': 'Red Hat Employee'})
        else:
            self._client.add_comment(bugid, comment)

    def get_comments(self, bugid: str) -> List[str]:
        """Get all comment bodies for a JIRA bug."""
        issue = self._client.issue(bugid)
        comments = issue.fields.comment.comments
        return [comment.body for comment in comments]

    def _query(
        self,
        bugids: Optional[List] = None,
        status: Optional[List] = None,
        target_release: Optional[List] = None,
        include_labels: Optional[List] = None,
        exclude_labels: Optional[List] = None,
        with_target_release: bool = True,
        search_filter: str = None,
        custom_query: str = None,
    ) -> str | None:
        if target_release and with_target_release:
            raise ValueError("cannot use target_release and with_target_release together")
        if not target_release and with_target_release:
            target_release = self.target_release()

        if target_release:
            available_versions = self._get_available_target_versions()
            if not available_versions:
                logger.warning(
                    f"Could not fetch available target versions for project {self.project}. Proceeding with original query."
                )
            else:
                valid_target_releases = [tr for tr in target_release if tr in available_versions]
                invalid_target_releases = [tr for tr in target_release if tr not in available_versions]

                if invalid_target_releases:
                    logger.warning(
                        f"Target versions {invalid_target_releases} do not exist in JIRA project {self.project}. "
                        f"They will be excluded from the query."
                    )

                if not valid_target_releases:
                    logger.warning(
                        f"No valid target versions found for query. All requested versions do not exist in JIRA project {self.project}."
                    )
                    logger.warning(
                        f"Target version filtering removed configured versions. "
                        f"Original: {target_release}, After filtering: (none)"
                    )
                    logger.info("All configured target versions were filtered out. Returning empty result set.")
                    return None
                elif len(valid_target_releases) < len(target_release):
                    logger.warning(
                        f"Target version filtering removed configured versions. "
                        f"Original: {target_release}, After filtering: {valid_target_releases}"
                    )

                target_release = valid_target_releases

        exclude_components = []
        if search_filter:
            exclude_components = self.component_filter(search_filter)

        query = f"project={self.project}"
        if bugids:
            query += f" and issue in ({','.join(bugids)})"
        if status:
            val = ','.join(f'"{s}"' for s in status)
            query += f" and status in ({val})"
        if target_release:
            tr = ','.join(target_release)
            query += f' and "Target Version" in ({tr})'
        if include_labels:
            query += f" and labels in ({','.join(include_labels)})"
        if exclude_labels:
            query += f" and labels not in ({','.join(exclude_labels)})"
        if exclude_components:
            val = ','.join(f'"{c}"' for c in exclude_components)
            query += f" and component not in ({val})"
        # if security filtering is enabled, add the security level filter is empty or in the allowlist
        # this is to ensure that we return bugs with security levels that are allowed.
        if self.ENABLE_SECURITY_LEVEL_FILTERING and constants.JIRA_SECURITY_ALLOWLIST:
            val = ','.join(f'"{level}"' for level in constants.JIRA_SECURITY_ALLOWLIST)
            query += f' and ("{self.field_security_levels}" in ({val}) or "{self.field_security_levels}" is EMPTY)'
        if custom_query:
            query += custom_query
        return query

    @retry(reraise=True, stop=stop_after_attempt(3), wait=wait_fixed(5))
    def _search(self, query, verbose=False) -> List[JIRABug]:
        if verbose:
            logger.info(query)
        try:
            # Setting maxResults=0 retrieves all matching issues from the JIRA API.
            results = self._client.search_issues(query, maxResults=0)
        except JIRAError as e:
            # a lot of times we get JIRAError with massive HTML dump in the error text
            # do not dump full html in the logs
            if "<html>" in e.text:
                e.text = e.text.strip()[:100] + '...[truncated html]'
            raise e

        if results is None:
            return []
        return [JIRABug(j) for j in results]

    def search_jql(self, query: str, verbose: bool = False) -> List[JIRABug]:
        """
        Search Jira with a complete caller-provided JQL expression.
        """
        return self._search(query, verbose=verbose)

    def blocker_search(self, status, search_filter='default', verbose=False, **kwargs):
        query = self._query(
            status=status,
            with_target_release=True,
            search_filter=search_filter,
            custom_query='and "Release Blocker" = "Approved"',
        )
        if query is None:
            return []
        return self._search(query, verbose=verbose, **kwargs)

    def search(self, status, search_filter='default', verbose=False):
        query = self._query(
            status=status,
            search_filter=search_filter,
        )
        if query is None:
            return []
        return self._search(query, verbose=verbose)

    def cve_tracker_search(self, status, search_filter='default', verbose=False):
        query = self._query(
            status=status,
            search_filter=search_filter,
            include_labels=["SecurityTracking"],
        )
        if query is None:
            return []
        return self._search(query, verbose=verbose)

    def search_bugs(
        self,
        status: Optional[List] = None,
        search_filter: Optional[str] = None,
        include_labels: Optional[List] = None,
        exclude_labels: Optional[List] = None,
        with_target_release: bool = True,
        custom_query: Optional[str] = None,
        verbose: bool = False,
    ) -> List[JIRABug]:
        """Search JIRA bugs with optional status, label, and query filters.

        Args:
            status: Optional allowed workflow statuses.
            search_filter: Named component filter to exclude non-relevant
                components.
            include_labels: Optional labels that matching issues must include.
            exclude_labels: Optional labels that matching issues must not include.
            with_target_release: If `True`, constrain the search to the tracker's
                configured target releases.
            custom_query: Extra JQL appended to the generated query.
            verbose: If `True`, log the generated JQL before searching.

        Returns:
            list[JIRABug]: Matching issues, or an empty list if version filtering
            removes all configured target releases.
        """
        query = self._query(
            status=status,
            search_filter=search_filter,
            include_labels=include_labels,
            exclude_labels=exclude_labels,
            with_target_release=with_target_release,
            custom_query=custom_query,
        )
        if query is None:
            return []
        return self._search(query, verbose=verbose)

    def create_issue_link(self, link_name: str, inward_issue: str, outward_issue: str):
        """Create a JIRA issue link between two issues."""
        self._client.create_issue_link(link_name, inward_issue, outward_issue)

    def remove_bugs(self, advisory_obj, bugids: List, noop=False):
        if noop:
            print(f"Would've removed bugs: {bugids}")
            return
        advisory_obj.removeJIRAIssues(bugids)
        advisory_obj.commit()

    def attach_bugs(self, bugids: List, advisory_id: int = 0, advisory_obj: Erratum = None, noop=False, verbose=False):
        if not advisory_obj:
            advisory_obj = Erratum(errata_id=advisory_id)
        return errata.add_jira_bugs_with_retry(advisory_obj, bugids, noop=noop)

    def filter_bugs_by_cutoff_event(
        self, bugs: Iterable, desired_statuses: Iterable[str], sweep_cutoff_timestamp: float, verbose=False
    ) -> List:
        """Finds bugs whose status at the cutoff (S1) was one of ``desired_statuses`` and that did not
        regress afterward.

        ``desired_statuses`` is the caller-supplied cutoff floor (F), applied to S1 only; it is decoupled
        from the current-status (S2) requirement, which is pinned separately by the search. For
        find-bugs:sweep (ART-25075) F is ON_QA-or-higher ({ON_QA, VERIFIED}), while the current status is
        independently pinned to VERIFIED by the Jira search. See
        ``BugzillaBugTracker.filter_bugs_by_cutoff_event`` for the full S1/S2/A/F rule.
        """
        dt = datetime.utcfromtimestamp(sweep_cutoff_timestamp).strftime("%Y/%m/%d %H:%M")
        val = ','.join(f'"{s}"' for s in desired_statuses)
        query = f"issue in ({','.join([b.id for b in bugs])}) and status was in ({val}) on(\"{dt}\")"
        # Bugs whose status at the cutoff event (S1) was one of the desired statuses.
        candidate_bugs = self._search(query, verbose=verbose)

        # ART-25075: mirror the Bugzilla no-regression guard on the Jira path. Per @Justin Pierce, a bug that
        # qualified at the cutoff must not have regressed afterward: every post-cutoff status change must be to a
        # status strictly greater than the status that qualified it at the cutoff. Without this, a bug that was
        # ON_QA at the cutoff, regressed (e.g. back to ASSIGNED/POST), and is VERIFIED now would be swept in.
        qualified_bugs = []
        for bug in candidate_bugs:
            after_cutoff_status_changes = [
                change for change in self._status_changes(bug.id) if change[0] > sweep_cutoff_timestamp
            ]
            if not after_cutoff_status_changes:
                # No status change after the cutoff; the status now is the status at the cutoff.
                sweep_cutoff_status = bug.status
            else:
                # The status at the cutoff is the old status of the first status change after the cutoff.
                sweep_cutoff_status = after_cutoff_status_changes[0][1]

            # Jira reports status *display names* (e.g. 'Verified', 'Release Pending', 'New') which are not
            # members of constants.VALID_BUG_STATES ('VERIFIED', 'RELEASE_PENDING', 'NEW'). Normalize both the
            # cutoff status and each post-cutoff status to a canonical rank before comparing (ART-25075).
            # Fail closed: if either side is unrankable/unknown, we cannot prove the transition was safe, so we
            # treat it as a regression and exclude the bug rather than silently sweeping it in.
            cutoff_rank = _bug_status_rank(sweep_cutoff_status)
            regressed_changes = []
            for _, _old, new in after_cutoff_status_changes:
                new_rank = _bug_status_rank(new)
                if cutoff_rank is None or new_rank is None:
                    logger.warning(
                        f"{bug.id}: could not rank a status for the no-regression check "
                        f"(cutoff status={sweep_cutoff_status!r}, post-cutoff status={new!r}); "
                        f"treating it as a regression"
                    )
                    regressed_changes.append(new)
                    continue
                if new_rank <= cutoff_rank:
                    regressed_changes.append(new)
            if regressed_changes:
                logger.warning(
                    f"{bug.id} is ignored because its status was {sweep_cutoff_status} at the moment of sweep cutoff "
                    f"({datetime.utcfromtimestamp(sweep_cutoff_timestamp)}), however its status changed back to "
                    f"{regressed_changes} afterwards"
                )
                continue
            qualified_bugs.append(bug)

        return qualified_bugs

    def _status_changes(self, bug_id: str) -> List:
        """Returns the chronologically-sorted "status" field changes of a Jira issue from its changelog.

        The full changelog is read from the dedicated, paginated ``issue/{key}/changelog`` endpoint so that
        issues with long histories are not truncated. (``issue(expand='changelog')`` only returns the first
        page of histories; and the pinned jira-python 3.10.5 has no ``issue_changelog`` helper, so we page
        the endpoint directly.)

        :param bug_id: a Jira issue key
        :return: a list of (timestamp, old_status, new_status) tuples, sorted by timestamp ascending
        """
        changes = []
        start_at = 0
        while True:
            page = self._client._get_json(f'issue/{bug_id}/changelog', params={'startAt': start_at, 'maxResults': 100})
            histories = page.get('values', [])
            for history in histories:
                for item in history.get('items', []):
                    if item.get('field') == 'status':
                        changes.append(
                            (
                                datetime.strptime(history['created'], '%Y-%m-%dT%H:%M:%S.%f%z').timestamp(),
                                item.get('fromString'),
                                item.get('toString'),
                            )
                        )
            start_at += len(histories)
            if page.get('isLast') or not histories or start_at >= page.get('total', start_at):
                break
        changes.sort(key=lambda change: change[0])
        return changes

    async def filter_attached_bugs(self, bugs: Iterable):
        bugs = list(bugs)
        api = AsyncErrataAPI()
        results = await asyncio.gather(*[api.get_advisories_for_jira(bug.id, ignore_not_found=True) for bug in bugs])
        attached_bugs = [bug for bug, advisories in zip(bugs, results) if advisories]
        await api.close()
        return attached_bugs

    @staticmethod
    def advisory_bug_ids(advisory_obj):
        return advisory_obj.jira_issues

    @staticmethod
    def id_convert(id_string):
        return cli_opts.id_convert_str(id_string)

    def get_tracker_bugs(self, bug_ids: List, strict: bool = False, verbose: bool = False):
        return [b for b in self.get_bugs(bug_ids, permissive=not strict, verbose=verbose) if b.is_tracker_bug()]

    def get_flaw_bugs(self, bug_ids: List, strict: bool = True, verbose: bool = False):
        return [b for b in self.get_bugs(bug_ids, permissive=not strict, verbose=verbose) if b.is_flaw_bug()]


class BugzillaBugTracker(BugTracker):
    @staticmethod
    def get_config(runtime):
        bug_config = runtime.gitdata.load_data(key='bug', replace_vars=runtime.group_config.vars).data
        # construct config so that all bugzilla_config keys become toplevel keys
        bz_config = bug_config.pop('bugzilla_config')
        for key in bz_config:
            if key in bug_config:
                raise ValueError(f"unexpected: top level config contains same key ({key}) as bugzilla_config")
            bug_config[key] = bz_config[key]
        return bug_config

    def login(self):
        client = bugzilla.Bugzilla(self._server)
        if not client.logged_in:
            raise ValueError(
                f"elliott requires cached login credentials for {self._server}. Login using 'bugzilla login --api-key"
            )
        return client

    def __init__(self, config):
        super().__init__(config, 'bugzilla')
        self._client = self.login()

    @property
    def product(self):
        """Return the configured Bugzilla product name."""
        return self.config.get('product', '')

    @property
    def project(self):
        """Return the Bugzilla product for tracker-agnostic callers."""
        return self.config.get('product', '')

    def get_bug(self, bugid, **kwargs):
        return BugzillaBug(self._client.getbug(bugid, **kwargs))

    def get_bugs(self, bugids, permissive=False, **kwargs):
        if not bugids:
            return []
        if 'verbose' in kwargs:
            if kwargs.pop('verbose'):
                logger.info(f'get_bugs called with bugids: {bugids}, permissive: {permissive} and kwargs: {kwargs}')
        bugs = [BugzillaBug(b) for b in self._client.getbugs(bugids, permissive=permissive, **kwargs)]
        if len(bugs) < len(bugids):
            bugids_not_found = set(bugids) - {b.id for b in bugs}
            msg = f"Some bugs could not be fetched ({len(bugids) - len(bugs)}): {bugids_not_found}"
            if permissive:
                print(msg)
        return bugs

    def client(self):
        return self._client

    def blocker_search(self, status, search_filter='default', verbose=False):
        query = _construct_query_url(self.config, status, search_filter, flag='blocker+')
        return self._search(query, verbose)

    def search(self, status, search_filter='default', verbose=False):
        query = _construct_query_url(self.config, status, search_filter)
        return self._search(query, verbose)

    def cve_tracker_search(self, status, search_filter='default', verbose=False):
        query = _construct_query_url(self.config, status, search_filter)
        query.addKeyword('SecurityTracking')
        return self._search(query, verbose)

    def _search(self, query, verbose=False):
        if verbose:
            logger.info(query)
        return [BugzillaBug(b) for b in _perform_query(self._client, query)]

    def remove_bugs(self, advisory_obj, bugids: List, noop=False):
        if noop:
            print(f"Would've removed bugs: {bugids}")
            return
        advisory_id = advisory_obj.errata_id
        return errata.remove_multi_bugs(advisory_id, bugids)

    def attach_bugs(self, bugids: List, advisory_id: int = 0, advisory_obj: Erratum = None, noop=False, verbose=False):
        if not advisory_obj:
            advisory_obj = Erratum(errata_id=advisory_id)
        return errata.add_bugzilla_bugs_with_retry(advisory_obj, bugids, noop=noop)

    def create_bug(self, title, description, target_status, keywords: List, noop=False) -> BugzillaBug:
        create_info = self._client.build_createbug(
            product=self.product,
            version=self.config.get('version')[0],
            target_release=self.config.get('target_release')[0],
            component="Release",
            summary=title,
            keywords=keywords,
            description=description,
        )
        if noop:
            logger.info(f"Would have created BugzillaBug with status={target_status} and fields={create_info}")
            return
        new_bug = self._client.createbug(create_info)
        # change state to VERIFIED
        try:
            update = self._client.build_update(status=target_status)
            self._client.update_bugs([new_bug.id], update)
        except Exception as ex:  # figure out the actual bugzilla error. it only happens sometimes
            sleep(5)
            self._client.update_bugs([new_bug.id], update)
            print(ex)

        return BugzillaBug(new_bug)

    def _update_bug_status(self, bugid, target_status):
        if target_status == 'CLOSED':
            return self._client.update_bugs(
                [bugid], self._client.build_update(status=target_status, resolution='WONTFIX')
            )
        return self._client.update_bugs([bugid], self._client.build_update(status=target_status))

    def add_comment(self, bugid, comment: str, private, noop=False):
        if noop:
            logger.info(f"Would have added a private={private} comment to {bugid}: {comment}")
            return
        self._client.update_bugs([bugid], self._client.build_update(comment=comment, comment_private=private))

    def get_comments(self, bugid) -> List[str]:
        """Get all comment bodies for a Bugzilla bug."""
        raise NotImplementedError("Bugzilla comment operations not implemented")

    def filter_bugs_by_cutoff_event(
        self, bugs: Iterable, desired_statuses: Iterable[str], sweep_cutoff_timestamp: float, verbose=False
    ) -> List:
        """Given a list of bugs, finds those that have changed to one of the desired statuses before the given timestamp.

        According to @jupierce:

        Let:
        - Z be a non-closed BZ in a monitored component
        - S2 be the current state (as in the moment we are scanning) of Z
        - S1 be the state of the Z at the moment of the cutoff
        - A be the set of state changes Z after the cutoff
        - F be the desired cutoff statuses: the caller-supplied ``desired_statuses``, applied to the status
          *at the cutoff* (S1). F is decoupled from the current-status (S2) requirement, which is pinned
          separately by the search. For find-bugs:sweep (ART-25075) the cutoff floor F is ON_QA-or-higher
          ({ON_QA, VERIFIED}), while the current status is independently pinned to VERIFIED by the search.

        Then Z is swept in if all the following are true:
        - S1 ∈ F
        - S2 is one of the statuses the search was restricted to (enforced upstream by the search, not here;
          for the sweep this is VERIFIED)
        - A | ∄v : v <= S1

        In prose: if a BZ seems to qualify for a sweep currently (per the search) and at the cutoff event
        (S1 ∈ F), then all state changes after the cutoff event must be to a state strictly greater than
        the state which qualified the BZ at the cutoff event (the no-regression guard).

        :param bugs: a list of bugs
        :param desired_statuses: desired bug statuses
        :param sweep_cutoff_timestamp: a unix timestamp
        :return: a list of found bugs
        """
        qualified_bugs = []
        desired_statuses = set(desired_statuses)

        # Filters out bugs that are created after the sweep cutoff timestamp
        before_cutoff_bugs = [bug for bug in bugs if to_timestamp(bug.creation_time) <= sweep_cutoff_timestamp]
        if len(before_cutoff_bugs) < len(bugs):
            logger.info(
                f"{len(bugs) - len(before_cutoff_bugs)} of {len(bugs)} bugs are ignored because they were created after the sweep cutoff timestamp {sweep_cutoff_timestamp} ({datetime.utcfromtimestamp(sweep_cutoff_timestamp)})"
            )

        # Queries bug history
        bugs_history = self._client.bugs_history_raw([bug.id for bug in before_cutoff_bugs])

        class BugStatusChange:
            def __init__(self, timestamp: int, old: str, new: str) -> None:
                self.timestamp = timestamp  # when this change is made?
                self.old = old  # old status
                self.new = new  # new status

            @classmethod
            def from_history_ent(cls, history):
                """Converts from bug history dict returned from Bugzilla to BugStatusChange object.
                The history dict returned from Bugzilla includes bug changes on all fields, but we are only interested in the "status" field change.
                :return: BugStatusChange object, or None if the history doesn't include a "status" field change.
                """
                status_change = next(filter(lambda change: change["field_name"] == "status", history["changes"]), None)
                if not status_change:
                    return None
                return cls(to_timestamp(history["when"]), status_change["removed"], status_change["added"])

        for bug, bug_history in zip(before_cutoff_bugs, bugs_history["bugs"]):
            assert (
                bug.id == bug_history["id"]
            )  # `bugs_history["bugs"]` returned from Bugzilla API should have the same order as `before_cutoff_bugs`, but be safe

            # We are only interested in "status" field changes
            status_changes = filter(None, map(BugStatusChange.from_history_ent, bug_history["history"]))

            # status changes after the cutoff event
            after_cutoff_status_changes = list(
                itertools.dropwhile(lambda change: change.timestamp <= sweep_cutoff_timestamp, status_changes)
            )

            # determines the status of the bug at the moment of the sweep cutoff event
            if not after_cutoff_status_changes:
                sweep_cutoff_status = bug.status  # no status change after the cutoff event; use current status
            else:
                sweep_cutoff_status = after_cutoff_status_changes[
                    0
                ].old  # sweep_cutoff_status should be the old status of the first status change after the sweep cutoff event

            if sweep_cutoff_status not in desired_statuses:
                logger.info(
                    f"BZ {bug.id} is ignored because its status was {sweep_cutoff_status} at the moment of sweep cutoff ({datetime.utcfromtimestamp(sweep_cutoff_timestamp)})"
                )
                continue

            # Per @Justin Pierce: If a BZ seems to qualify for a sweep currently and at the sweep cutoff event, then all state changes after the sweep cutoff event must be to a greater than the state which qualified the BZ at the sweep cutoff event.
            regressed_changes = [
                change.new
                for change in after_cutoff_status_changes
                if constants.VALID_BUG_STATES.index(change.new) <= constants.VALID_BUG_STATES.index(sweep_cutoff_status)
            ]
            if regressed_changes:
                logger.warning(
                    f"BZ {bug.id} is ignored because its status was {sweep_cutoff_status} at the moment of sweep cutoff ({datetime.utcfromtimestamp(sweep_cutoff_timestamp)})"
                    f", however its status changed back to {regressed_changes} afterwards"
                )
                continue

            qualified_bugs.append(bug)

        return qualified_bugs

    async def filter_attached_bugs(self, bugs: Iterable):
        bugs = list(bugs)
        api = AsyncErrataAPI()
        results = await asyncio.gather(*[api.get_advisories_for_bug(bug.id) for bug in bugs])
        attached_bugs = [bug for bug, advisories in zip(bugs, results) if advisories]
        await api.close()
        return attached_bugs

    @staticmethod
    def advisory_bug_ids(advisory_obj):
        return advisory_obj.errata_bugs

    @staticmethod
    def id_convert(id_string):
        return cli_opts.id_convert(id_string)

    def get_tracker_bugs(self, bug_ids: List, strict: bool = False, verbose: bool = False):
        fields = ["target_release", "blocks", 'whiteboard', 'keywords']
        return [
            b
            for b in self.get_bugs(bug_ids, permissive=not strict, include_fields=fields, verbose=verbose)
            if b.is_tracker_bug()
        ]

    def get_flaw_bugs(self, bug_ids: List, strict: bool = True, verbose: bool = False):
        fields = ["product", "component", "depends_on", "alias", "severity", "summary"]
        return [
            b
            for b in self.get_bugs(bug_ids, permissive=not strict, include_fields=fields, verbose=verbose)
            if b.is_flaw_bug()
        ]


def get_vulnerability_draft_flaws(
    tracker_bugs: Iterable[Bug], flaw_bug_tracker: BugTracker, verbose: bool = False
) -> Dict[object, List[Bug]]:
    """Return vulnerability-draft flaw bugs grouped by the trackers that reference them."""
    tracker_bugs = list(tracker_bugs)
    flaw_bug_ids = sorted({flaw_id for tracker in tracker_bugs for flaw_id in tracker.corresponding_flaw_bug_ids})
    if not flaw_bug_ids:
        return {}

    flaw_bugs = flaw_bug_tracker.get_bugs(
        flaw_bug_ids,
        permissive=True,
        include_fields=["product", "component"],
        verbose=verbose,
    )
    draft_flaws = {bug.id: bug for bug in flaw_bugs if bug.is_vulnerability_draft_bug()}
    return {
        tracker.id: [draft_flaws[flaw_id] for flaw_id in tracker.corresponding_flaw_bug_ids if flaw_id in draft_flaws]
        for tracker in tracker_bugs
        if any(flaw_id in draft_flaws for flaw_id in tracker.corresponding_flaw_bug_ids)
    }


def get_highest_impact(trackers, tracker_flaws_map):
    """Get the highest impact of security bugs

    :param trackers: The list of tracking bugs you want to compare to get the highest severity
    :param tracker_flaws_map: A dict with tracking bug IDs as keys and lists of flaw bugs as values
    :return: The highest impact of the bugs
    """
    severity_index = 0  # "unspecified" severity
    for tracker in trackers:
        tracker_severity = constants.BUG_SEVERITY_NUMBER_MAP[tracker.severity.lower()]
        if tracker_severity == 0:
            # When severity isn't set on the tracker, check the severity of the flaw bugs
            # https://jira.coreos.com/browse/ART-1192
            flaws = tracker_flaws_map[tracker.id]
            for flaw in flaws:
                flaw_severity = constants.BUG_SEVERITY_NUMBER_MAP[flaw.severity.lower()]
                if flaw_severity > tracker_severity:
                    tracker_severity = flaw_severity
        if tracker_severity > severity_index:
            severity_index = tracker_severity
    if severity_index == 0:
        # When severity isn't set on all tracking and flaw bugs, default to "Low"
        # https://jira.coreos.com/browse/ART-1192
        logger.warning("CVE impact couldn't be determined for tracking bug(s); defaulting to Low.")
    return constants.SECURITY_IMPACT[severity_index]


def is_viable_bug(bug_obj):
    """Check if a bug is viable to attach to an advisory.

    A viable bug must be in the VERIFIED state as of our policy
    change around pre-merge verification and QE responsibilities.

    :param bug_obj: bug object
    :returns: True if viable
    """
    return bug_obj.status in ["VERIFIED"]


def _construct_query_url(config, status, search_filter='default', flag=None):
    query_url = SearchURL(config)
    query_url.fields = [
        'id',
        'status',
        'summary',
        'creation_time',
        'cf_pm_score',
        'component',
        # the api expects "sub_components" for the field "sub_component"
        # https://github.com/python-bugzilla/python-bugzilla/blob/main/bugzilla/base.py#L321
        'sub_components',
        'external_bugs',
        'whiteboard',
        'keywords',
        'target_release',
        'depends_on',
    ]

    filter_list = []
    if config.get('filter'):
        filter_list = config.get('filter')
    elif config.get('filters'):
        filter_list = config.get('filters').get(search_filter)

    for f in filter_list:
        query_url.addFilter('component', 'notequals', f)

    # CVEs for this image get filed into component that we need to look at. As this is about a
    # deprecated system and fixing config is not an option, hard code this exclusion:
    query_url.addFilter('status_whiteboard', 'notsubstring', 'component:assisted-installer-container')

    for s in status:
        query_url.addBugStatus(s)

    for r in config.get('target_release', []):
        query_url.addTargetRelease(r)

    if flag:
        query_url.addFlagFilter(flag, "substring")

    return query_url


def _perform_query(bzapi, query_url):
    BZ_PAGE_SIZE = 1000

    def iterate_query(query):
        results = bzapi.query(query)

        if len(results) == BZ_PAGE_SIZE:
            query['offset'] += BZ_PAGE_SIZE
            results += iterate_query(query)
        return results

    include_fields = query_url.fields
    if not include_fields:
        include_fields = ['id']

    query = bzapi.url_to_query(str(query_url))
    query["include_fields"] = include_fields
    query["limit"] = BZ_PAGE_SIZE
    query["offset"] = 0

    return iterate_query(query)


class SearchFilter(object):
    """
    This represents a query filter. Each filter consists of three components:

    * field selector string
    * operator
    * field value
    """

    pattern = "&f{0}={1}&o{0}={2}&v{0}={3}"

    def __init__(self, field, operator, value):
        self.field = field
        self.operator = operator
        self.value = value

    def tostring(self, number):
        return SearchFilter.pattern.format(
            number,
            self.field,
            self.operator,
            urllib.parse.quote(self.value),
        )


class SearchURL(object):
    url_format = "https://{}/buglist.cgi?"

    def __init__(self, config):
        self.bz_host = config.get('server', '')
        self.classification = config.get('classification', '')
        self.product = config.get('product', '')
        self.bug_status = []
        self.filters = []
        self.filter_operator = ""
        self.versions = []
        self.target_releases = []
        self.keyword = ""
        self.keywords_type = ""
        self.fields = []

    def __str__(self):
        root_string = SearchURL.url_format.format(self.bz_host)

        url = root_string + self._status_string()

        url += "&classification={}".format(urllib.parse.quote(self.classification))
        url += "&product={}".format(urllib.parse.quote(self.product))
        url += self._keywords_string()
        url += self.filter_operator
        url += self._filter_string()
        url += self._target_releases_string()
        url += self._version_string()

        return url

    def _status_string(self):
        return "&".join(["bug_status={}".format(i) for i in self.bug_status])

    def _version_string(self):
        return "".join(["&version={}".format(i) for i in self.versions])

    def _filter_string(self):
        return "".join([f.tostring(i) for i, f in enumerate(self.filters)])

    def _target_releases_string(self):
        return "".join(["&target_release={}".format(tr) for tr in self.target_releases])

    def _keywords_string(self):
        return "&keywords={}&keywords_type={}".format(self.keyword, self.keywords_type)

    def addFilter(self, field, operator, value):
        self.filters.append(SearchFilter(field, operator, value))

    def addFlagFilter(self, flag, operator):
        self.filters.append(SearchFilter("flagtypes.name", operator, flag))

    def addTargetRelease(self, release_string):
        self.target_releases.append(release_string)

    def addVersion(self, version):
        self.versions.append(version)

    def addBugStatus(self, status):
        self.bug_status.append(status)

    def addKeyword(self, keyword, keyword_type="anywords"):
        self.keyword = keyword
        self.keywords_type = keyword_type


def to_timestamp(dt: xmlrpc.client.DateTime):
    """Converts xmlrpc.client.DateTime to timestamp"""
    return datetime.strptime(dt.value, "%Y%m%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()


def _bug_status_rank(status) -> Optional[int]:
    """Returns the ordering rank of a bug status within ``constants.VALID_BUG_STATES``.

    Jira reports status *display names* (e.g. 'Verified', 'Release Pending', 'New') that differ from the
    canonical state names ('VERIFIED', 'RELEASE_PENDING', 'NEW'). Normalize by stripping, upper-casing and
    replacing spaces with underscores before looking up the rank.

    :param status: a bug status, as a canonical name or a Jira display name
    :return: the index of the normalized status in ``constants.VALID_BUG_STATES``, or ``None`` if the status
        is empty or cannot be mapped to a known state (so callers can skip it instead of raising ValueError)
    """
    if not status:
        return None
    normalized = str(status).strip().upper().replace(' ', '_')
    try:
        return constants.VALID_BUG_STATES.index(normalized)
    except ValueError:
        return None


async def approximate_cutoff_timestamp(basis_event: int, koji_api: ClientSession, metas: Iterable[Metadata]) -> float:
    """Calculate an approximate sweep cutoff timestamp from the given basis event"""
    basis_timestamp = koji_api.getEvent(basis_event)["ts"]
    tasks = [
        meta.get_latest_build(
            default=None, complete_before_event=basis_event, honor_is=False, exclude_large_columns=True
        )
        for meta in metas
    ]
    builds: List[Dict] = await asyncio.gather(*tasks)
    nvrs = [b["nvr"] for b in builds if b]
    rebase_timestamp_strings = filter(
        None, [isolate_timestamp_in_release(nvr) for nvr in nvrs]
    )  # the timestamp in the release field of NVR is the approximate rebase time
    # convert to UNIX timestamps
    rebase_timestamps = [
        datetime.strptime(ts, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc).timestamp()
        for ts in rebase_timestamp_strings
    ]
    return min(basis_timestamp, max(rebase_timestamps, default=basis_timestamp))


def get_highest_security_impact(bugs):
    security_impacts = set(bug.severity.lower() for bug in bugs)
    if 'urgent' in security_impacts:
        return 'Critical'
    if 'high' in security_impacts:
        return 'Important'
    if 'medium' in security_impacts:
        return 'Moderate'
    return 'Low'


def sort_cve_bugs(bugs):
    def cve_sort_key(bug):
        impact = constants.security_impact_map[get_highest_security_impact([bug])]
        year, num = bug.alias[0].split("-")[1:]
        return impact, -int(year), -int(num)

    return sorted(bugs, key=cve_sort_key, reverse=True)


def get_cve_unfixed_components(runtime, cve_alias: str) -> Dict:
    """
    Get the unfixed components for the given CVE alias e.g. CVE-2022-1234.
    Returns the Hydra data as a dictionary.
    Raises an exception if the Hydra data is not found.
    """
    cve_url = f"https://access.redhat.com/hydra/rest/securitydata/cve/{cve_alias}.json"
    logger.info(f"Fetching {cve_url}")
    response = requests.get(cve_url)
    response.raise_for_status()
    hydra_data = response.json()
    ocp_product_name = f"Red Hat OpenShift Container Platform {runtime.get_major_minor()[0]}"
    unfixed_components = []

    if 'package_state' not in hydra_data:
        return []

    for package_info in hydra_data['package_state']:
        # previously we were also checking `package_info['fix_state'] in ['Affected', 'Under investigation']`
        # but we don't need to verify that since according to @sfowler if a package has a tracker for a cve
        # and was found in the list of unfixed components then it is assumed to be `Affected`
        if ocp_product_name in package_info['product_name']:
            pkg_name = package_info['package_name']

            # is it a delivery repo?
            # if it is then we need to match the delivery repo name to component name
            if is_ocp_delivery_repo(pkg_name):
                comp_name = get_component_by_delivery_repo(runtime, pkg_name)
                if not comp_name:
                    logger.warning(
                        f"Could not find component name for {pkg_name}! is it an art component? is the delivery repo defined?"
                    )
                else:
                    unfixed_components.append(comp_name)
            else:
                # if it not a delivery repo then it could already be a component name like
                # openshift-golang-builder-container, rhcos or rpm name e.g openshift-clients
                # in which case we can just add it to the list of components not yet fixed
                unfixed_components.append(pkg_name)
    return unfixed_components


def is_first_fix_for_tracker(runtime, flaw_bug: BugzillaBug, tracker_bug: JIRABug) -> bool:
    """
    Check if the given flaw bug is a first-fix for the given tracker bug's component.
    """
    if not (hasattr(flaw_bug, 'alias') and flaw_bug.alias):
        raise ValueError(
            f'Flaw bug {flaw_bug.id} does not have a CVE alias. Is it a CVE bug? The tracker bug {tracker_bug.id} '
            f'references the flaw bug. If it is not a valid flaw bug please remove references from the tracker bugs.'
        )
    alias = flaw_bug.alias[0]
    unfixed_components = get_cve_unfixed_components(runtime, alias)
    first_fix = tracker_bug.whiteboard_component in unfixed_components
    logger.info(
        f"Flaw bug {flaw_bug.id} is {'first-fix' if first_fix else 'second-fix'} for tracker bug {tracker_bug.id}"
    )
    return first_fix


def is_first_fix_any(runtime, flaw_bug: BugzillaBug, tracker_bugs: Iterable[JIRABug]) -> bool:
    """
    Check if the given flaw bug is a first-fix for any tracker bug's component in the given tracker bugs list.
    """

    if not tracker_bugs:
        # This shouldn't happen
        raise ValueError(f'flaw bug {flaw_bug.id} does not seem to have trackers')

    if not (hasattr(flaw_bug, 'alias') and flaw_bug.alias):
        raise ValueError(
            f'Flaw bug {flaw_bug.id} does not have a CVE alias. Is it a CVE bug? These trackers '
            f'reference the bug: {sorted([b.id for b in tracker_bugs])}. If it is not a valid flaw bug'
            'please remove references from the tracker bugs.'
        )

    alias = flaw_bug.alias[0]
    unfixed_components = get_cve_unfixed_components(runtime, alias)

    # NOTE: We may in future want to validate that all given trackers bugs are a first fix for the flaw bug
    # and if not then second-fix close operation should be performed on them
    # but for now we will just return True if any of the trackers is a first fix
    for tracker_bug in tracker_bugs:
        if tracker_bug.whiteboard_component in unfixed_components:
            logger.info(
                f"Flaw bug {flaw_bug.id} is a first-fix for tracker bug {tracker_bug.id}. Other associated trackers of the flaw bug will not be checked."
            )
            return True
    return False


def get_flaws(runtime, tracker_bugs: List[Bug]) -> (Dict, List):
    """
    For a given list of tracker bugs, get corresponding eligible flaw bugs that should be attached to advisory.

    Returns a tuple of (tracker_flaws, first_fix_flaw_bugs) where:
    - tracker_flaws is a dictionary with tracker bug id as key and list of flaw bug ids as value
    - first_fix_flaw_bugs is a list of flaw bug objects that are considered first-fix i.e. eligible to be attached to advisory.
    """

    assembly = runtime.assembly
    assembly_type = runtime.assembly_type
    flaw_bug_tracker = runtime.get_bug_tracker('bugzilla')

    # validate and get target_release
    if not tracker_bugs:
        return {}, []  # Bug.get_target_release will panic on empty array

    tracker_flaws, flaw_tracker_map = BugTracker.get_corresponding_flaw_bugs(
        tracker_bugs,
        flaw_bug_tracker,
    )
    logger.info(
        f'Found {len(flaw_tracker_map)} {flaw_bug_tracker.type} corresponding flaw bugs:'
        f' {sorted(flaw_tracker_map.keys())}'
    )

    # Note: preview and candidate preGA assemblies.
    # Although we do not process trackers and flaws at preGA time,
    # if explicitly requested, proceed with first-fix filtering
    is_prega = assembly_type in [AssemblyTypes.PREVIEW, AssemblyTypes.CANDIDATE]
    is_ga_assembly = assembly_type == AssemblyTypes.STANDARD and assembly.endswith(".0")
    is_default_assembly = assembly_type == AssemblyTypes.STREAM
    is_for_ga = is_default_assembly or is_prega or is_ga_assembly

    # if current_target_release is GA then run first-fix bug filtering
    # for GA not every flaw bug is considered first-fix
    # for z-stream every flaw bug is considered first-fix
    # https://docs.engineering.redhat.com/display/PRODSEC/Security+errata+-+First+fix
    if not is_for_ga:
        logger.info(f"Detected z-stream target release ({assembly}), every flaw bug is considered first-fix")
        first_fix_flaw_bugs = [f['bug'] for f in flaw_tracker_map.values()]
    else:
        logger.info(f"Detected GA target release ({assembly}), applying first-fix filtering..")
        first_fix_flaw_bugs = [
            flaw_bug_info['bug']
            for flaw_bug_info in flaw_tracker_map.values()
            if is_first_fix_any(runtime, flaw_bug_info['bug'], flaw_bug_info['trackers'])
        ]

    logger.info(f'{len(first_fix_flaw_bugs)} out of {len(flaw_tracker_map)} flaw bugs considered "first-fix"')
    return tracker_flaws, first_fix_flaw_bugs


def get_second_fix_trackers(runtime, tracker_bugs: List[JIRABug]) -> List[JIRABug]:
    """
    Get the second-fix trackers for the given list of tracker bugs.
    It is assumed that every tracker bug has exactly one flaw bug associated with it.
    Returns a list of tracker bugs that are second-fix.
    """

    flaw_bug_tracker = runtime.get_bug_tracker('bugzilla')
    tracker_flaws, flaw_tracker_map = BugTracker.get_corresponding_flaw_bugs(
        tracker_bugs, flaw_bug_tracker, strict=False
    )

    # do a sanity check that a tracker does not have more than one flaw associated with it
    # because it will break our following logic
    for tracker_id, flaw_bug_ids in tracker_flaws.items():
        if len(flaw_bug_ids) != 1:
            raise ValueError(
                f"Did not expect a tracker to have more than one flaw associated with it: Tracker {tracker_id} has {len(flaw_bug_ids)} flaws associated with it: {flaw_bug_ids}"
            )

    second_fix_trackers = []
    for flaw_bug_info in flaw_tracker_map.values():
        flaw_bug = flaw_bug_info['bug']
        trackers = flaw_bug_info['trackers']
        for tracker in trackers:
            if not is_first_fix_for_tracker(runtime, flaw_bug, tracker):
                second_fix_trackers.append(tracker)
    return second_fix_trackers
