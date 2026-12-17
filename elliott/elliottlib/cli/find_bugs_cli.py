import json
from typing import Dict, List, Set

import click
from artcommonlib import logutil
from github import GithubException

from elliottlib import Runtime
from elliottlib.bzutil import Bug
from elliottlib.cli import common
from elliottlib.cli.common import click_coroutine
from elliottlib.cli.find_bugs_sweep_cli import (
    FindBugsSweep,
    categorize_bugs_by_type,
    get_assembly_bug_ids,
    get_bugs_sweep,
    get_builds_by_advisory_kind,
)
from elliottlib.payload_bugs import PayloadFixChecker

LOGGER = logutil.get_logger(__name__)
type_bug_list = List[Bug]
type_bug_set = Set[Bug]


@common.cli.command("find-bugs", short_help="Find eligible bugs for the given assembly")
@click.option(
    "--exclude-trackers",
    is_flag=True,
    default=False,
    help="Exclude tracker bugs",
)
@click.option(
    "--permissive",
    is_flag=True,
    default=False,
    help="Ignore bugs that are determined to be invalid and continue",
)
@click.option(
    '--output',
    '-o',
    type=click.Choice(['json', 'text']),
    help='Output in the specified format',
)
@click.option("--cve-only", is_flag=True, help="Only find CVE trackers")
@click.option(
    "--art-managed-trackers-only/--no-art-managed-trackers-only",
    default=True,
    help="Filter image component CVE trackers to ART-managed images only",
)
@click.option(
    "--filter-attached-bugs/--no-filter-attached-bugs",
    default=True,
    help="Filter out bugs already attached to errata advisories or open shipment MRs",
)
@click.pass_obj
@click_coroutine
async def find_bugs_cli(
    runtime: Runtime,
    exclude_trackers,
    permissive,
    output,
    cve_only,
    art_managed_trackers_only,
    filter_attached_bugs,
):
    """Find OCP bugs for the given group and assembly, eligible for release.

    The --group and --assembly sets the criteria for the bugs to be found.
    The default search requires VERIFIED now. For Konflux payload bugs that were
    ON_QA at the cutoff, the selected images must also contain the linked fixes.

    If --exclude-trackers is set, tracker bugs will be excluded from the search.

    Security Tracker Bugs are validated and categorized based on attached builds
    to advisories that are in the assembly. The assumption is that:
    - For every tracker bug, there is a corresponding build attached to an advisory in the assembly.
    - The tracker bug will follow the advisory kind of that corresponding build.
    To disable, use --permissive

    Find bugs for all advisory types in assembly and output them in JSON:

    \b
        $ elliott -g openshift-4.18 --assembly 4.18.5 find-bugs -o json

    """
    if exclude_trackers and cve_only:
        raise click.BadParameter("Cannot use --exclude-trackers with --cve-only")

    cli = FindBugsCli(
        runtime=runtime,
        permissive=permissive,
        output=output,
        cve_only=cve_only,
        exclude_trackers=exclude_trackers,
        art_managed_trackers_only=art_managed_trackers_only,
        filter_attached_bugs=filter_attached_bugs,
    )
    await cli.run()


class FindBugsCli:
    def __init__(
        self,
        runtime: Runtime,
        permissive: bool,
        output: str,
        cve_only: bool,
        exclude_trackers: bool,
        art_managed_trackers_only: bool,
        filter_attached_bugs: bool = True,
    ):
        self.runtime = runtime
        self.permissive = permissive
        self.output = output
        self.cve_only = cve_only
        self.exclude_trackers = exclude_trackers
        self.art_managed_trackers_only = art_managed_trackers_only
        self.filter_attached_bugs = filter_attached_bugs
        self.bug_tracker = None

    async def run(self):
        self.runtime.initialize(mode="both")
        self.bug_tracker = self.runtime.get_bug_tracker('jira')

        bugs_by_kind: type_bug_list = await self.find_bugs()
        bugs_by_kind_formatted = {kind: sorted([b.id for b in bugs]) for kind, bugs in bugs_by_kind.items()}

        if self.output == 'json':
            click.echo(json.dumps(bugs_by_kind_formatted, indent=4))
        else:
            for kind, bugs in bugs_by_kind_formatted.items():
                click.echo(f"{kind} bugs: {', '.join(bugs)}")

    async def find_bugs(self) -> Dict[str | int, type_bug_set]:
        """Find all eligible bugs for shipping for the current assembly and categorize them by advisory kind.
        :return: A dictionary where keys are advisory kinds and values are sets of Bug objects.
        """

        find_bugs_obj = FindBugsSweep(cve_only=self.cve_only, art_managed_trackers_only=self.art_managed_trackers_only)
        statuses = sorted(find_bugs_obj.status)
        tr = self.bug_tracker.target_release()
        LOGGER.info(f"Searching {self.bug_tracker.type} for bugs with status {statuses} and target releases: {tr}\n")

        bugs = await get_bugs_sweep(
            self.runtime, find_bugs_obj, self.bug_tracker, filter_attached_bugs=self.filter_attached_bugs
        )
        major_version, minor_version = self.runtime.get_major_minor()

        builds_by_advisory_kind = get_builds_by_advisory_kind(self.runtime)
        bugs_by_type, _ = categorize_bugs_by_type(
            runtime=self.runtime,
            bugs=bugs,
            builds_by_advisory_kind=builds_by_advisory_kind,
            major_version=major_version,
            minor_version=minor_version,
            operator_bundle_advisory="metadata",
            permissive=self.permissive,
            exclude_trackers=self.exclude_trackers,
        )
        if self.runtime.build_system == 'konflux':
            await self._validate_late_verified_fixes(bugs_by_type['image'])

        for kind, kind_bugs in bugs_by_type.items():
            LOGGER.info(f'{kind} bugs: {[b.id for b in kind_bugs]}')

        return bugs_by_type

    async def _validate_late_verified_fixes(self, image_bugs: type_bug_set) -> None:
        # CVE trackers have separate build checks. A bug already VERIFIED at the
        # cutoff needs no PR, build or ancestry lookups.
        candidates = [b for b in image_bugs if b.was_on_qa_at_cutoff and not b.is_tracker_bug()]
        if not candidates:
            return

        # Explicit includes override automatic selection, even if the Jira search
        # also found the same bug and get_bugs_sweep deduplicated it.
        included, _ = get_assembly_bug_ids(self.runtime, 'jira')
        checker = PayloadFixChecker(self.runtime.image_metas(), self.bug_tracker)
        for bug in candidates:
            if bug.id in included:
                continue
            try:
                if await checker.contains_fix(bug):
                    continue
            except GithubException as exc:
                # Missing PRs or commits cannot establish membership. Let service
                # failures and rate limits fail the sweep instead of dropping bugs.
                if exc.status != 404:
                    raise
                LOGGER.warning("Excluding %s: GitHub could not resolve the PR or commit: %s", bug.id, exc)
            image_bugs.remove(bug)
