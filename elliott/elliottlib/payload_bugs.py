"""Check late-verified Jira fixes against the images selected for a Konflux assembly."""

import re
from collections import defaultdict

from artcommonlib import logutil
from artcommonlib.github_auth import get_github_client_for_org
from artcommonlib.util import convert_remote_git_to_https
from doozerlib.source_resolver import SourceResolver
from github import GithubException

from elliottlib.bzutil import JIRABug, JIRABugTracker
from elliottlib.imagecfg import ImageMetadata

LOGGER = logutil.get_logger(__name__)
_PR_URL = re.compile(r'https://github\.com/([\w.-]+/[\w.-]+)/pull/(\d+)(?:[/?#].*)?', re.IGNORECASE)


def _resolve_source_branch(image: ImageMetadata, repo_name: str) -> str:
    git = image.config.content.source.git
    target = git.branch.target
    if not target or not SourceResolver.is_branch_commit_hash(target):
        return target

    # A detached assembly pin changes the build revision, but the fix PR still
    # targets the public upstream branch or the image's original source branch.
    if git.url:
        public_url, public_branch, _ = SourceResolver.get_public_upstream(
            git.url, image.runtime.group_config.public_upstreams
        )
        if public_branch and public_url.lower() == f'https://github.com/{repo_name}':
            return public_branch
    return image.raw_config.content.source.git.branch.target


class PayloadFixChecker:
    """Resolve only linked payload components and reuse lookups within one sweep."""

    def __init__(self, images: list[ImageMetadata], tracker: JIRABugTracker):
        self.tracker = tracker
        self.images_by_repo = defaultdict(list)
        self.builds = {}
        self.pulls = {}
        self.comparisons = {}
        for image in images:
            if image.base_only or not image.is_release or not image.is_payload:
                continue
            git = image.config.content.source.git
            # The public PR and the private build source can refer to the same image.
            for url in {convert_remote_git_to_https(u).lower() for u in (git.web, git.url) if u}:
                self.images_by_repo[url].append(image)

    def _matching_fixes(self, bug: JIRABug):
        """Yield merged PRs targeting a configured payload source and branch."""
        for url in self.tracker.get_bug_remote_link_urls(bug):
            match = _PR_URL.fullmatch(url)
            if not match:
                continue
            repo_name, number = match.groups()
            repo_name = repo_name.lower()
            images = self.images_by_repo.get(f'https://github.com/{repo_name}')
            if not images:
                continue

            LOGGER.info("Checking %s against linked PR %s#%s", bug.id, repo_name, number)
            key = (repo_name, int(number))
            if key not in self.pulls:
                client = get_github_client_for_org(repo_name.split('/')[0])
                repo = client.get_repo(repo_name, lazy=True)
                self.pulls[key] = (repo, repo.get_pull(int(number)))
            repo, pr = self.pulls[key]
            if pr.merged:
                for image in images:
                    if _resolve_source_branch(image, repo_name) == pr.base.ref:
                        yield image, repo, pr.merge_commit_sha, url

    async def contains_fix(self, bug: JIRABug) -> bool:
        """Return False for missing PRs or commits and propagate other GitHub failures."""
        try:
            return await self._check_matching_fixes(bug)
        except GithubException as exc:
            if exc.status != 404:
                raise
            LOGGER.warning("Excluding %s: GitHub could not resolve the PR or commit: %s", bug.id, exc)
            return False

    async def _check_matching_fixes(self, bug: JIRABug) -> bool:
        """Require at least one matching merged PR and all applicable fixes in the payload."""
        matched = False
        for image, repo, fix, url in self._matching_fixes(bug):
            matched = True
            if image.distgit_key not in self.builds:
                # Match find-builds selection, including pins and unchanged images
                # omitted from the shipment because they were already shipped.
                self.builds[image.distgit_key] = await image.get_latest_build(
                    el_target=image.branch_el_target(), exclude_large_columns=True, embargoed=False
                )
            build = self.builds[image.distgit_key]
            if not build or not build.commitish or not fix:
                LOGGER.warning("Excluding %s: missing source revision for %s or %s", bug.id, url, image.distgit_key)
                return False
            if fix == build.commitish:
                continue
            comparison = (repo, fix, build.commitish)
            if comparison not in self.comparisons:
                # GitHub reports the head (selected build) relative to the base (fix).
                self.comparisons[comparison] = repo.compare(fix, build.commitish).status
            if self.comparisons[comparison] not in ('ahead', 'identical'):
                LOGGER.warning(
                    "Excluding %s: %s (%s) does not contain %s (%s)", bug.id, build.nvr, build.commitish, url, fix
                )
                return False
        if not matched:
            LOGGER.warning("Excluding %s: no merged PR matched a payload source and branch", bug.id)
        return matched
