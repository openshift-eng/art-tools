import logging
import os
import re
import shutil
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Optional, Tuple, cast

import aiohttp
from artcommonlib import assertion, constants, exectools
from artcommonlib import util as art_util
from artcommonlib.assembly import AssemblyTypes
from artcommonlib.git_helper import git_clone
from artcommonlib.github_auth import get_github_client_for_org, get_github_git_auth_env
from artcommonlib.lock import get_named_semaphore
from artcommonlib.model import ListModel, Missing, MissingModel, Model
from artcommonlib.overlay_assemblies import get_overlay_assembly_config
from github import GithubException, UnknownObjectException

from doozerlib.record_logger import RecordLogger

if TYPE_CHECKING:
    from doozerlib.metadata import Metadata

LOGGER = logging.getLogger(__name__)


@dataclass
class SourceResolution:
    """A dataclass for caching the result of SourceResolver.resolve_source."""

    source_path: str
    """ The local path to the source code repository. """
    url: str
    """ The URL (usually HTTPS or SSH) of the source code repository (for pushing). """
    branch: str
    """ The branch name (or commit hash) of the source code repository. """
    https_url: str
    """ The HTTPS URL (instead of SSH) of the source code repository (for pushing). """
    commit_hash: str
    """ The commit hash of the current HEAD. """

    @property
    def commit_hash_short(self):
        """The short commit hash of the current HEAD."""
        return self.commit_hash[:7]

    committer_date: datetime
    """ The committer date of the current HEAD. """
    latest_tag: str
    """ The latest tag of the current HEAD. """
    has_public_upstream: bool
    """ True if the source code repository has a public upstream """
    public_upstream_url: str
    """ The public upstream URL of the source code repository. If the source code repository does not have a public upstream, this will be the same as the https_url. """
    public_upstream_branch: str
    """ The public upstream branch name of the source code repository. If the source code repository does not have a public upstream, this will be the same as the branch. """
    source_origin: Optional[str] = None
    managed_source: bool = False
    pull_url: Optional[str] = None
    """ The URL to pull from. If None, uses url for both pull and push. """

    @property
    def https_pull_url(self) -> str:
        """The HTTPS URL for pulling. If pull_url is None, returns https_url."""
        if self.pull_url:
            return art_util.convert_remote_git_to_https(self.pull_url)
        return self.https_url

    @property
    def is_fork_build(self) -> bool:
        """True if building from a fork (pull_url differs from push url).

        When url_pull is set in image metadata to a different URL than url,
        it indicates a fork-based test build.
        """
        return not self.managed_source and self.pull_url is not None and self.pull_url != self.url


class SourceResolver:
    """A class for resolving source code repositories."""

    def __init__(
        self,
        sources_base_dir: str,
        cache_dir: Optional[str],
        group_config: Model,
        local=False,
        upcycle=False,
        stage=False,
        record_logger: Optional[RecordLogger] = None,
        state_holder: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Initialize a new SourceResolver instance.
        :param sources_base_dir: The base directory where source code repositories will be cloned.
        :param cache_dir: The base directory where source code repositories will be cached.
        :param group_config: The group configuration.
        :param local: If True, the source code repositories will be resolved locally.
        :param upcycle: If True, the source code repositories will be refreshed.
        :param stage: If True, the stage branch will be used instead of the target branch.
        :param record_logger: The record logger to use for logging source resolutions.
        :param state_holder: The state holder dict to use for storing source resolutions.
        """
        self.sources_base_dir = Path(sources_base_dir)
        self.local = local
        # Map of source code repo aliases (e.g. "ose") to named tuples representing the source resolution cache.
        # See registry_repo.
        self.source_resolutions: Dict[str, SourceResolution] = {}
        self.upcycle = upcycle
        self.stage = stage
        self.cache_dir = cache_dir
        self._group_config = group_config
        self._record_logger = record_logger
        self._state_holder = state_holder

    def resolve_source(self, meta: 'Metadata', no_clone: bool = False) -> SourceResolution:
        """Resolve the source code repository for the specified metadata.
        :param meta: The metadata to resolve the source code repository for.
        :param no_clone: If True, the source code repository will not be cloned. Only the source resolution object will be returned.
        :return: A SourceResolution instance containing the information of the resolved source code repository.
        """
        LOGGER.debug("Resolving source for {}".format(meta.qualified_key))
        overlay = getattr(meta.runtime, 'assembly_type', None) is AssemblyTypes.OVERLAY
        public_source = get_overlay_assembly_config(
            self._group_config.get('name'), self._group_config
        ).public_source_enabled
        managed = overlay
        if public_source and not overlay:
            managed = self.configure_public_source(meta)
        if overlay:
            meta.runtime.overlay_plan.configure_source(meta)

        def resolved(result):
            if managed:
                git = meta.config.content.source.git
                expected = art_util.convert_remote_git_to_https(git.get('url_pull', git.url))
                expected_push = art_util.convert_remote_git_to_https(git.url)
                if art_util.convert_remote_git_to_https(result.url) != expected_push:
                    raise IOError(
                        'Cached source push destination differs from the selected source; rerun with --upcycle'
                    )
                if result.https_pull_url != expected:
                    raise IOError('Cached source origin differs from the selected source; rerun with --upcycle')
                if overlay and result.commit_hash and meta.commitish and result.commit_hash != meta.commitish:
                    raise IOError('Cached overlay source revision changed; rerun with --upcycle')
                result.managed_source = True
                result.source_origin = 'openshift-priv' if '/openshift-priv/' in result.https_pull_url else 'public'
            return result

        source = cast(Optional[Model], meta.config.content.source)
        if not source:
            raise ValueError(f"No source defined in metadata config for {meta.qualified_key}")

        source_details = None
        # This allows passing `--source <distgit_key> path` to
        # override any source to something local without it
        # having been configured for an alias
        if self.local and meta.distgit_key in self.source_resolutions:
            alias = meta.distgit_key
        elif 'git' in source:
            git_url = urllib.parse.urlparse(art_util.convert_remote_git_to_https(source.git.url))
            name = os.path.splitext(os.path.basename(git_url.path))[0]
            alias = f'{meta.namespace}_{meta.name}_{name}'
            source_details = dict(source.git)
        elif 'alias' in source:
            alias = str(source.alias)
        else:
            raise ValueError(f"No source url or alias defined for {meta.qualified_key}")

        LOGGER.debug("Resolving local source directory for alias {}".format(alias))
        if alias in self.source_resolutions:
            r = self.source_resolutions[alias]
            path = r.source_path
            meta.public_upstream_url = r.public_upstream_url
            meta.public_upstream_branch = r.public_upstream_branch
            LOGGER.debug("returning previously resolved path for alias {}: {}".format(alias, path))
            return resolved(self.source_resolutions[alias])

        # Where the source will land, check early so we know if old or new style
        if not source_details:  # old style alias was given
            if self._group_config.sources is Missing or alias not in self._group_config.sources:
                raise IOError("Source alias not found in specified sources or in the current group: %s" % alias)
            source_details = dict(self._group_config.sources[alias])
            source_dir = os.path.join(self.sources_base_dir, f"global_{alias}")
        else:
            source_dir = os.path.join(self.sources_base_dir, alias)

        LOGGER.debug("checking for source directory in source_dir: {}".format(source_dir))

        with get_named_semaphore(source_dir, is_dir=True):
            if alias in self.source_resolutions:  # we checked before, but check again inside the lock
                r = self.source_resolutions[alias]
                path = r.source_path
                meta.public_upstream_url = r.public_upstream_url
                meta.public_upstream_branch = r.public_upstream_branch
                LOGGER.debug("returning previously resolved path for alias {}: {}".format(alias, path))
                return resolved(self.source_resolutions[alias])

            # If this source has already been extracted for this working directory
            if os.path.isdir(source_dir):
                if not self.upcycle:
                    # Store so that the next attempt to resolve the source hits the map
                    r = self.register_source_alias(alias, source_dir)
                    path = r.source_path
                    LOGGER.info("Source '{}' already exists in (skipping clone): {}".format(alias, source_dir))
                    meta.public_upstream_url = r.public_upstream_url
                    meta.public_upstream_branch = r.public_upstream_branch
                    return resolved(self.source_resolutions[alias])
                if self.local:
                    raise IOError("--upcycle mode doesn't work with --local.")
                LOGGER.info("Refreshing source for '{}' due to --upcycle: {}".format(alias, source_dir))
                shutil.rmtree(source_dir)

            if meta.prevent_cloning:
                raise IOError(
                    f'Attempt to clone upstream {meta.distgit_key} after cloning disabled; a regression has been introduced.'
                )

            use_source_fallback_branch = cast(str, self._group_config.use_source_fallback_branch or "yes")
            clone_branch, _ = self.detect_remote_source_branch(source_details, self.stage, use_source_fallback_branch)

            url = str(source_details["url"])
            pull_url = source_details.get("url_pull")  # Extract optional pull URL
            has_public_upstream = False
            if self._group_config.public_upstreams:
                meta.public_upstream_url, meta.public_upstream_branch, has_public_upstream = self.get_public_upstream(
                    url, self._group_config.public_upstreams
                )

            # ART-14540: Check branch protection for the resolved branch
            if not self.is_branch_commit_hash(clone_branch):
                allow_unprotected = source_details.get("allow_unprotected_branch", False)
                if not allow_unprotected:
                    # Check the public upstream URL if available, otherwise the source URL
                    check_url = (
                        (pull_url or url) if overlay else (meta.public_upstream_url if has_public_upstream else url)
                    )
                    check_branch = (
                        (meta.public_upstream_branch or clone_branch) if has_public_upstream else clone_branch
                    )
                    if overlay:
                        check_branch = clone_branch
                    is_protected = self._check_branch_protection(check_url, check_branch)
                    if not is_protected:
                        owners = list(meta.config.owners or [])
                        if self._record_logger:
                            self._record_logger.add_record(
                                "branch_protection_missing",
                                distgit=meta.qualified_key,
                                source_url=check_url,
                                branch=check_branch,
                                owners=",".join(owners),
                            )
                        LOGGER.warning(
                            "Branch '%s' in %s does not have branch protection enabled. "
                            "Please enable branch protection or set 'allow_unprotected_branch: true' "
                            "in the image/rpm metadata under content.source.git to override.",
                            check_branch,
                            check_url,
                        )

            if no_clone:
                https_url = art_util.convert_remote_git_to_https(url)
                return resolved(
                    SourceResolution(
                        source_path=source_dir,
                        url=url,
                        branch=clone_branch,
                        https_url=https_url,
                        commit_hash="",
                        committer_date=datetime.fromtimestamp(0, timezone.utc),
                        latest_tag="",
                        has_public_upstream=has_public_upstream,
                        public_upstream_url=meta.public_upstream_url or https_url,
                        public_upstream_branch=meta.public_upstream_branch or clone_branch,
                        pull_url=pull_url,
                    )
                )

            clone_url = pull_url or url  # Use pull URL for cloning if available
            LOGGER.info("Attempting to checkout source '%s' branch %s in: %s" % (clone_url, clone_branch, source_dir))
            try:
                # clone all branches as we must sometimes reference master /OWNERS for maintainer information
                if self.is_branch_commit_hash(branch=clone_branch):
                    gitargs = []
                else:
                    gitargs = ['--branch', clone_branch]

                # Use blobless clone to reduce transfer size for large repos (e.g. kubernetes,
                # installer). All commits and trees are fetched, but file contents (blobs) are
                # downloaded on demand when checkout materializes the working tree.
                gitargs.append('--filter=blob:none')

                git_clone(
                    clone_url,
                    source_dir,
                    gitargs=gitargs,
                    set_env=constants.GIT_NO_PROMPTS,
                    git_cache_dir=self.cache_dir,
                )

                # Git may lazily fetch blobs while materializing a worktree from
                # the blobless clone, so keep GitHub auth available for checkout.
                git_checkout_env = constants.GIT_NO_PROMPTS
                if self.is_branch_commit_hash(branch=clone_branch) or meta.commitish:
                    git_checkout_env = {
                        **constants.GIT_NO_PROMPTS,
                        **get_github_git_auth_env(url=clone_url),
                    }

                # If we used pull_url for cloning, configure a separate push URL on
                # origin so that fetch still points at the clone source.  This keeps
                # the blobless-clone promisor remote intact — git can lazily fetch
                # blobs from the original fetch URL when needed.
                if pull_url and pull_url != url:
                    with exectools.Dir(source_dir):
                        # Set push URL only; keep fetch URL at clone source for blobless blob fetches
                        exectools.cmd_assert(f'git remote set-url --push origin {url}')

                if self.is_branch_commit_hash(branch=clone_branch):
                    with exectools.Dir(source_dir):
                        exectools.cmd_assert(f'git checkout {clone_branch}', set_env=git_checkout_env)

                if meta.commitish:
                    # With the alias registered, check out the commit we want
                    LOGGER.info(f"Determining if commit-ish {meta.commitish} exists")
                    cmd = ["git", "-C", source_dir, "cat-file", "-e", meta.commitish + "^{commit}"]
                    exectools.cmd_assert(cmd, set_env=git_checkout_env)
                    LOGGER.info(f"Checking out commit-ish {meta.commitish}")
                    exectools.cmd_assert(
                        ["git", "-C", source_dir, "reset", "--hard", meta.commitish],
                        set_env=git_checkout_env,
                    )

                # fetch public upstream source (skip for fork builds — the fork's
                # branch likely doesn't exist on the public upstream repo)
                is_fork = not managed and pull_url is not None and pull_url != url
                if has_public_upstream and not is_fork and not overlay:
                    self.setup_and_fetch_public_upstream_source(
                        meta.public_upstream_url,
                        meta.public_upstream_branch or clone_branch,
                        source_dir,
                        source_url=clone_url,
                    )

            except IOError as e:
                LOGGER.info("Unable to checkout branch {}: {}".format(clone_branch, str(e)))
                shutil.rmtree(source_dir)
                raise IOError("Error checking out target branch of source '%s' in %s: %s" % (alias, source_dir, str(e)))

            # Store so that the next attempt to resolve the source hits the map
            self.register_source_alias(alias, source_dir)

            return resolved(self.source_resolutions[alias])

    @staticmethod
    def private_build_url(url, mappings):
        url = art_util.convert_remote_git_to_https(url)
        if '/openshift-priv/' in url:
            return url
        for mapping in sorted(
            mappings or [], key=lambda entry: len(art_util.convert_remote_git_to_https(entry['public'])), reverse=True
        ):
            public = art_util.convert_remote_git_to_https(mapping['public'])
            private = art_util.convert_remote_git_to_https(mapping['private'])
            if url == public or url.startswith(public + '/'):
                suffix = url[len(public) :]
                public_org = public.rsplit('/', 1)[-1]
                if private.endswith('/openshift-priv') and public_org != 'openshift' and suffix:
                    suffix = '/' + public_org + '-' + suffix.lstrip('/')
                return private + suffix
        raise ValueError('A mapped private ART build destination is required')

    def configure_public_source(self, meta):
        source = meta.config.content.source
        if source.git:
            git = source.git.primitive()
        elif source.alias:
            git = self._group_config.sources[source.alias].primitive()
        else:
            raise ValueError(f'{meta.distgit_key}: a public source is required')
        original_pull = git.get('url_pull')
        if original_pull:
            original_pull = art_util.convert_remote_git_to_https(original_pull)
            if '/openshift-priv/' in original_pull.lower():
                raise ValueError(f'{meta.distgit_key}: private url_pull is forbidden for public source builds')
        public_url, branch, _ = self.get_public_upstream(git['url'], self._group_config.public_upstreams)
        if '/openshift-priv/' in public_url:
            raise ValueError(f'{meta.distgit_key}: no mapped public source; private fallback is forbidden')
        # External fork test builds retain their anonymous-readability visibility check.
        if original_pull and original_pull != public_url:
            return False
        git['url'] = self.private_build_url(git['url'], self._group_config.public_upstreams)
        git['url_pull'] = public_url
        if branch:
            git['branch'] = {**git['branch'], 'target': branch}
        source['git'] = Model(git)
        source.pop('alias', None)
        return True

    @staticmethod
    async def is_fork_commit_public(source: SourceResolution, source_dir: Path) -> bool:
        """Verify that the resolved commit is reachable from an anonymously advertised fork ref."""
        if not source.pull_url or not re.fullmatch(r'[0-9a-f]{40}', source.commit_hash):
            return False

        try:
            url = art_util.ensure_github_https_url(source.pull_url)
            match = re.fullmatch(r'https://github\.com/([a-z0-9-]+)/([a-z0-9_.-]+)', url, re.IGNORECASE)
            if not match or match[2] in ('.', '..'):
                return False
            repository = f'{match[1]}/{match[2]}'
            refs_url = f'https://api.github.com/repos/{repository}/git/matching-refs/'
            # An authenticated read could also see refs in a private fork.
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10), trust_env=False) as session:
                async with session.get(refs_url, allow_redirects=False) as response:
                    if response.status != 200:
                        LOGGER.warning(
                            'Could not verify public refs for GitHub fork %s: HTTP %s', repository, response.status
                        )
                        return False
                    public_tips = {
                        ref['object']['sha']
                        for ref in await response.json()
                        if ref['ref'].startswith(('refs/heads/', 'refs/tags/'))
                    }

            if source.commit_hash in public_tips:
                return True
            if not public_tips:
                return False

            # A matching object ID ties the local ancestry proof to a current public ref.
            _, containing_tips, _ = await exectools.cmd_gather_async(
                [
                    'git',
                    '--no-replace-objects',
                    '-C',
                    str(source_dir),
                    'for-each-ref',
                    f'--contains={source.commit_hash}',
                    '--format=%(objectname)',
                    'refs/heads',
                    'refs/remotes',
                    'refs/tags',
                ],
                env={**os.environ, 'GIT_NO_LAZY_FETCH': '1'},
                timeout=10,
            )
            return bool(public_tips.intersection(containing_tips.splitlines()))
        except (aiohttp.ClientError, OSError, ValueError, TypeError, KeyError, AttributeError):
            LOGGER.warning('Could not verify public refs for the fork of %s', source.https_url)
            return False

    @staticmethod
    def detect_remote_source_branch(
        source_details: Dict[str, Any], stage: bool, use_source_fallback_branch: str = "yes"
    ) -> Tuple[str, str]:
        """Find a configured source branch that exists, or raise DoozerFatalError.

        :param source_details: The source details from the metadata config.
        :param stage: If True, the stage branch will be used instead of the target branch.
        :param use_source_fallback_branch: The fallback strategy to use. Must be one of "yes", "always", or "never".
        :returns: Returns branch name and git hash
        """
        if use_source_fallback_branch not in ["yes", "always", "never"]:
            raise ValueError(f"Invalid value for use_source_fallback_branch: {use_source_fallback_branch}")

        if isinstance(source_details, MissingModel):
            raise ValueError(
                "source_details is a MissingModel sentinel; the metadata config "
                "is missing content.source.git or the Model was corrupted during config merge"
            )

        git_url = source_details.get("url_pull", source_details["url"])  # Use pull URL if available
        branches = source_details["branch"]

        stage_branch = branches.get("stage", None) if stage else None
        if stage_branch:
            LOGGER.info('Normal branch overridden by --stage option, using "{}"'.format(stage_branch))
            result = SourceResolver._get_remote_branch_ref(git_url, stage_branch)
            if result:
                return stage_branch, result
            raise IOError(
                '--stage option specified and no stage branch named "{}" exists for {}'.format(stage_branch, git_url)
            )

        branch = branches["target"]  # This is a misnomer as it can also be a git commit hash an not just a branch name.
        fallback_branch = branches.get("fallback", None)
        if use_source_fallback_branch == "always" and fallback_branch:
            # only use the fallback (unless none is given)
            branch, fallback_branch = fallback_branch, None
        elif use_source_fallback_branch == "never":
            # ignore the fallback
            fallback_branch = None

        if SourceResolver.is_branch_commit_hash(branch):
            return branch, branch

        result = SourceResolver._get_remote_branch_ref(git_url, branch)
        if result:
            return branch, result

        if not fallback_branch:
            raise IOError('Requested target branch {} does not exist and no fallback provided'.format(branch))

        LOGGER.info('Target branch does not exist in {}, checking fallback branch {}'.format(git_url, fallback_branch))
        result = SourceResolver._get_remote_branch_ref(git_url, fallback_branch)
        if result:
            return fallback_branch, result
        raise IOError('Requested fallback branch {} does not exist'.format(branch))

    @staticmethod
    def is_branch_commit_hash(branch):
        """
        When building custom assemblies, it is sometimes useful to
        pin upstream sources to specific git commits. This cannot
        be done with standard assemblies which should be built from
        branches.
        :param branch: A branch name in rpm or image metadata.
        :returns: Returns True if the specified branch name is actually a commit hash for a custom assembly.
        """
        if len(branch) >= 7:  # The hash must be sufficiently unique
            try:
                int(branch, 16)  # A hash must be a valid hex number
                return True
            except ValueError:
                pass
        return False

    @staticmethod
    def _get_remote_branch_ref(git_url, branch):
        """
        Detect whether a single branch exists on a remote repo; returns git hash if found
        :param git_url: The URL to the git repo to check.
        :param branch: The name of the branch. If the name is not a branch and appears to be a commit
                hash, the hash will be returned without modification.
        """
        git_url = art_util.ensure_github_https_url(git_url)
        auth_env = get_github_git_auth_env(url=git_url)
        LOGGER.info('Checking if target branch {} exists in {}'.format(branch, git_url))

        try:
            out, _ = exectools.cmd_assert(
                'git ls-remote --heads {} refs/heads/{}'.format(git_url, branch), retries=3, set_env=auth_env
            )
        except Exception as err:
            LOGGER.error('Error attempting to find target branch {} hash: {}'.format(branch, err))
            return None
        result = out.strip()
        if not result and SourceResolver.is_branch_commit_hash(branch):
            return branch

        return result.split()[0] if result else None

    @staticmethod
    def _check_branch_protection(git_url: str, branch: str) -> bool:
        """
        Check if a GitHub branch has branch protection enabled.
        Uses the PyGithub Branch object's `protected` boolean, which does NOT
        require admin access (unlike the /protection endpoint).

        Returns True if the branch is protected or if the check cannot be performed
        (non-GitHub repo, missing token, API errors). Returns False only when the
        API confirms the branch is unprotected.

        Arg(s):
            git_url (str): The git URL of the repository (SSH or HTTPS).
            branch (str): The branch name to check.
        Return Value(s):
            bool: True if protected or check is inconclusive, False if confirmed unprotected.
        """
        https_url = art_util.convert_remote_git_to_https(git_url)
        if "github.com" not in https_url:
            LOGGER.info("Skipping branch protection check for non-GitHub repo: %s", https_url)
            return True

        _, owner, repo = art_util.split_git_url(git_url)

        try:
            gh = get_github_client_for_org(owner)
            gh_repo = gh.get_repo(f"{owner}/{repo}")
            gh_branch = gh_repo.get_branch(branch)
            if gh_branch.protected:
                LOGGER.info("Branch protection confirmed for %s/%s branch %s", owner, repo, branch)
                return True
            LOGGER.warning("Branch %s in %s/%s is NOT protected", branch, owner, repo)
            return False
        except UnknownObjectException:
            LOGGER.warning(
                "Branch %s or repo %s/%s not found on GitHub; failing open",
                branch,
                owner,
                repo,
            )
            return True
        except GithubException as e:
            LOGGER.warning(
                "GitHub API error checking branch protection for %s/%s branch %s: %s",
                owner,
                repo,
                branch,
                e,
            )
            return True
        except Exception as e:
            LOGGER.warning(
                "Unexpected error checking branch protection for %s/%s branch %s: %s",
                owner,
                repo,
                branch,
                e,
            )
            return True

    def register_source_alias(self, alias: str, path: str):
        LOGGER.info("Registering source alias %s: %s" % (alias, path))
        path = os.path.abspath(path)
        assertion.isdir(path, "Error registering source alias %s" % alias)
        with exectools.Dir(path):
            url = None
            origin_url = "?"
            # When a separate push URL is configured (via set-url --push),
            # remote.origin.pushurl holds the push destination while
            # remote.origin.url holds the fetch (clone) source.
            rc_push, out_push, _ = exectools.cmd_gather(["git", "config", "--get", "remote.origin.pushurl"])
            rc1, out_origin, err_origin = exectools.cmd_gather(["git", "config", "--get", "remote.origin.url"])
            if rc_push == 0:
                url = out_push.strip()
            elif rc1 == 0:
                url = out_origin.strip()
            else:
                LOGGER.error("Failed acquiring origin url for source alias %s: %s" % (alias, err_origin))
            if url:
                # Usually something like "git@github.com:openshift/origin.git"
                # But we want an https hyperlink like http://github.com/openshift/origin
                if url.startswith("git@"):
                    origin_url = art_util.convert_remote_git_to_https(url)
                else:
                    origin_url = url

            branch = None
            rc2, out_branch, err_branch = exectools.cmd_gather(["git", "rev-parse", "--abbrev-ref", "HEAD"])
            if rc2 == 0:
                branch = out_branch.strip()
            else:
                LOGGER.error("Failed acquiring origin branch for source alias %s: %s" % (alias, err_branch))

            if not url or not branch:
                raise IOError(f"Couldn't detect source URL or branch for local source {path}. Is it a valid Git repo?")

            # Detect pull URL: if a separate pushurl is configured, the fetch
            # URL (remote.origin.url) is the pull source.  Also check for a
            # legacy 'pull' remote from older clones.
            pull_url = None
            if rc_push == 0 and rc1 == 0:
                fetch_url = out_origin.strip()
                if fetch_url != url:
                    pull_url = fetch_url
            else:
                rc_pull, out_pull, _ = exectools.cmd_gather(["git", "config", "--get", "remote.pull.url"])
                if rc_pull == 0:
                    pull_url = out_pull.strip()

            out, _ = exectools.cmd_assert(["git", "rev-parse", "HEAD"])
            commit_hash = out.strip()

            out, _ = exectools.cmd_assert("git log -1 --format=%ct")
            comitter_date = datetime.fromtimestamp(float(out.strip()), timezone.utc)
            out, _ = exectools.cmd_assert("git describe --always --tags HEAD")
            latest_tag = out.strip()

            has_public_upstream = False
            public_upstream_url = origin_url
            public_upstream_branch = branch
            if branch != 'HEAD' and self._group_config.public_upstreams:
                # If branch == HEAD, our source is a detached HEAD.
                public_upstream_url, public_upstream_branch_override, has_public_upstream = self.get_public_upstream(
                    url, self._group_config.public_upstreams
                )
                if public_upstream_branch_override:
                    public_upstream_branch = public_upstream_branch_override

            resolution = SourceResolution(
                source_path=path,
                url=url,
                branch=branch,
                https_url=origin_url,
                commit_hash=commit_hash,
                committer_date=comitter_date,
                latest_tag=latest_tag,
                has_public_upstream=has_public_upstream,
                public_upstream_url=public_upstream_url,
                public_upstream_branch=public_upstream_branch,
                pull_url=pull_url,
            )
            self.source_resolutions[alias] = resolution
            if self._record_logger:
                self._record_logger.add_record(
                    "source_alias", alias=alias, origin_url=origin_url, branch=branch or '?', path=path
                )
            if self._state_holder is not None:
                self._state_holder[alias] = {
                    'url': origin_url,
                    'branch': branch or '?',
                    'path': path,
                }
            return resolution

    @staticmethod
    def get_public_upstream(remote_git: str, public_upstreams: ListModel) -> Tuple[str, Optional[str], bool]:
        """
        Some upstream repo are private in order to allow CVE workflows. While we
        may want to build from a private upstream, we don't necessarily want to confuse
        end-users by referencing it in our public facing image labels / etc.
        In group.yaml, you can specify a mapping in "public_upstreams". It
        represents private_url_prefix => public_url_prefix. Remote URLs passed to this
        method which contain one of the private url prefixes will be translated
        into a new string with the public prefix in its place. If there is not
        applicable mapping, the incoming url will still be normalized into https.
        :param remote_git: The URL to analyze for private repo patterns.
        :param public_upstreams: The public upstream configuration from group.yaml.
        :return: tuple (url, branch, has_public_upstream)
            - url: An https normalized remote address with private repo information replaced. If there is no
                   applicable private repo replacement, remote_git will be returned (normalized to https).
            - branch: Optional public branch name if the public upstream source use a different branch name from the private upstream.
            - has_public_upstream: True if the public upstream source is found in the public_upstreams mapping.
        """
        remote_https = art_util.convert_remote_git_to_https(remote_git)

        if public_upstreams:
            # We prefer the longest match in the mapping, so iterate through the entire
            # map and keep track of the longest matching private remote.
            target_priv_prefix = None
            target_pub_prefix = None
            target_pub_branch = None
            for upstream in public_upstreams:
                priv = upstream["private"]
                pub = upstream["public"]
                # priv can be a full repo, or an organization (e.g. git@github.com:openshift)
                # It will be treated as a prefix to be replaced
                https_priv_prefix = art_util.convert_remote_git_to_https(
                    priv
                )  # Normalize whatever is specified in group.yaml
                https_pub_prefix = art_util.convert_remote_git_to_https(pub)
                if remote_https.startswith(f'{https_priv_prefix}/') or remote_https == https_priv_prefix:
                    # If we have not set the prefix yet, or if it is longer than the current contender
                    if not target_priv_prefix or len(https_priv_prefix) > len(target_priv_prefix):
                        target_priv_prefix = https_priv_prefix
                        target_pub_prefix = https_pub_prefix
                        target_pub_branch = upstream.get("public_branch")

            if target_priv_prefix:
                repo_path = remote_https[len(target_priv_prefix) :]  # e.g., "/migtools-mig-operator"

                # Extract public org name
                pub_org = target_pub_prefix.split('/')[-1]  # e.g., "migtools"

                # If public org is not "openshift", try removing org prefix from repo name
                if pub_org != "openshift":
                    repo_name = repo_path.lstrip('/')  # "migtools-mig-operator"
                    if repo_name.startswith(f"{pub_org}-"):
                        # Remove the org prefix: "migtools-mig-operator" → "mig-operator"
                        repo_without_prefix = repo_name.removeprefix(f"{pub_org}-")
                        return f'{target_pub_prefix}/{repo_without_prefix}', target_pub_branch, True

                # Fallback to original behavior
                return f'{target_pub_prefix}{repo_path}', target_pub_branch, True

        return remote_https, None, False

    @staticmethod
    def setup_and_fetch_public_upstream_source(
        public_source_url: str,
        public_upstream_branch: str,
        source_dir: str,
        source_url: str | None = None,
    ):
        """
        Fetch public upstream source for specified Git repository. Set up public_upstream remote if needed.

        :param public_source_url: HTTPS Git URL of the public upstream source
        :param public_upstream_branch: Git branch of the public upstream source
        :param source_dir: Path to the local Git repository
        :param source_url: Git URL of the clone source, used for lazy object fetches
        """
        out, _ = exectools.cmd_assert(["git", "-C", source_dir, "remote"])
        if 'public_upstream' not in out.strip().split():
            exectools.cmd_assert(["git", "-C", source_dir, "remote", "add", "--", "public_upstream", public_source_url])
        else:
            exectools.cmd_assert(
                ["git", "-C", source_dir, "remote", "set-url", "--", "public_upstream", public_source_url]
            )
        # A blobless partial clone can lazily retrieve missing objects from the
        # clone's promisor remote (origin), which may be private and require
        # different credentials from the public upstream.
        fetch_env = {**constants.GIT_NO_PROMPTS, **get_github_git_auth_env(url=source_url or public_source_url)}
        exectools.cmd_assert(
            ["git", "-C", source_dir, "fetch", "--", "public_upstream", public_upstream_branch],
            retries=3,
            set_env=fetch_env,
        )

    @staticmethod
    def get_source_dir(source: SourceResolution, metadata: 'Metadata', check=True) -> Path:
        if not metadata.has_source():
            raise ValueError("Metadata does not have a source")
        source_dir = Path(source.source_path)
        sub_path = metadata.config.content.source.path
        if sub_path is not Missing:
            source_dir = source_dir.joinpath(str(sub_path))
        if check and not source_dir.is_dir():
            raise FileNotFoundError(f"Source directory {source_dir} doesn't exist")
        return source_dir
