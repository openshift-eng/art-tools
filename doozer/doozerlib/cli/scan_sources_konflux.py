import asyncio
import json
import logging
import os
import re
import tempfile
from datetime import datetime, timedelta, timezone
from functools import wraps
from typing import Dict, List, Optional, Set, cast

import aiohttp
import artcommonlib.util
import click
import dateutil.parser
import pycares
import yaml
from artcommonlib import exectools
from artcommonlib.arch_util import brew_arch_for_go_arch, go_arch_for_brew_arch
from artcommonlib.assembly import AssemblyTypes
from artcommonlib.constants import SCAN_SOURCES_CONCURRENCY_LIMIT
from artcommonlib.exectools import cmd_gather_async
from artcommonlib.github_auth import get_github_client_for_org, get_github_git_auth_env, get_github_git_pat_env
from artcommonlib.konflux.konflux_build_record import Engine, KonfluxBuildRecord
from artcommonlib.konflux.package_rpm_finder import PackageRpmFinder
from artcommonlib.model import Missing, Model
from artcommonlib.overlay_assemblies import get_overlay_assembly_config
from artcommonlib.pushd import Dir
from artcommonlib.release_util import isolate_timestamp_in_release, split_el_suffix_in_release
from artcommonlib.rhcos import get_latest_layered_rhcos_build, get_primary_container_name
from artcommonlib.rpm_utils import parse_nvr, to_nevra
from artcommonlib.telemetry import start_as_current_span_async
from artcommonlib.util import deep_merge, fetch_slsa_attestation, uses_konflux_imagestream_override
from artcommonlib.variants import BuildVariant
from async_lru import alru_cache
from opentelemetry import trace
from opentelemetry.trace import StatusCode
from tenacity import retry, retry_if_not_exception_type, stop_after_attempt, wait_fixed

from doozerlib import brew, rhcos, util
from doozerlib.build_info import KonfluxBuildRecordInspector
from doozerlib.cli import cli, click_coroutine, pass_runtime
from doozerlib.cli import release_gen_payload as rgp
from doozerlib.exceptions import DoozerFatalError
from doozerlib.image import ImageMetadata
from doozerlib.metadata import Metadata, RebuildHint, RebuildHintCode
from doozerlib.repodata import Rpm
from doozerlib.rpmcfg import RPMMetadata
from doozerlib.runtime import Runtime
from doozerlib.source_resolver import SourceResolver
from doozerlib.util import oc_image_info_for_arch_async

DEFAULT_THRESHOLD_HOURS = 6
# A fixed invalidation date, rather than a rolling build-age threshold.
DEFAULT_REBUILD_BEFORE = '2026-11-16T00:00:00Z'

FLOATING_GOLANG_BUILDER_TAG_RE = re.compile(r'^[^@\s]+:golang-builder-v[0-9]+\.[0-9]+-rhel[0-9]+$')

TRACER = trace.get_tracer(__name__)


class ConfigScanSources:
    def __init__(
        self,
        runtime: Runtime,
        ci_kubeconfig: str,
        session: aiohttp.ClientSession,
        as_yaml: bool,
        rebase_priv: bool = False,
        dry_run: bool = False,
        variant: str = 'ocp',
        skip_rpms: bool = False,
        rebuild_before: Optional[datetime] = None,
        skip_plashet_checks: bool = False,
    ):
        if runtime.konflux_db is None:
            raise DoozerFatalError('Cannot run scan-sources without a valid Konflux DB connection')
        runtime.konflux_db.bind(KonfluxBuildRecord)

        # GitHub auth is handled by get_github_client_for_org() with App auth / PAT fallback

        self.logger = logging.getLogger(__name__)
        self.runtime = runtime
        self.session = session
        self.ci_kubeconfig = ci_kubeconfig
        self.as_yaml = as_yaml
        self.rebase_priv = rebase_priv
        self.dry_run = dry_run
        self.variant = BuildVariant(variant.lower())
        self.skip_rpms = skip_rpms
        self.skip_plashet_checks = skip_plashet_checks
        if rebuild_before is not None:
            if rebuild_before.tzinfo is None:
                rebuild_before = rebuild_before.replace(tzinfo=timezone.utc)
            rebuild_before = rebuild_before.astimezone(timezone.utc)
        self.rebuild_before = rebuild_before

        # Ensure runtime.variant matches (should already be set by the command function)
        # This is kept for backward compatibility in case ConfigScanSources is instantiated directly
        self.runtime.variant = self.variant

        # Only load RPM metadata for OCP variant (OKD doesn't check RPM changes)
        # Also skip RPMs if --skip-rpms flag is set
        if self.variant != BuildVariant.OKD and not self.skip_rpms:
            self.all_rpm_metas = set(runtime.rpm_metas())
        else:
            self.all_rpm_metas = set()

        self.all_image_metas = set(
            filter(
                lambda meta: self._is_image_enabled_for_scan(meta),
                runtime.image_metas(),
            )
        )
        self.all_metas = self.all_rpm_metas.union(self.all_image_metas)

        self.changing_image_names = set()
        self.assessment_reason = dict()  # maps metadata qualified_key => message describing change
        self.assessment_code = dict()  # maps metadata qualified_key => RebuildHintCode
        self.issues = list()  # tracks issues that arose during the scan, which did not interrupt the job
        self.overlay_pins_changed = False

        self.package_rpm_finder = PackageRpmFinder(runtime)
        self.latest_image_build_records_map: Dict[str, KonfluxBuildRecord] = {}
        self.latest_rpm_build_records_map: Dict[str, Dict[str, KonfluxBuildRecord]] = {}
        self.image_tree = {}
        self.changing_rpm_names = set()
        self.rhcos_status = []
        self.current_task_bundles: Dict[str, str] = {}

    def _is_okd_enabled(self, image_meta: ImageMetadata) -> bool:
        """
        Check if an image has OKD mode enabled.

        Arg(s):
            image_meta (ImageMetadata): The image metadata.
        Return Value(s):
            bool: True if okd.mode is explicitly enabled, or if the image is
                  generally enabled (when no okd config exists).
        """

        if image_meta.config.okd is not Missing and image_meta.config.okd.mode is not Missing:
            return image_meta.config.okd.mode == 'enabled'
        return image_meta.enabled

    def _is_image_enabled(self, image_meta: ImageMetadata) -> bool:
        """
        Check if an image should be processed (not disabled).

        For OKD variant:
        - Image is enabled if generally enabled OR has okd.mode: enabled
        - Image must have for_payload: true OR base_only: true
          (base_only images are required by the OKD build pipeline as parent dependencies)

        For OCP variant:
        - Image must be generally enabled (mode != 'disabled')
        - OKD-only images (mode: disabled with okd.mode: enabled) are NOT included

        Arg(s):
            image_meta (ImageMetadata): The image metadata.
        Return Value(s):
            bool: True if image should be processed, False otherwise.
        """
        if self.variant == BuildVariant.OKD:
            # For OKD, image is enabled if generally enabled OR has okd.mode: enabled
            if not self._is_okd_enabled(image_meta):
                return False
            # For OKD, include payload images AND base_only images (dependency chain)
            for_payload = image_meta.config.for_payload
            if for_payload is Missing:
                for_payload = False
            base_only = image_meta.config.base_only
            if base_only is Missing:
                base_only = False
            return for_payload or base_only
        else:
            # For OCP, only process generally enabled images (not OKD-only images)
            return image_meta.enabled

    def _is_image_enabled_for_scan(self, image_meta: ImageMetadata) -> bool:
        """
        Determine if an image should be included in scan-sources.

        An image is included if:
        - It's enabled (generally enabled OR okd.mode: enabled), OR
        - load_disabled is set (includes all images even if disabled)

        For OKD variant, _is_image_enabled already handles the payload/base_only filter,
        so no additional filtering is needed here.

        This ensures OKD-only images (mode: disabled, okd.mode: enabled) are scanned
        so they can be built for OKD when they change.

        Arg(s):
            image_meta (ImageMetadata): The image metadata.
        Return Value(s):
            bool: True if image should be included, False otherwise.
        """
        if self._is_image_enabled(image_meta):
            return True

        # Include if disabled but load_disabled is set
        if image_meta.mode == 'disabled' and self.runtime.load_disabled:
            return True

        return False

    def _get_image_el_target(self, image_meta: ImageMetadata) -> str:
        """
        Get the el_target for an image based on its distgit branch.

        For OKD variant, ALL images use the same el_target based on runtime.branch
        because they all build from the same base image (e.g., all OKD 5.0 use scos10).

        Arg(s):
            image_meta (ImageMetadata): The image metadata.
        Return Value(s):
            str: The el_target (e.g., 'el9', 'scos10') extracted from the distgit branch.
        """
        try:
            # For OKD, all images use the global runtime branch (they all build from same base)
            # For OCP, use each image's individual branch
            if self.variant == BuildVariant.OKD:
                # Extract el version from runtime.branch (e.g., "rhaos-5.0-rhel-10" -> 10)
                target_match = re.match(r'.*-rhel-(\d+)(?:-|$)', str(self.runtime.branch))
                if not target_match:
                    raise IOError(f'Unable to determine rhel version from runtime branch: {self.runtime.branch}')
                el_version = int(target_match.group(1))
            else:
                el_version = image_meta.branch_el_target()

            # For OKD, use 'scos' prefix (Stream CentOS). For OCP, use 'el' prefix.
            # This matches the logic in rebaser.py:_get_el_target_string()
            prefix = 'scos' if self.variant == BuildVariant.OKD else 'el'
            return f'{prefix}{el_version}'
        except Exception as e:
            self.logger.warning(
                'Unable to determine el_target for %s: %s. Querying without el_target filter.',
                image_meta.distgit_key,
                e,
            )
            return None

    @start_as_current_span_async(TRACER, "scan-sources-konflux.run", record_resources=True)
    async def run(self):
        span = trace.get_current_span()
        span.set_attribute("group", getattr(self.runtime, 'group', ''))
        span.set_attribute("assembly", getattr(self.runtime, 'assembly', ''))
        span.set_attribute("skip_rpms", self.skip_rpms)
        span.set_attribute("skip_plashet_checks", self.skip_plashet_checks)
        if self.skip_plashet_checks:
            self.logger.info('Skipping image and RHCOS RPM freshness checks that read plashets')
        span.set_attribute("rebase_priv", self.rebase_priv)
        span.set_attribute("variant", str(self.variant))

        # Try to rebase into openshift-priv to reduce upstream merge -> downstream build time
        if self.runtime.assembly_type is AssemblyTypes.OVERLAY:
            plan = self.runtime.overlay_plan
            await plan.prepare(skip_rpms=self.skip_rpms)
            for meta in self.runtime.image_metas():
                if await plan.image_pin_changes_basis(meta):
                    self.overlay_pins_changed = True
                    break

        public_source = get_overlay_assembly_config(self.runtime.group, self.runtime.group_config).public_source_enabled
        if self.rebase_priv and self.runtime.assembly_type is not AssemblyTypes.OVERLAY and not public_source:
            if self.runtime.group.startswith("openshift-"):
                # For OCP groups, only rebase when the version uses the Konflux imagestream override
                # (i.e. versions that have fully migrated to Konflux, >= 4.12). Older OCP versions
                # should not be rebased here.
                major, minor = self.runtime.get_major_minor_fields()
                version = f'{major}.{minor}'
                if not uses_konflux_imagestream_override(version):
                    self.logger.warning(
                        'Konflux scan-sources is not allowed to rebase into openshift-priv for version %s', version
                    )
                else:
                    self.rebase_into_priv()
            else:
                # Non-OCP groups (layered products like oc-mirror-2.0, logging-6.6, etc.) always
                # build via Konflux, so the imagestream override version check does not apply.
                self.rebase_into_priv()

        # Skip RPM-related operations for OKD variant or when --skip-rpms is set
        if self.variant != BuildVariant.OKD and not self.skip_rpms:
            # Gather latest builds for ART-managed RPMs
            await self.find_latest_rpms_builds()
            # Find RPMs built by ART that need to be rebuilt
            await self.check_changing_rpms()

        # Get current task bundle SHAs from GitHub (needed for image task bundle checks)
        self.current_task_bundles = await self.get_current_task_bundle_shas()

        # Build an image dependency tree to scan across levels of inheritance. This should save us some time,
        # as when an image is found in need for a rebuild, we can also mark its children or operators without checking
        self.image_tree = self.generate_dependency_tree(self.runtime.image_tree)
        image_count = sum(len(v) for v in self.image_tree.values())
        span.set_attribute("image_count", image_count)
        span.set_attribute("tree_depth", len(self.image_tree))
        for level in sorted(self.image_tree.keys()):
            await self.scan_images(self.image_tree[level])

        # Check RHCOS status if the kubeconfig is provided and group is openshift-*
        if self.ci_kubeconfig and self.runtime.group.startswith("openshift-") and self.variant != BuildVariant.OKD:
            await self.detect_rhcos_status()

        # Print the output report
        self.generate_report()

    def _try_reconciliation(
        self, metadata: Metadata, repo_name: str, pub_branch_name: str, priv_branch_name: str, priv_url: str = ""
    ):
        reconciled = False
        git_auth_env = get_github_git_auth_env(url=priv_url or None)

        # Attempt a fast-forward merge
        rc, _, _ = exectools.cmd_gather(
            cmd=['git', 'pull', '--ff-only', 'public_upstream', pub_branch_name], set_env=git_auth_env
        )
        if not rc:
            # fast-forward succeeded, will push to openshift-priv
            self.logger.info('Fast-forwarded %s from public_upstream/%s', metadata.name, pub_branch_name)
            reconciled = True

        else:
            # fast-forward failed, trying a merge commit
            rc, _, _ = exectools.cmd_gather(
                cmd=[
                    'git',
                    'merge',
                    f'public_upstream/{pub_branch_name}',
                    '-m',
                    f'Reconciled {repo_name} with public upstream',
                ],
                log_stderr=True,
                log_stdout=True,
            )
            if not rc:
                # merge succeeded, will push to openshift-priv
                reconciled = True
                self.logger.info('Merged public_upstream/%s into %s', priv_branch_name, metadata.name)

        if not reconciled:
            # Could not rebase from public upstream: need manual reconciliation. Log a warning and return
            self.logger.warning(
                'failed rebasing %s from public upstream: will need manual reconciliation', metadata.name
            )
            self.issues.append(
                {'name': metadata.distgit_key, 'issue': 'Could not rebase into -priv as it needs manual reconciliation'}
            )
            return

        if self.dry_run:
            self.logger.info('Would have tried reconciliation for %s/%s', repo_name, priv_branch_name)
            return

        # Push to openshift-priv using the PAT token instead of the GitHub App token,
        # because the App does not have permission to push to protected branches (GH006)
        git_pat_env = get_github_git_pat_env()
        if not git_pat_env:
            raise RuntimeError(
                f'GITHUB_TOKEN (PAT) is not set; cannot push to protected branch {priv_branch_name} '
                f'on openshift-priv for {metadata.name}. The GitHub App token lacks permission to '
                f'bypass branch protection (GH006).'
            )
        try:
            exectools.cmd_assert(cmd=['git', 'push', 'origin', priv_branch_name], retries=3, set_env=git_pat_env)
            self.logger.info('Successfully reconciled %s with public upstream', metadata.name)

        except ChildProcessError as exc:
            # Failed pushing to openshift-priv (exc.args[0] is cmd_assert message with git stderr)
            detail = exc.args[0] if exc.args else exc
            self.logger.warning('failed pushing to openshift-priv for %s: %s', metadata.name, detail)
            self.issues.append({'name': metadata.distgit_key, 'issue': 'Failed pushing to openshift-priv'})

    def _do_shas_match(self, public_url, pub_branch_name, priv_url, priv_branch_name) -> bool:
        """
        Use GitHub API to check commit SHAs on private and public upstream for a given branch.
        Return True if they match, False otherwise
        """

        try:
            # Check public commit ID
            pub_auth_env = get_github_git_auth_env(url=public_url)
            out, _ = exectools.cmd_assert(
                ['git', 'ls-remote', public_url, pub_branch_name], retries=5, on_retry='sleep 5', set_env=pub_auth_env
            )
            pub_commit = out.strip().split()[0]

            # Check private commit ID
            priv_auth_env = get_github_git_auth_env(url=priv_url)
            out, _ = exectools.cmd_assert(
                ['git', 'ls-remote', priv_url, priv_branch_name], retries=5, on_retry='sleep 5', set_env=priv_auth_env
            )
            priv_commit = out.strip().split()[0]

        except ChildProcessError:
            self.logger.warning('Could not fetch latest commit SHAs from %s: skipping rebase', public_url)
            return True

        if pub_commit == priv_commit:
            self.logger.info('Latest commits match on public and priv upstreams for %s', public_url)
            return True

        self.logger.info(
            'Latest commits do not match on public and priv upstreams for %s: public SHA = %s, private SHA = %s',
            public_url,
            pub_commit,
            priv_commit,
        )
        return False

    def _is_pub_ancestor_of_priv(self, path: str, pub_branch_name: str, priv_branch_name: str, repo_name: str) -> bool:
        """
        If a reconciliation already happened, private upstream might have a merge commit thus be a descendant
        of the public upstream. In this case, we don't need to rebase public into priv

        Use merge-base --is-ancestor to determine if public upstream is an ancestor of the private one
        """

        with Dir(path):
            # Check if the first <commit> is an ancestor of the second <commit>,
            # and exit with status 0 if true, or with status 1 if not.
            # Errors are signaled by a non-zero status that is not 1.
            rc, _, _ = exectools.cmd_gather(
                [
                    'git',
                    'merge-base',
                    '--is-ancestor',
                    f'public_upstream/{pub_branch_name}',
                    f'origin/{priv_branch_name}',
                ]
            )
        if rc == 1:
            self.logger.info('Public upstream is ahead of private for %s: will need to rebase', repo_name)
            return False
        if rc == 0:
            self.logger.info('Private upstream is ahead of public for %s: no need to rebase', repo_name)
            return True
        raise IOError(f'Could not determine ancestry between public and private upstreams for {repo_name}')

    @TRACER.start_as_current_span("scan-sources-konflux.rebase-into-priv")
    def rebase_into_priv(self):
        span = trace.get_current_span()
        span.set_attribute("group", getattr(self.runtime, 'group', ''))
        span.set_attribute("dry_run", self.dry_run)

        if self.dry_run:
            self.logger.info('Would have rebased into openshift-priv')
            return

        self.logger.info('Rebasing public upstream contents into openshift-priv')
        upstream_mappings = exectools.parallel_exec(
            lambda meta, _: (
                meta,
                SourceResolver.get_public_upstream(
                    meta.config.content.source.git.url, self.runtime.group_config.public_upstreams
                ),
            ),
            self.all_metas,
            n_threads=20,
        ).get()

        span.set_attribute("component_count", len(upstream_mappings))

        def _rebase_into_priv(metadata, public_upstream):
            # Skip rebase for disabled components
            if metadata.meta_type == 'image':
                # For images: use OKD-aware enabled check
                if not self._is_image_enabled(metadata):
                    self.logger.warning('%s is disabled: skipping rebase', metadata.name)
                    return
            elif not metadata.enabled:
                # For RPMs, use standard enabled check
                self.logger.warning('%s is disabled: skipping rebase', metadata.name)
                return

            if metadata.config.content is Missing:
                self.logger.warning(
                    '%s %s is a distgit-only component: skipping openshift-priv rebase',
                    metadata.meta_type,
                    metadata.name,
                )
                return

            public_url, public_branch_name, has_public_upstream = public_upstream

            # If no public upstream exists, skip the rebase
            if not has_public_upstream:
                self.logger.warning(
                    '%s %s does not have a public upstream: skipping openshift-priv rebase',
                    metadata.meta_type,
                    metadata.name,
                )
                return

            priv_url = artcommonlib.util.ensure_github_https_url(metadata.config.content.source.git.url)
            priv_branch_name = metadata.config.content.source.git.branch.target

            # If a git commit hash was declared as the upstream source, skip the rebase
            try:
                _ = int(priv_branch_name, 16)
                # target branch is a sha: skip rebase for this component
                self.logger.warning('Target branch for %s is a SHA: skipping rebase', metadata.name)
                return

            except ValueError:
                # target branch is a normal branch name
                pass

            # If no public_upstreams field exists, public_branch_name will be None
            public_branch_name = public_branch_name or priv_branch_name

            if priv_url == public_url:
                # Upstream repo does not have a public counterpart: no need to rebase
                self.logger.warning(
                    '%s %s does not have a public upstream: skipping openshift-priv rebase',
                    metadata.meta_type,
                    metadata.name,
                )
                return

            # First, quick check: if SHAs match across remotes, repo is synced and we can avoid cloning it
            _, public_org, public_repo_name = artcommonlib.util.split_git_url(public_url)
            _, priv_org, priv_repo_name = artcommonlib.util.split_git_url(priv_url)

            if self._do_shas_match(public_url, public_branch_name, priv_url, priv_branch_name):
                # If they match, do nothing
                return

            # If they don't, clone source repo
            path = self.runtime.source_resolver.resolve_source(metadata).source_path

            # SHAs might differ because of previous rebase; let's check the actual content across upstreams
            if self._is_pub_ancestor_of_priv(path, public_branch_name, priv_branch_name, priv_repo_name):
                # Private upstream is ahead of public: no need to rebase
                return

            with Dir(path):
                self._try_reconciliation(
                    metadata, priv_repo_name, public_branch_name, priv_branch_name, priv_url=priv_url
                )

        failed = []
        for metadata, public_upstream in upstream_mappings:
            try:
                _rebase_into_priv(metadata, public_upstream)
            except Exception as e:
                self.logger.exception('Failed rebasing %s into openshift-priv', metadata.distgit_key)
                self.issues.append({'name': metadata.distgit_key, 'issue': f'Failed rebasing into -priv: {e}'})
                failed.append(metadata.distgit_key)
        if failed:
            span.set_status(StatusCode.ERROR, f"Failed rebasing {len(failed)} component(s) into -priv")
            span.set_attribute("failed_components", ", ".join(failed))

    def generate_dependency_tree(self, tree, level=1, levels_dict=None):
        if not levels_dict:
            levels_dict = {}

        for key, value in tree.items():
            if level not in levels_dict:
                levels_dict[level] = []
            levels_dict[level].append(key)

            self.generate_dependency_tree(value, level + 1, levels_dict)

        return levels_dict

    @start_as_current_span_async(TRACER, "scan-sources-konflux.find-latest-rpms-builds")
    async def find_latest_rpms_builds(self):
        """
        The RPM build map stores latest builds for all RPM targets:
        {
            'openshift-clients': {
                'el8': <KonfluxBuildRecord>,
                'el9': <KonfluxBuildRecord>
            },
            'microshift': {
                'el9': <KonfluxBuildRecord>
            }
        }
        """
        span = trace.get_current_span()
        span.set_attribute("group", getattr(self.runtime, "group", ""))

        self.logger.info('Gathering latest RPM build records information...')

        async def _find_target_build(rpm_meta, el_target):
            rpm_name = rpm_meta.rpm_name
            build_record = await rpm_meta.get_latest_build(
                el_target=el_target, engine=Engine.BREW.value, exclude_large_columns=True
            )
            if not self.latest_rpm_build_records_map.get(rpm_name):
                self.latest_rpm_build_records_map[rpm_name] = {}
            self.latest_rpm_build_records_map[rpm_name][el_target] = build_record

        tasks = []
        for rpm in self.all_rpm_metas:
            tasks.extend([_find_target_build(rpm, f'el{target}') for target in rpm.determine_rhel_targets()])
        span.set_attribute("rpm_task_count", len(tasks))
        await asyncio.gather(*tasks)

    async def find_latest_image_builds(self, image_names: List[str]):
        self.logger.info('Gathering latest image build records information...')
        # For OCP, need installed_packages column for RPM analysis in scan_rpm_changes
        # For OKD, exclude large columns to reduce BigQuery cost (OKD doesn't check RPM changes)
        exclude_large_columns = self.variant == BuildVariant.OKD

        # Build list of tasks with proper el_target filtering
        # This is critical for OKD where images may have different el_targets (e.g., el9 vs el10)
        # than their upstream sources, preventing false change detection
        tasks = []
        for name in image_names:
            image_meta = self.runtime.image_map[name]
            el_target = self._get_image_el_target(image_meta)
            tasks.append(
                image_meta.get_latest_build(
                    engine=Engine.KONFLUX.value,
                    exclude_large_columns=exclude_large_columns,
                    el_target=el_target,
                )
            )

        latest_image_builds = await asyncio.gather(*tasks)
        self.latest_image_build_records_map.update((zip(image_names, latest_image_builds)))

    @start_as_current_span_async(TRACER, "scan-sources-konflux.scan-images", record_resources=True)
    async def scan_images(self, image_names: List[str]):
        span = trace.get_current_span()

        # Filter to only enabled images (variant-aware filtering is handled by _is_image_enabled)
        image_names = filter(lambda name: self._is_image_enabled(self.runtime.image_map[name]), image_names)

        # Do not scan images that have already been requested for rebuild
        image_names = list(filter(lambda name: name not in self.changing_image_names, image_names))
        if not image_names:
            span.set_attribute("image_count", 0)
            span.set_attribute("skipped", True)
            return

        span.set_attribute("image_count", len(image_names))
        span.set_attribute("concurrency_limit", SCAN_SOURCES_CONCURRENCY_LIMIT)

        # Store latest build records in a map, to reduce DB queries and execution time
        await self.find_latest_image_builds(image_names)

        # Scan images for changes, limiting concurrency to avoid OOM on buildvm
        scanning_image_metas = [self.runtime.image_map[image_name] for image_name in image_names]
        semaphore = asyncio.Semaphore(SCAN_SOURCES_CONCURRENCY_LIMIT)

        async def _bounded_scan(meta):
            async with semaphore:
                return await self.scan_image(meta)

        await asyncio.gather(*[_bounded_scan(image_meta) for image_meta in scanning_image_metas])

    @staticmethod
    def skip_check_if_changing(coro):
        """
        Do not scan images that have already been marked for rebuild
        """

        @wraps(coro)
        async def inner(self, image_meta: ImageMetadata, *args, **kwargs):
            if image_meta.distgit_key not in self.changing_image_names:
                return await coro(self, image_meta, *args, **kwargs)
            else:
                self.logger.info('%s already marked as changed, skipping %s()', image_meta.distgit_key, coro.__name__)

        return inner

    @skip_check_if_changing
    @start_as_current_span_async(TRACER, "scan-sources-konflux.scan-image")
    async def scan_image(self, image_meta: ImageMetadata):
        span = trace.get_current_span()
        span.set_attribute("distgit_key", image_meta.distgit_key)
        span.set_attribute("image_name", getattr(image_meta, 'name', image_meta.distgit_key))
        stage = 'initialization'
        try:
            self.logger.info(f'Scanning {image_meta.distgit_key} for changes')
            if self.runtime.assembly_type is AssemblyTypes.OVERLAY:
                if self.runtime.overlay_plan.explicit_pin(image_meta):
                    return
                if not await exectools.to_thread(self.runtime.overlay_plan.owner, image_meta):
                    return
                await exectools.to_thread(self.runtime.overlay_plan.configure_source, image_meta)
            if image_meta.config.konflux is not Missing:
                image_meta.config = Model(
                    deep_merge(image_meta.config.primitive(), image_meta.config.konflux.primitive())
                )

            # Check if the component has ever been built
            latest_build_record = self.latest_image_build_records_map.get(image_meta.distgit_key, None)
            if not latest_build_record:
                self.add_image_meta_change(
                    image_meta,
                    RebuildHint(
                        code=RebuildHintCode.NO_LATEST_BUILD,
                        reason=f'Component {image_meta.distgit_key} has no latest build '
                        f'for assembly {self.runtime.assembly}',
                    ),
                )
                return

            if self.runtime.assembly_type is AssemblyTypes.OVERLAY:
                if await self.runtime.overlay_plan.parent_build_changed(image_meta, latest_build_record):
                    self.add_image_meta_change(
                        image_meta,
                        RebuildHint(RebuildHintCode.ANCESTOR_CHANGING, 'Selected overlay parent build changed'),
                    )
                    return
                pins = self.runtime.overlay_plan.effective_pins.get(image_meta.distgit_key, {})
                if not set(pins.values()).issubset(set(latest_build_record.installed_packages)):
                    try:
                        previous_digest = await self.fetch_config_digest(latest_build_record)
                    except Exception:
                        self.logger.warning(
                            'Unable to read previous overlay config digest; requesting rebuild', exc_info=True
                        )
                        self.add_image_meta_change(
                            image_meta,
                            RebuildHint(RebuildHintCode.CONFIG_CHANGE, 'Previous overlay config digest unavailable'),
                        )
                        return
                    current_digest = image_meta.calculate_config_digest(self.runtime.group_config, self.runtime.streams)
                    if previous_digest.strip() == current_digest.strip():
                        await self.scan_for_upstream_changes(image_meta)
                        await self.scan_dependency_changes(image_meta)
                        if image_meta.distgit_key in self.changing_image_names:
                            return
                        self.issues.append(
                            {
                                'name': image_meta.distgit_key,
                                'issue': 'The existing overlay build did not install its unchanged RPM pins; manual correction is required',
                            }
                        )
                        return
                    self.add_image_meta_change(
                        image_meta, RebuildHint(RebuildHintCode.CONFIG_CHANGE, 'Effective overlay RPM pins changed')
                    )
                    return

            # Check if there has been a config change since last build
            stage = 'config digest checks'
            await self.scan_for_config_changes(image_meta)

            # Check if there's already a build from upstream latest commit
            stage = 'upstream commit checks'
            await self.scan_for_upstream_changes(image_meta)

            # A new source or config must not wait on an older cutoff rebuild failure.
            stage = 'build cutoff checks'
            if await self.scan_build_cutoff_changes(image_meta):
                return

            # Check for dependency changes
            stage = 'dependency checks'
            await self.scan_dependency_changes(image_meta)

            # Check for changes in builders
            stage = 'builder checks'
            await self.scan_builders_changes(image_meta)

            # Check for external image reference changes (floating tags) - layered products only
            stage = 'external image checks'
            await self.scan_external_image_changes(image_meta)

            # Check for changes in image arches
            stage = 'arch checks'
            await self.scan_arch_changes(image_meta)

            # For OCP variant, perform additional checks that don't apply to OKD
            if self.variant != BuildVariant.OKD:
                # Check for changes in the network mode (skip for OKD - it always uses open network)
                stage = 'network mode checks'
                await self.scan_network_mode_changes(image_meta)
                if not self.skip_plashet_checks:
                    stage = 'rpm checks'
                    await self.scan_rpm_changes(image_meta)
                # Check for changes in extra packages using Brew tagging events.
                stage = 'extra package checks'
                await self.scan_extra_packages(image_meta)
                # Check for outdated task bundles
                stage = 'task bundle checks'
                await self.scan_task_bundle_changes(image_meta)

        except Exception as e:
            self.logger.exception('Failed scanning image %s during %s', image_meta.distgit_key, stage)
            self.issues.append({'name': image_meta.distgit_key, 'issue': f'Failed scanning image during {stage}: {e}'})
            span.set_attribute("failed_stage", stage)
            span.set_status(StatusCode.ERROR, f"Failed during {stage}: {str(e)[:500]}")
        finally:
            changed = image_meta.distgit_key in self.changing_image_names
            span.set_attribute("changed", changed)

    def get_build_cutoff_hint(self, build_record: KonfluxBuildRecord) -> Optional[RebuildHint]:
        """Invalidate successful builds started before the configured UTC cutoff."""
        if self.rebuild_before is None:
            return None

        start_time = build_record.start_time
        if start_time is None:
            reason = (
                f'Build {build_record.nvr} has no start time; '
                f'cannot verify it meets rebuild cutoff {self.rebuild_before.isoformat()}'
            )
        else:
            if start_time.tzinfo is None:
                start_time = start_time.replace(tzinfo=timezone.utc)
            if start_time >= self.rebuild_before:
                return None
            reason = (
                f'Build {build_record.nvr} started at {start_time.isoformat()}, '
                f'before rebuild cutoff {self.rebuild_before.isoformat()}'
            )
        return RebuildHint(RebuildHintCode.BUILD_BEFORE_CUTOFF, reason)

    @skip_check_if_changing
    async def scan_build_cutoff_changes(self, image_meta: ImageMetadata) -> bool:
        """Return whether the cutoff handled this image, including retry backoff."""
        build_record = self.latest_image_build_records_map[image_meta.distgit_key]
        rebuild_hint = self.get_build_cutoff_hint(build_record)
        if rebuild_hint is None:
            return False

        if image_meta.config['is']:
            issue = (
                f'{rebuild_hint.reason}. Image is pinned to {build_record.nvr}; '
                'update or remove the is pin to satisfy the cutoff. Automatic cutoff rebuild skipped.'
            )
            self.logger.warning('%s: %s', image_meta.distgit_key, issue)
            self.issues.append({'name': image_meta.distgit_key, 'issue': issue, 'blocking': False})
            return False

        rebuild_interval = self.runtime.group_config.scan_freshness.threshold_hours or DEFAULT_THRESHOLD_HOURS
        # Fetch the latest attempt so granular failure outcomes also enforce backoff.
        failed_build_record = await image_meta.get_latest_build(
            engine=Engine.KONFLUX.value,
            outcome=None,
            el_target=self._get_image_el_target(image_meta),
            exclude_large_columns=True,
            max_window_days=(rebuild_interval // 24) + 1,
        )
        if (
            failed_build_record
            and failed_build_record.outcome.is_failure()
            and (build_record.start_time is None or failed_build_record.start_time > build_record.start_time)
        ):
            if failed_build_record.start_time + timedelta(hours=rebuild_interval) > datetime.now(timezone.utc):
                self.add_assessment_reason(
                    image_meta,
                    RebuildHint(
                        RebuildHintCode.DELAYING_NEXT_ATTEMPT,
                        f'Waiting at least {rebuild_interval} hours after last failed build before cutoff rebuild',
                    ),
                )
                return True

        self.add_image_meta_change(image_meta, rebuild_hint)
        return True

    def find_upstream_commit_hash(self, meta: Metadata):
        """
        Get the upstream latest commit hash using git ls-remote
        """
        if self.runtime.assembly_type is AssemblyTypes.OVERLAY:
            return self.runtime.overlay_plan.source_commit(meta)
        if get_overlay_assembly_config(self.runtime.group, self.runtime.group_config).public_source_enabled:
            self.runtime.source_resolver.configure_public_source(meta)
        source_git = meta.config.content.source.git
        if source_git is Missing:
            raise IOError(
                f'{meta.distgit_key}: content.source.git is not defined in image config '
                f'(possibly lost during Konflux config merge); cannot check upstream commits'
            )
        use_source_fallback_branch = cast(str, self.runtime.group_config.use_source_fallback_branch or "yes")
        _, upstream_commit_hash = SourceResolver.detect_remote_source_branch(
            source_git, self.runtime.stage, use_source_fallback_branch
        )
        return upstream_commit_hash

    @skip_check_if_changing
    async def scan_arch_changes(self, image_meta: ImageMetadata):
        """
        Check if all arches the image should be built for are present in latest build record
        """
        target_arches = set(image_meta.get_arches())
        build_record = self.latest_image_build_records_map[image_meta.distgit_key]
        build_arches = set(build_record.arches)

        if target_arches != build_arches:
            self.add_image_meta_change(
                image_meta,
                RebuildHint(
                    RebuildHintCode.ARCHES_CHANGE,
                    f'Arches of {build_record.nvr}: ({build_arches}) does not match target arches {target_arches}',
                ),
            )

    @skip_check_if_changing
    async def scan_network_mode_changes(self, image_meta: ImageMetadata):
        """
        Check if image conforms to the network mode derived from config

        Note that Konflux only cares about hermetic. We have an additional network mode 'internal-only' which
        will be deprecated in the future once we completely more to hermetic.
        """
        network_mode = image_meta.get_konflux_network_mode()
        self.logger.debug(f"Network mode of {image_meta.name} in config is {network_mode}")
        build_record = self.latest_image_build_records_map[image_meta.distgit_key]

        is_hermetic = build_record.hermetic
        self.logger.debug(f"Hermetic mode for {build_record.image_pullspec} is set to: {is_hermetic}")
        # Rebuild if there is a mismatch
        if (network_mode == "hermetic") != is_hermetic:
            self.add_image_meta_change(
                image_meta,
                RebuildHint(
                    code=RebuildHintCode.NETWORK_MODE_CHANGE,
                    reason=f"Latest build {build_record.image_pullspec} network mode was {'hermetic' if is_hermetic else 'open'} but {network_mode} is required",
                ),
            )

    @skip_check_if_changing
    @start_as_current_span_async(TRACER, "scan-sources-konflux.scan-upstream-changes")
    async def scan_for_upstream_changes(self, image_meta: ImageMetadata):
        """
        Determine if the current upstream source commit hash
        has a downstream build associated with it.
        """
        trace.get_current_span().set_attribute("distgit_key", image_meta.distgit_key)

        # We have no more "alias" source anywhere in ocp-build-data, and there's no such a thing as a distgit-only
        # component in Konflux; hence, assume that git is the only possible source for a component
        # TODO runtime.stage seems to be never different from False, maybe it can be pruned?
        # TODO use_source_fallback_branch isn't defined anywhere in ocp-build-data, maybe it can be pruned?

        # Scan for any build in this assembly which includes the git commit.
        upstream_commit_hash = self.find_upstream_commit_hash(image_meta)
        el_target = self._get_image_el_target(image_meta)
        upstream_commit_build_record = await image_meta.get_latest_build(
            engine=Engine.KONFLUX.value,
            extra_patterns={'commitish': upstream_commit_hash},
            exclude_large_columns=True,
            el_target=el_target,
        )

        # No build from latest upstream commit: handle accordingly
        if not upstream_commit_build_record:
            await self.handle_missing_upstream_commit_build(image_meta, upstream_commit_hash)
            return

        # Does most recent build match the one from the latest upstream commit?
        # If it doesn't, mark for rebuild
        latest_build_record = self.latest_image_build_records_map[image_meta.distgit_key]
        if latest_build_record.commitish != upstream_commit_hash:
            self.add_image_meta_change(
                image_meta,
                RebuildHint(
                    code=RebuildHintCode.UPSTREAM_COMMIT_MISMATCH,
                    reason=f'Latest build {latest_build_record.nvr} does not match upstream commit build '
                    f'{upstream_commit_build_record.nvr}; commit reverted?',
                ),
            )

    @skip_check_if_changing
    async def handle_missing_upstream_commit_build(self, image_meta: ImageMetadata, upstream_commit_hash: str):
        """
        There is no build for this upstream commit. Two options to assess:
        1. This is a new commit and needs to be built
        2. Previous attempts at building this commit have failed
        """

        # If a build fails, how long will we wait before trying again
        rebuild_interval = self.runtime.group_config.scan_freshness.threshold_hours or DEFAULT_THRESHOLD_HOURS
        now = datetime.now(timezone.utc)

        # Check whether a build attempt with this commit has failed before.
        el_target = self._get_image_el_target(image_meta)
        failed_commit_build_record = await image_meta.get_latest_build(
            extra_patterns={'commitish': upstream_commit_hash},
            outcome=None,
            exclude_large_columns=True,
            el_target=el_target,
        )

        # If not, this is a net-new upstream commit. Build it.
        if not failed_commit_build_record or not failed_commit_build_record.outcome.is_failure():
            self.add_image_meta_change(
                image_meta,
                RebuildHint(
                    code=RebuildHintCode.NEW_UPSTREAM_COMMIT,
                    reason='A new upstream commit exists and needs to be built',
                ),
            )
            return

        # Otherwise, there was a failed attempt at this upstream commit on record.
        # Make sure provide at least rebuild_interval hours between such attempts
        last_attempt_time = failed_commit_build_record.start_time

        # Latest failed attempt is older than the threshold: rebuild
        # Otherwise, delay next build attempt
        if last_attempt_time + timedelta(hours=rebuild_interval) < now:
            self.add_image_meta_change(
                image_meta,
                RebuildHint(
                    code=RebuildHintCode.LAST_BUILD_FAILED,
                    reason=f'It has been {rebuild_interval} hours since last failed build attempt',
                ),
            )

    async def fetch_config_digest(self, build_record: KonfluxBuildRecord):
        """
        Given a Konflux build record, fetches the configuration digest associated with the rebase commit
        associated with the build.
        """

        with tempfile.NamedTemporaryFile(delete=True) as temp_file:
            config_digest = temp_file.name

            _, org, _ = artcommonlib.util.split_git_url(build_record.rebase_repo_url)
            await artcommonlib.util.download_file_from_github(
                repository=build_record.rebase_repo_url,
                branch=build_record.rebase_commitish,
                path='.oit/config_digest',
                github_client=get_github_client_for_org(org),
                destination=config_digest,
            )

            # Read and return the content of the temporary file
            with open(config_digest) as f:
                return f.read()

    @skip_check_if_changing
    async def scan_for_config_changes(self, image_meta: ImageMetadata):
        try:
            latest_build_record = self.latest_image_build_records_map[image_meta.distgit_key]

            # Look at the digest that created THIS build. What is in head does not matter.
            prev_digest = await self.fetch_config_digest(latest_build_record)

            # Compute the latest config digest
            current_digest = image_meta.calculate_config_digest(self.runtime.group_config, self.runtime.streams)

            if current_digest.strip() != prev_digest.strip():
                self.logger.info(
                    '%s config_digest %s is differing from %s', image_meta.distgit_key, prev_digest, current_digest
                )
                # fetch latest commit message on branch for the image metadata file
                with Dir(self.runtime.data_dir):
                    path = f'images/{image_meta.config_filename}'
                    rc, commit_message, _ = exectools.cmd_gather(f'git log -1 --format=%s -- {path}', strip=True)
                    if rc != 0:
                        raise IOError(f'Unable to retrieve commit message from {self.runtime.data_dir} for {path}')

                if 'scan-sources-konflux:noop' in commit_message.lower():
                    self.logger.info('Ignoring digest change since commit message indicates noop')
                else:
                    self.logger.warning(
                        'Would have rebuild %s because of metadata config change', image_meta.distgit_key
                    )
                    self.add_image_meta_change(
                        image_meta, RebuildHint(RebuildHintCode.CONFIG_CHANGE, 'Metadata configuration change')
                    )

        except IOError:
            # IOError is raised by fetch_cgit_file() when config_digest could not be found
            self.logger.warning('config_digest not found for %s: skipping config check', image_meta.distgit_key)
            return

        except pycares.AresError as e:
            self.logger.error(e)
            raise

        except Exception as e:
            # Something else went wrong: request a build
            self.logger.info('%s config_digest cannot be retrieved: %s', image_meta.distgit_key, e)
            self.add_image_meta_change(
                image_meta, RebuildHint(RebuildHintCode.CONFIG_CHANGE, 'Unable to retrieve config_digest')
            )

    @skip_check_if_changing
    @start_as_current_span_async(TRACER, "scan-sources-konflux.scan-dependency-changes")
    async def scan_dependency_changes(self, image_meta: ImageMetadata):
        trace.get_current_span().set_attribute("distgit_key", image_meta.distgit_key)
        # Get rebase time from image latest build record
        build_record = self.latest_image_build_records_map[image_meta.distgit_key]
        rebase_time = isolate_timestamp_in_release(build_record.release)
        if not rebase_time:  # no timestamp string in NVR?
            self.logger.warning('No rebase timestamp string in %s, skipping dependency check', build_record.nvr)
            return
        rebase_time = datetime.strptime(rebase_time, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)

        # Dependencies are parent images, builders of type member, and operands.
        dependencies = image_meta.dependencies.copy()
        base_image = image_meta.config['from'].member
        if base_image:
            dependencies.add(base_image)
        for builder in image_meta.config['from'].builder:
            if builder.member:
                dependencies.add(builder.member)
        self.logger.info('Checking dependencies of %s: %s', image_meta.distgit_key, ','.join(dependencies))

        for dep_key in dependencies:
            # Is the image dependency included in doozer --images list?
            dep_meta = self.runtime.image_map.get(dep_key, None)
            if not dep_meta:
                self.logger.warning(
                    "Image %s has unknown dependency %s. Is it excluded?", image_meta.distgit_key, dep_key
                )
                continue

            # For OKD variant, apply additional filtering
            if self.variant == BuildVariant.OKD:
                # Skip dependencies that have okd_alignment.resolve_as configured
                # These get resolved to a different image (e.g., CentOS Stream) at build time
                okd_alignment = dep_meta.config.content.source.okd_alignment
                if okd_alignment.resolve_as:
                    self.logger.debug(
                        'Skipping dependency %s for OKD variant (has okd_alignment.resolve_as configured)', dep_key
                    )
                    continue

                # Skip dependencies that are not OKD-enabled
                # We only want to check dependencies that will actually be built for OKD
                if not self._is_image_enabled(dep_meta):
                    self.logger.debug('Skipping dependency %s for OKD variant (not in OKD-enabled image set)', dep_key)
                    continue

            # Is the dependency ever been built?
            dependency_build_record = self.latest_image_build_records_map.get(dep_key, None)
            if not dependency_build_record:
                self.logger.warning('Dependency %s of image %s has never been built', dep_key, image_meta.distgit_key)
                continue

            # Is the dependency build newer than the dependent's one?
            dep_rebase_time = isolate_timestamp_in_release(dependency_build_record.release)
            if not dep_rebase_time:  # no timestamp string in NVR?
                self.logger.warning(
                    'Could not determine dependency %s rebase time from release %s',
                    dep_key,
                    dependency_build_record.release,
                )
                continue

            dep_rebase_time = datetime.strptime(dep_rebase_time, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
            if dep_rebase_time > rebase_time:
                self.add_image_meta_change(
                    image_meta, RebuildHint(RebuildHintCode.DEPENDENCY_NEWER, f'Dependency {dep_key} has a newer build')
                )
                break

    @alru_cache
    async def get_builder_build_nvr(self, builder_image_name: str):
        """
        Given a builder stream definition, return a tuple of (nvr, image_created_datetime).
        The image_created_datetime is parsed from the image's config.created field and can be
        used as a fallback when the NVR cannot be found in Konflux DB or Brew.
        Returns (None, None) if the NVR cannot be constructed from image labels.
        """

        if "." in builder_image_name.split('/', 2)[0]:
            # looks like full pullspec with domain name; e.g. "registry.redhat.io/ubi8/nodejs-12:1-45"
            builder_image_url = builder_image_name
        else:
            # Assume this is a org/repo name relative to brew; e.g. "openshift/ose-base:ubi8"
            builder_image_url = self.runtime.resolve_brew_image_url(builder_image_name)

        # Find and map the builder image NVR
        # Prefer QUAY_AUTH_FILE for non-openshift groups (like OADP), otherwise use default
        # Since OADP et. al. uses other streams like https://github.com/openshift-eng/ocp-build-data/blob/oadp-1.5/streams.yml#L13
        builder_auth_file = (
            (self.runtime.registry_config or os.getenv("QUAY_AUTH_FILE"))
            if not self.runtime.group.startswith("openshift-")
            else self.runtime.registry_config
        )
        latest_builder_image_info = Model(
            await oc_image_info_for_arch_async(builder_image_url, registry_config=builder_auth_file)
        )
        builder_info_labels = latest_builder_image_info.config.config.Labels

        # Extract config.created timestamp for fallback use when Konflux DB and Brew
        # cannot find the build record (e.g. non-ART images like rhel9 stream)
        image_created = None
        config_created = latest_builder_image_info.config.created
        if config_created is not Missing and config_created:
            try:
                image_created = dateutil.parser.parse(str(config_created))
                if image_created.tzinfo is None:
                    image_created = image_created.replace(tzinfo=timezone.utc)
            except (ValueError, TypeError) as e:
                self.logger.warning('Could not parse config.created for %s: %s', builder_image_name, e)

        builder_nvr_list = [
            builder_info_labels['com.redhat.component'],
            builder_info_labels['version'],
            builder_info_labels['release'],
        ]

        if not all(builder_nvr_list):
            self.logger.warning(
                f'Builder image {builder_image_name} does not have the labels necessary to construct NVR (com.redhat.component, version, release). Available labels: {builder_info_labels}'
            )
            return None, None

        builder_image_nvr = '-'.join(builder_nvr_list)

        return builder_image_nvr, image_created

    @alru_cache
    async def get_builder_build_start_time(
        self, builder_build_nvr: str, image_created: Optional[datetime] = None
    ) -> Optional[datetime]:
        """
        Given a builder pullspec, determine the build start time.
        First check if the build is tracked inside the Konflux DB.
        If it's not, query Brew API to get the Brew build result. Querying Brew API will eventually go away.
        If neither source has the build, fall back to the image's config.created timestamp.
        """

        # Look for the build record in Konflux DB using optimized NVR lookup.
        # The cache-first approach with exponential windows handles time-based search automatically,
        # eliminating the need to extract timestamps from NVRs or specify search windows.
        build = await self.runtime.konflux_db.get_latest_build(
            nvr=builder_build_nvr,
            group='',
            exclude_large_columns=True,
        )
        if build:
            return build.start_time

        # Builder build isn't tracked inside Konflux DB: look at Brew
        with self.runtime.pooled_koji_client_session() as koji_api:
            builder_brew_build = koji_api.getBuild(builder_build_nvr)
            if builder_brew_build:
                return dateutil.parser.parse(builder_brew_build['creation_time']).replace(tzinfo=timezone.utc)

        # Neither Konflux DB nor Brew has the build record. Fall back to image config.created
        # timestamp if available (e.g. non-ART images like rhel9 stream).
        if image_created:
            self.logger.info('Using image config.created timestamp as fallback for build time of %s', builder_build_nvr)
            return image_created

        # No builder build info at all
        self.logger.warning('Could not fetch build info for %s', builder_build_nvr)

    @staticmethod
    def is_floating_builder_tag(builder_image_name: str) -> bool:
        """
        Tell whether a builder pullspec is a floating golang-builder tag, e.g.
        registry.redhat.io/openshift/golang-builder:golang-builder-v1.25-rhel9.
        Such a tag moves when the builder shipment merges, not when the builder is built.

        :param builder_image_name: builder or parent image pullspec
        :return: True for a floating golang-builder tag
        """
        return bool(FLOATING_GOLANG_BUILDER_TAG_RE.search(builder_image_name))

    @staticmethod
    def builder_stream_key(nvr: str) -> Optional[tuple]:
        """
        Identify the builder stream an NVR belongs to: component name, major.minor version and RHEL suffix.
        openshift-golang-builder-container-v1.25.3-202510011200.p0.gabc1234.el9 gives
        ('openshift-golang-builder-container', '1.25', 'el9').

        :param nvr: image NVR
        :return: (name, major.minor, el suffix), or None if the NVR cannot be parsed
        """
        try:
            parsed = parse_nvr(nvr)
        except ValueError:
            return None
        major_minor = '.'.join(parsed['version'].lstrip('v').split('.')[:2])
        _, el_suffix = split_el_suffix_in_release(parsed['release'])
        if el_suffix:
            el_suffix = re.sub(r'_\d+$', '', el_suffix)
        return parsed['name'], major_minor, el_suffix

    @classmethod
    def recorded_parent_nvrs_for_stream(cls, build_record: KonfluxBuildRecord, builder_build_nvr: str) -> Set[str]:
        """
        Return the parent NVRs recorded on a build that belong to the same builder stream as builder_build_nvr.
        Entries containing '/' are pullspecs recorded when NVR extraction failed, so they are ignored.

        :param build_record: latest build record of the consumer image
        :param builder_build_nvr: NVR the builder pullspec resolves to now
        :return: set of recorded NVRs of the same stream (empty if none was recorded)
        """
        key = cls.builder_stream_key(builder_build_nvr)
        if not key:
            return set()
        return {
            entry
            for entry in getattr(build_record, 'parent_images', None) or []
            if entry and '/' not in entry and cls.builder_stream_key(entry) == key
        }

    @skip_check_if_changing
    @start_as_current_span_async(TRACER, "scan-sources-konflux.scan-builders-changes")
    async def scan_builders_changes(self, image_meta: ImageMetadata):
        """
        Check whether non-member builder images have changed
        """
        trace.get_current_span().set_attribute("distgit_key", image_meta.distgit_key)

        build_record = self.latest_image_build_records_map[image_meta.distgit_key]
        builders = list(image_meta.config['from'].builder) or []
        builders.append(image_meta.config['from'])

        for builder in builders:
            if builder.member:
                # Member builder changes are already being propagated to descendants: skip
                continue

            if builder.stream == 'scratch':
                # 'FROM scratch' has no parent image to check for updates
                continue

            # Resolve builder build NVR
            if builder.image:
                builder_image_name = builder.image
                stream_config = None
            elif builder.stream:
                stream_config = self.runtime.resolve_stream(builder.stream)
                builder_image_name = stream_config.image
            else:
                raise IOError(f'Unable to determine builder or parent image pullspec from {builder}')
            builder_build_nvr, image_created = await self.get_builder_build_nvr(builder_image_name)

            if not builder_build_nvr:
                if builder.stream:
                    if stream_config.get('skip_nvr_check', False):
                        self.logger.info('Skipping NVR check for stream %s (skip_nvr_check is set)', builder.stream)
                        continue
                    raise IOError(f'Unable to find nvr for {builder_image_name}')
                # If it's a direct image reference, skip it (likely an external/upstream image)
                continue

            if self.is_floating_builder_tag(builder_image_name):
                # The tag moves at builder shipment time, later than the builder build start time,
                # so only the parent NVR recorded on the consumer build tells which builder it used.
                recorded_nvrs = self.recorded_parent_nvrs_for_stream(build_record, builder_build_nvr)
                if recorded_nvrs:
                    if recorded_nvrs == {builder_build_nvr}:
                        continue
                    self.logger.info(
                        '%s will be rebuilt because floating tag %s now points to %s (latest build used %s)',
                        image_meta.distgit_key,
                        builder_image_name,
                        builder_build_nvr,
                        ', '.join(sorted(recorded_nvrs)),
                    )
                    self.add_image_meta_change(
                        image_meta,
                        RebuildHint(
                            RebuildHintCode.BUILDER_CHANGING,
                            f'Floating builder tag {builder_image_name} now points to {builder_build_nvr}, '
                            f'but latest {image_meta.distgit_key} build used {", ".join(sorted(recorded_nvrs))}',
                        ),
                    )
                    return
                self.logger.info(
                    'No parent NVR recorded for %s on latest %s build; falling back to build time comparison',
                    builder_image_name,
                    image_meta.distgit_key,
                )

            # Get the builder build start time, with image_created as fallback
            builder_build_start_time = await self.get_builder_build_start_time(
                builder_build_nvr, image_created=image_created
            )
            if not builder_build_start_time:
                continue

            # If the builder build is newer, mark the image as changing
            if build_record.start_time < builder_build_start_time:
                self.logger.info(
                    '%s will be rebuilt because a builder or parent image has a newer build: %s',
                    image_meta.distgit_key,
                    builder_build_nvr,
                )
                self.add_image_meta_change(
                    image_meta,
                    RebuildHint(
                        RebuildHintCode.BUILDER_CHANGING,
                        f'A builder or parent image build {builder_build_nvr} is newer than latest '
                        f'{image_meta.distgit_key} build',
                    ),
                )
                return

    @alru_cache
    async def _fetch_art_yaml_from_rebase(self, rebase_repo_url: str, rebase_commitish: str, manifests_dir: str):
        """Fetch and parse art.yaml from an operator's rebase commit.

        Returns the parsed YAML dict, or None if the file does not exist in the repo.
        Raises on auth/network/parse errors so they surface as scan failures.
        """
        from github import UnknownObjectException

        _, org, repo_name = artcommonlib.util.split_git_url(rebase_repo_url)
        manifests_dir = manifests_dir.strip('/')
        art_yaml_path = '/'.join(part for part in (manifests_dir, 'art.yaml') if part)
        github_client = get_github_client_for_org(org)

        @retry(
            reraise=True,
            wait=wait_fixed(10),
            stop=stop_after_attempt(3),
            retry=retry_if_not_exception_type(UnknownObjectException),
        )
        def _fetch():
            repo = github_client.get_repo(f"{org}/{repo_name}")
            return repo.get_contents(art_yaml_path, ref=rebase_commitish).decoded_content

        try:
            data = await asyncio.to_thread(_fetch)
            return yaml.safe_load(data)
        except UnknownObjectException:
            return None

    async def _fetch_image_references_from_rebase(
        self, rebase_repo_url: str, rebase_commitish: str, manifests_dir: str, bundle_dir: str
    ):
        """Fetch and parse image-references from an operator's rebase commit.

        Searches multiple candidate paths (bundle_manifests_dir, manifests_dir, bundle_dir)
        matching the pattern used by _find_image_refs_path in the rebaser.
        Returns the parsed YAML dict, or None if the file is not found in any candidate path.
        Raises on auth/network/parse errors so they surface as scan failures.
        """
        from github import UnknownObjectException

        _, org, repo_name = artcommonlib.util.split_git_url(rebase_repo_url)
        github_client = get_github_client_for_org(org)
        manifests_dir = manifests_dir.strip('/')
        bundle_dir = bundle_dir.strip('/')
        bundle_manifests_dir = '/'.join(part for part in (manifests_dir, bundle_dir) if part)
        candidate_paths = [
            '/'.join(part for part in (bundle_manifests_dir, 'image-references') if part),
            '/'.join(part for part in (manifests_dir, 'image-references') if part),
            '/'.join(part for part in (bundle_dir, 'image-references') if part),
        ]
        candidate_paths = list(dict.fromkeys(candidate_paths))

        repo = github_client.get_repo(f"{org}/{repo_name}")

        for ref_path in candidate_paths:

            @retry(
                reraise=True,
                wait=wait_fixed(10),
                stop=stop_after_attempt(3),
                retry=retry_if_not_exception_type(UnknownObjectException),
            )
            def _fetch(path=ref_path):
                return repo.get_contents(path, ref=rebase_commitish).decoded_content

            try:
                data = await asyncio.to_thread(_fetch)
                return yaml.safe_load(data)
            except UnknownObjectException:
                continue
        return None

    @skip_check_if_changing
    async def scan_external_image_changes(self, image_meta: ImageMetadata):
        """Check if external image floating tags have drifted since the last operator build.

        Only applicable to layered products (non-OCP). For operators that define
        external-images in their art.yaml, resolves the current digest of each
        floating tag and compares it to the digest pinned in the last rebase commit.
        """
        if self.runtime.product == "ocp":
            return

        if not image_meta.is_olm_operator:
            return

        build_record = self.latest_image_build_records_map.get(image_meta.distgit_key)
        if not build_record or not build_record.rebase_repo_url or not build_record.rebase_commitish:
            return

        csv_config = image_meta.config.get('update-csv', None)
        if not csv_config:
            return

        manifests_dir = csv_config.get('manifests-dir', 'manifests')
        art_yaml_data = await self._fetch_art_yaml_from_rebase(
            build_record.rebase_repo_url, build_record.rebase_commitish, manifests_dir
        )
        if not art_yaml_data:
            return

        external_images = art_yaml_data.get('external-images', [])
        if not external_images:
            return

        # Filter to only entries with tag-based replace fields (not already digests)
        tag_based_externals = []
        for ext_img in external_images:
            replace_ref = ext_img.get('replace', '')
            if not replace_ref or '@' in replace_ref:
                continue
            tag_based_externals.append(ext_img)

        if not tag_based_externals:
            return

        # Fetch image-references from the rebase commit to get pinned digests
        gvars = self.runtime.group_config.vars
        bundle_dir = csv_config.get('bundle-dir', f'{gvars["MAJOR"]}.{gvars["MINOR"]}')
        ref_data = await self._fetch_image_references_from_rebase(
            build_record.rebase_repo_url, build_record.rebase_commitish, manifests_dir, bundle_dir
        )
        if not ref_data:
            self.logger.warning(
                '%s: could not fetch image-references from rebase commit, skipping external image check',
                image_meta.distgit_key,
            )
            return

        # Build a map of image name -> pinned pullspec from image-references
        pinned_pullspecs: Dict[str, str] = {}
        for tag in ref_data.get('spec', {}).get('tags', []):
            tag_name = tag.get('name', '')
            pullspec = tag.get('from', {}).get('name', '')
            if tag_name and pullspec:
                pinned_pullspecs[tag_name] = pullspec

        # Resolve current digests for all external images concurrently
        registry_auth = self.runtime.registry_config or os.getenv("QUAY_AUTH_FILE")

        async def resolve_current_digest(replace_ref: str) -> Optional[str]:
            try:
                image_info = await oc_image_info_for_arch_async(replace_ref, registry_config=registry_auth)
                return image_info.get('listDigest') or image_info.get('digest')
            except Exception as e:
                self.logger.warning('Failed to resolve current digest for %s: %s', replace_ref, e)
                return None

        resolve_tasks = [resolve_current_digest(ext['replace']) for ext in tag_based_externals]
        current_digests = await asyncio.gather(*resolve_tasks)

        # Compare current digests to pinned digests
        for ext_img, current_digest in zip(tag_based_externals, current_digests):
            if not current_digest:
                continue

            name = ext_img.get('name', '')
            pinned = pinned_pullspecs.get(name, '')
            if not pinned:
                continue

            # Extract digest from pinned pullspec (format: registry/path@sha256:...)
            if '@' in pinned:
                pinned_digest = pinned.split('@', 1)[1]
            else:
                # Pinned pullspec doesn't have a digest -- possibly not yet resolved
                continue

            if current_digest != pinned_digest:
                self.logger.info(
                    '%s: external image %s (%s) has a new digest: pinned=%s current=%s',
                    image_meta.distgit_key,
                    name,
                    ext_img.get('replace'),
                    pinned_digest,
                    current_digest,
                )
                self.add_image_meta_change(
                    image_meta,
                    RebuildHint(
                        RebuildHintCode.EXTERNAL_IMAGE_CHANGE,
                        f'External image {name} ({ext_img.get("replace")}) has a newer digest',
                    ),
                )
                return

    @skip_check_if_changing
    @start_as_current_span_async(TRACER, "scan-sources-konflux.scan-rpm-changes")
    async def scan_rpm_changes(self, image_meta: ImageMetadata):
        trace.get_current_span().set_attribute("distgit_key", image_meta.distgit_key)
        # Check if the build used any of the ART built rpms that are changing
        build_record = self.latest_image_build_records_map[image_meta.distgit_key]
        for rpm in self.changing_rpm_names:
            if rpm in {parse_nvr(package)['name']: package for package in build_record.installed_packages}:
                self.add_image_meta_change(
                    image_meta,
                    RebuildHint(RebuildHintCode.PACKAGE_CHANGE, f'Image includes {rpm} which is also about to change'),
                )
                return

        # Check for changes in non-ART RPMs
        build_record_inspector = KonfluxBuildRecordInspector(self.runtime, build_record)
        non_latest_rpms = await build_record_inspector.find_non_latest_rpms(self.package_rpm_finder)
        non_latest_rpms = self._filter_arch_inconsistent_rpm_updates(build_record, non_latest_rpms)

        if non_latest_rpms:
            non_latest_rpms = await self._filter_parent_inherited_rpms(image_meta, non_latest_rpms)

        rebuild_hints = [
            f"Outdated RPM {installed_rpm} installed in {build_record.nvr} ({arch}) when {latest_rpm} was available in repo {repo}"
            for arch, non_latest in non_latest_rpms.items()
            for installed_rpm, latest_rpm, repo in non_latest
        ]
        if rebuild_hints:
            self.add_image_meta_change(
                image_meta, RebuildHint(RebuildHintCode.PACKAGE_CHANGE, ";\n".join(rebuild_hints))
            )
        else:
            self.logger.info('No package changes detected for %s', build_record.nvr)

    def _filter_arch_inconsistent_rpm_updates(
        self,
        build_record: KonfluxBuildRecord,
        non_latest_rpms: Dict[str, List[tuple[str, str, str]]],
    ) -> Dict[str, List[tuple[str, str, str]]]:
        """
        Keep RPM updates that are safe to apply to every architecture in an image.

        An update that is available only on some architectures, or that resolves to
        different versions across architectures, can create a Conforma violation in
        the resulting multi-arch image. Such updates are ignored by scan-sources.

        Arg(s):
            build_record (KonfluxBuildRecord): Latest multi-architecture image build.
            non_latest_rpms (Dict[str, List[tuple[str, str, str]]]): Outdated RPMs
                grouped by architecture.
        Return Value(s):
            Dict[str, List[tuple[str, str, str]]]: Safe outdated RPMs grouped by
                architecture.
        """
        target_arches = set(build_record.arches)
        if len(target_arches) < 2:
            return non_latest_rpms

        updates_by_arch: Dict[str, List[tuple[str, tuple[str, str, str]]]] = {}
        update_arches: Dict[str, set[str]] = {}
        candidate_versions: Dict[str, set[tuple[int, str, str]]] = {}

        for arch, rpm_updates in non_latest_rpms.items():
            updates_by_arch[arch] = []
            for update in rpm_updates:
                installed_rpm = Rpm.from_nevra(update[0])
                candidate_rpm = Rpm.from_nevra(update[1])
                updates_by_arch[arch].append((installed_rpm.name, update))
                update_arches.setdefault(installed_rpm.name, set()).add(arch)
                candidate_versions.setdefault(installed_rpm.name, set()).add(
                    (candidate_rpm.epoch, candidate_rpm.version, candidate_rpm.release)
                )

        consistent_names = {
            name
            for name, arches in update_arches.items()
            if arches == target_arches and len(candidate_versions[name]) == 1
        }
        skipped_names = sorted(set(update_arches) - consistent_names)
        if skipped_names:
            self.logger.info(
                "Skipping RPM rebuild for %s because updates for these RPMs are not available on every architecture: "
                "%s. Rebuilding would update only some arches and could cause a Conforma RPM version mismatch.",
                build_record.nvr,
                ", ".join(skipped_names),
            )

        return {
            arch: [update for name, update in updates if name in consistent_names]
            for arch, updates in updates_by_arch.items()
            if any(name in consistent_names for name, _ in updates)
        }

    async def _filter_parent_inherited_rpms(
        self,
        image_meta: ImageMetadata,
        non_latest_rpms: dict[str, list[tuple[str, str, str]]],
    ) -> dict[str, list[tuple[str, str, str]]]:
        """
        Filter out outdated RPMs inherited from the parent image.

        If an outdated RPM is at the same version as in the parent image,
        rebuilding this image cannot fix it — the parent must be updated
        first. Suppressing these prevents pointless rebuild loops.
        """
        parent_key = image_meta.config["from"].member
        if not parent_key:
            return non_latest_rpms

        parent_build = self.latest_image_build_records_map.get(parent_key)
        if not parent_build:
            return non_latest_rpms

        parent_rpms = self.package_rpm_finder.get_brew_rpms_from_build_record(parent_build)
        parent_nevras = {to_nevra(rpm) for rpm in parent_rpms}

        filtered = {}
        suppressed = 0
        for arch, rpm_list in non_latest_rpms.items():
            kept = []
            for installed_rpm, latest_rpm, repo in rpm_list:
                if installed_rpm in parent_nevras:
                    suppressed += 1
                else:
                    kept.append((installed_rpm, latest_rpm, repo))
            if kept:
                filtered[arch] = kept

        if suppressed:
            self.logger.info(
                "%s: suppressed %d outdated RPMs inherited from parent %s",
                image_meta.distgit_key,
                suppressed,
                parent_key,
            )

        return filtered

    @skip_check_if_changing
    async def scan_extra_packages(self, image_meta: ImageMetadata):
        """
        Very rarely, an image might need to pull a package that is not actually installed in the
        builder image or in the final image.
        e.g. https://github.com/openshift/ironic-ipa-downloader/blob/999c80f17472d5dbbd4775d901e1be026b239652/Dockerfile.ocp#L11-L14
        This is programmatically undetectable through koji queries. So we allow extra scan-sources hints to
        be placed in the image metadata.
        """

        extra_packages = self.runtime.group_config.config.scan_sources.extra_packages
        if extra_packages is Missing:
            return

        with self.runtime.pooled_koji_client_session() as koji_api:
            for package_details in extra_packages:
                extra_package_name = package_details.name
                extra_package_brew_tag = package_details.tag

                # Example of queryHistory: https://gist.github.com/jupierce/943b845c07defe784522fd9fd76f4ab0
                extra_latest_tagging_infos = koji_api.queryHistory(
                    table='tag_listing', tag=extra_package_brew_tag, package=extra_package_name, active=True
                )['tag_listing']

                if not extra_latest_tagging_infos:
                    self.logger.warning(
                        f'{image_meta.distgit_key} unable to find tagging event for for extra_packages '
                        f'{extra_package_name} in tag {extra_package_brew_tag} ; Possible metadata error.'
                    )
                    continue

                extra_latest_tagging_infos.sort(key=lambda event: event['create_event'])

                # We have information about the most recent time this package was tagged into the
                # relevant tag. Why the tagging event and not the build time? Well, the build could have been
                # made long ago, but only tagged into the relevant tag recently.
                extra_latest_tagging_event = extra_latest_tagging_infos[-1]['create_event']

                # Convert the Brew event to a timestamp
                result = koji_api.getEvent(extra_latest_tagging_event)
                extra_latest_tagging_timestamp = datetime.fromtimestamp(result['ts'], tz=timezone.utc)

                # Compare that with the Konflux build time
                build_record = self.latest_image_build_records_map[image_meta.distgit_key]
                if extra_latest_tagging_timestamp > build_record.start_time:
                    return self, RebuildHint(
                        RebuildHintCode.PACKAGE_CHANGE,
                        f'Image {image_meta.distgit_key} is sensitive to extra_packages {extra_package_name} '
                        f'which changed at event {extra_latest_tagging_event}',
                    )

    def _extract_task_bundles_from_attestation(self, attestation: Dict) -> Dict[str, str]:
        """
        Extract task bundles from SLSA attestation materials.
        Returns a dict mapping task names to their SHA256 digests.
        """
        try:
            # Parse attestation to get materials (task bundles)
            # For example
            # $ cosign download attestation <build pullspec> | jq -r ' .payload | @base64d | fromjson | .predicate.materials'
            # [{
            #     "digest": {
            #       "sha256": "4a601aeec58a1dd89c271e728fd8f0d84777825b46940c3aec27f15bab3edacf"
            #     },
            #     "uri": "quay.io/konflux-ci/tekton-catalog/task-git-clone-oci-ta"
            #   },
            # ...]
            materials = attestation["predicate"]["materials"]

        except Exception as e:
            self.logger.warning("Failed to parse SLSA attestation for task bundle check: %s", e)
            return {}

        # Extract tekton-catalog task bundles
        self.logger.info(f'Extracting task bundles from {len(materials)} materials in SLSA attestation')
        task_bundles = {}
        for material in materials:
            uri = material.get("uri", "")
            if "quay.io/konflux-ci/tekton-catalog/" in uri:
                task_name = uri.split("/")[-1]
                task_sha = material.get("digest", {}).get("sha256", "")
                if task_sha:
                    task_bundles[task_name] = task_sha

        return task_bundles

    @skip_check_if_changing
    @start_as_current_span_async(TRACER, "scan-sources-konflux.scan-task-bundle-changes")
    async def scan_task_bundle_changes(self, image_meta: ImageMetadata):
        """
        Check if task bundles used in the build are outdated compared to current versions.
        If any task bundle SHA doesn't match, trigger a rebuild on Saturday UTC.
        """
        trace.get_current_span().set_attribute("distgit_key", image_meta.distgit_key)
        # Skip if image is not being released
        for_release = image_meta.config.for_release
        if for_release is False:
            self.logger.info(f"Skipping scanning task bundle for {image_meta.distgit_key} since its unreleased")
            return

        self.logger.info(f'Scanning task bundle changes for {image_meta.distgit_key}')
        build_record = self.latest_image_build_records_map[image_meta.distgit_key]

        # Fetch SLSA attestation
        attestation = await fetch_slsa_attestation(
            build_record.image_pullspec, build_record.name, self.runtime.registry_config
        )
        if not attestation:
            self.logger.warning('Skipping task bundle check for %s', image_meta.distgit_key)
            return

        # Extract task bundles from attestation
        task_bundles = self._extract_task_bundles_from_attestation(attestation)
        if not task_bundles:
            self.logger.info(f'No tekton-catalog task bundles found in {build_record.image_pullspec}')
            return

        self.logger.info(f'Found {len(task_bundles)} task bundles: {list(task_bundles.keys())}')

        # Get current task bundle SHAs from GitHub
        current_task_bundles = self.current_task_bundles
        if not current_task_bundles:
            self.logger.warning('Current task bundle SHAs not available, skipping task bundle check')
            return

        self.logger.info(f'Retrieved {len(current_task_bundles)} current task bundles from GitHub')

        # Check each task bundle for outdated versions
        self.logger.info(f'Comparing task bundle versions for {image_meta.distgit_key}')

        # Find task bundles with SHA mismatches
        outdated_task_bundles = []
        for task_name, used_sha in task_bundles.items():
            current_sha = current_task_bundles.get(task_name)
            if not current_sha:
                self.logger.info(f'Task {task_name} not found in current template')
                continue

            if used_sha == current_sha:
                self.logger.info(f'Task bundle {task_name} is up to date (SHA: {used_sha[:12]}...)')
                continue

            self.logger.info(
                f'Task bundle {task_name} version differs: used={used_sha[:12]}... vs current={current_sha[:12]}...'
            )
            outdated_task_bundles.append((task_name, used_sha, current_sha))

        if not outdated_task_bundles:
            return

        if datetime.now(timezone.utc).weekday() != 5:
            self.logger.info('Deferring task bundle rebuild for %s until Saturday UTC', image_meta.distgit_key)
            return

        # Trigger rebuild for any SHA mismatch
        task_name, used_sha, current_sha = outdated_task_bundles[0]
        task_list = ', '.join([name for name, _, _ in outdated_task_bundles])

        self.logger.info(
            f'Triggering rebuild for {image_meta.distgit_key} due to {len(outdated_task_bundles)} outdated task bundle(s): {task_list}'
        )
        rebuild_hint = RebuildHint(
            RebuildHintCode.TASK_BUNDLE_OUTDATED,
            f'Task bundle(s) outdated: {task_list}',
        )
        self.add_image_meta_change(image_meta, rebuild_hint)

    @retry(reraise=True, stop=stop_after_attempt(10), wait=wait_fixed(5))
    async def get_current_task_bundle_shas(self) -> Dict[str, str]:
        """
        Fetch current task bundle SHAs from the art-konflux-template GitHub repository.
        Respects the konflux.plr_template_commitish group config override (format: "owner@branch").
        """
        plr_template_commitish = self.runtime.group_config.get("konflux", {}).get("plr_template_commitish")
        if plr_template_commitish:
            owner, branch = plr_template_commitish.split("@")
        else:
            owner = "openshift-priv"
            branch = "main"

        self.logger.info(f'Fetching task bundle template from {owner}/art-konflux-template ref={branch}')

        def _fetch():
            repo = get_github_client_for_org(owner).get_repo(f"{owner}/art-konflux-template")
            content = repo.get_contents(".tekton/art-konflux-template-push.yaml", ref=branch)
            return content.decoded_content.decode('utf-8')

        yaml_content = await asyncio.to_thread(_fetch)

        try:
            self.logger.info('Parsing YAML content to extract task bundle references')
            yaml_data = yaml.safe_load(yaml_content)
            task_bundles = {}

            self._extract_task_refs(yaml_data, task_bundles)
            self.logger.info(f'Successfully extracted {len(task_bundles)} task bundle references from GitHub template')
            return task_bundles

        except (yaml.YAMLError, KeyError, TypeError) as e:
            self.logger.error(f'Failed to parse task bundle template: {e}')
            return {}

    def _extract_task_refs(self, obj, task_bundles: Dict[str, str]):
        """
        Recursively extract task bundle references from YAML data.
        """
        if isinstance(obj, dict):
            for key, value in obj.items():
                if key == 'taskRef' and isinstance(value, dict):
                    resolver = value.get('resolver')
                    if resolver == 'bundles':
                        params = value.get('params', [])
                        name_param = next((p for p in params if p.get('name') == 'name'), None)
                        bundle_param = next((p for p in params if p.get('name') == 'bundle'), None)
                        if name_param and bundle_param:
                            bundle_url = bundle_param.get('value', '')
                            if 'quay.io/konflux-ci/tekton-catalog/' in bundle_url and '@sha256:' in bundle_url:
                                # Only extract tasks that start with "task-" and have version numbers
                                # e.g., "quay.io/konflux-ci/tekton-catalog/task-git-clone-oci-ta:0.1@sha256:..."
                                url_parts = bundle_url.split('/')
                                if len(url_parts) >= 4:
                                    task_part = url_parts[-1]  # e.g., "task-git-clone-oci-ta:0.1@sha256:..."
                                    # Only process if it starts with "task-" and has a version (contains ":")
                                    if task_part.startswith('task-') and ':' in task_part and '@sha256:' in task_part:
                                        task_with_version = task_part.split('@sha256:')[
                                            0
                                        ]  # e.g., "task-git-clone-oci-ta:0.1"
                                        actual_task_name = task_with_version.split(':')[
                                            0
                                        ]  # e.g., "task-git-clone-oci-ta"
                                        sha = bundle_url.split('@sha256:')[1]
                                        task_bundles[actual_task_name] = sha
                else:
                    self._extract_task_refs(value, task_bundles)
        elif isinstance(obj, list):
            for item in obj:
                self._extract_task_refs(item, task_bundles)

    @start_as_current_span_async(TRACER, "scan-sources-konflux.check-changing-rpms")
    async def check_changing_rpms(self):
        """
        For each RPM built by ART, determine if the current upstream source commit hash
        has a successful build associated with it. As of 12/2024, RPMs are still being built in Brew
        but ART is tracking the build records in the Konflux DB
        """
        span = trace.get_current_span()
        span.set_attribute("group", getattr(self.runtime, "group", ""))
        span.set_attribute("rpm_count", len(self.all_rpm_metas))

        async def find_rpm_commit_hash(rpm: RPMMetadata):
            with Dir(rpm.distgit_repo().source_path()):
                try:
                    _, out, _ = await cmd_gather_async(['git', 'rev-parse', 'HEAD'], cwd=Dir.getcwd())
                    return out.strip()

                except Exception as e:
                    raise DoozerFatalError('Could not determine commitish for rpm %s: %s', rpm.rpm_name, e)

        async def check_rpm_target(rpm_meta: RPMMetadata, el_target):
            if self.runtime.assembly_type is AssemblyTypes.OVERLAY and self.runtime.overlay_plan.explicit_pin(
                rpm_meta, el_target
            ):
                return
            rpm_name = rpm_meta.name
            self.logger.info('Checking %s changes in target %s', rpm_name, el_target)
            latest_build_record = self.latest_rpm_build_records_map.get(rpm_name, {}).get(el_target, None)

            # RPM has never been built
            if not latest_build_record:
                self.logger.warning('No build found for RPM %s in %s', rpm_name, self.runtime.group)
                self.add_rpm_meta_change(
                    rpm_meta,
                    RebuildHint(
                        code=RebuildHintCode.NO_LATEST_BUILD,
                        reason=f'Component {rpm_name} has no latest build for assembly {self.runtime.assembly}',
                    ),
                )
                return

            # Check if most recent build failed
            # Only need to check failures within a recent window based on rebuild_interval
            # (rebuild backoff only cares about failures within rebuild_interval, typically 6 hours)
            rebuild_interval = self.runtime.group_config.scan_freshness.threshold_hours or 6
            # Convert hours to days with 1-day buffer: for 6 hours → 1 day, for 24 hours → 2 days
            max_failure_window_days = (rebuild_interval // 24) + 1
            latest_failed_build_record = await rpm_meta.get_latest_build(
                el_target=el_target,
                engine=Engine.BREW.value,
                outcome=None,
                exclude_large_columns=True,
                max_window_days=max_failure_window_days,
            )
            now = datetime.now(timezone.utc)

            if (
                latest_failed_build_record
                and latest_failed_build_record.outcome.is_failure()
                and (
                    latest_build_record.start_time is None
                    or latest_failed_build_record.start_time > latest_build_record.start_time
                )
            ):
                # There is a failed build more recent than the latest successful one
                self.logger.warning('Latest build for RPM %s in %s has failed', rpm_name, self.runtime.group)

                if latest_failed_build_record.start_time + timedelta(hours=rebuild_interval) > now:
                    # Latest failed build is too recent: delay next attempt
                    self.add_rpm_meta_change(
                        rpm_meta,
                        RebuildHint(
                            code=RebuildHintCode.DELAYING_NEXT_ATTEMPT,
                            reason=f'Waiting at least {rebuild_interval} hours after last failed build',
                        ),
                    )

                else:
                    # It's been long enough since the last failed build: try again
                    self.add_rpm_meta_change(
                        rpm_meta,
                        RebuildHint(
                            code=RebuildHintCode.LAST_BUILD_FAILED,
                            reason=f'Latest build {latest_failed_build_record.nvr} for {rpm_name} has failed',
                        ),
                    )
                return

            rebuild_hint = self.get_build_cutoff_hint(latest_build_record)
            if rebuild_hint is not None:
                self.add_rpm_meta_change(
                    rpm_meta, RebuildHint(rebuild_hint.code, f'{el_target}: {rebuild_hint.reason}')
                )
                return

            # Scan for any build in this assembly which includes the git commit.
            upstream_commit_hash = await find_rpm_commit_hash(rpm_meta)
            upstream_commit_build_record = await rpm_meta.get_latest_build(
                el_target=el_target,
                extra_patterns={'commitish': upstream_commit_hash},
                engine=Engine.BREW.value,
                exclude_large_columns=True,
            )

            if not upstream_commit_build_record:
                self.logger.warning('No build for RPM %s from upstream commit %s', rpm_name, upstream_commit_hash)
                self.add_rpm_meta_change(
                    rpm_meta,
                    RebuildHint(
                        code=RebuildHintCode.NEW_UPSTREAM_COMMIT,
                        reason=f'New upstream commit {upstream_commit_hash} for {rpm_name} needs to be built',
                    ),
                )
                return

            # Does most recent build match the one from the latest upstream commit?
            # If it doesn't, mark for rebuild
            if latest_build_record.commitish != upstream_commit_build_record.commitish:
                self.logger.warning(
                    'Latest build for RPM %s does not match upstream commit %s', rpm_name, upstream_commit_hash
                )
                self.add_rpm_meta_change(
                    rpm_meta,
                    RebuildHint(
                        code=RebuildHintCode.UPSTREAM_COMMIT_MISMATCH,
                        reason=f'Latest build {latest_build_record.nvr} does not match upstream commit build '
                        f'{upstream_commit_build_record.nvr}; commit reverted?',
                    ),
                )
                return

            # Check if the buildroot tag has changed since the last RPM build
            with self.runtime.pooled_koji_client_session() as koji_api:
                package_name = rpm_meta.get_package_name()
                tag = rpm_meta.branch() + '-candidate'
                latest_rpms = koji_api.getLatestRPMS(tag=tag, package=package_name)[1]

                eldest_rpm_build = None
                for latest_rpm_build in latest_rpms:
                    if (
                        not eldest_rpm_build
                        or latest_rpm_build['creation_event_id'] < eldest_rpm_build['creation_event_id']
                    ):
                        eldest_rpm_build = latest_rpm_build

                if eldest_rpm_build:
                    self.logger.info(
                        'Determining build root changes for package %s in tag %s and its eldest rpm %s',
                        package_name,
                        tag,
                        eldest_rpm_build,
                    )
                    build_root_change = brew.has_tag_changed_since_build(
                        self.runtime, koji_api, eldest_rpm_build, rpm_meta.build_root_tag(), inherit=True
                    )
                    if build_root_change:
                        self.add_rpm_meta_change(
                            rpm_meta,
                            RebuildHint(
                                code=RebuildHintCode.BUILD_ROOT_CHANGING,
                                reason='Oldest package rpm build was before buildroot change',
                            ),
                        )
                        return

        tasks = []
        for rpm_meta in self.all_rpm_metas:
            if self.runtime.assembly_type is AssemblyTypes.OVERLAY:
                if not self.runtime.overlay_plan.source(rpm_meta):
                    continue
            if rpm_meta.config.targets:
                tasks.extend(
                    [check_rpm_target(rpm_meta, f'el{target}') for target in rpm_meta.determine_rhel_targets()]
                )
            else:
                tasks.extend(
                    [
                        check_rpm_target(rpm_meta, f'el{artcommonlib.util.isolate_el_version_in_brew_tag(target)}')
                        for target in self.runtime.group_config.build_profiles.rpm.default.targets
                    ]
                )
        await asyncio.gather(*tasks)
        span.set_attribute("changed_rpm_count", len(self.changing_rpm_names))

    def add_assessment_reason(self, meta, rebuild_hint: RebuildHint):
        # qualify by whether this is a True or False for change so that we can store both in the map.
        key = f'{meta.qualified_key}+{rebuild_hint.rebuild}'
        # If the key is already there, don't replace the message as it is likely more interesting
        # than subsequent reasons (e.g. changing because of ancestry)
        if key not in self.assessment_reason:
            self.assessment_reason[key] = rebuild_hint.reason
            self.assessment_code[key] = rebuild_hint.code

    def add_image_meta_change(self, meta: ImageMetadata, rebuild_hint: RebuildHint):
        # If the rebuild hint does not require a rebuild, do nothing
        if not rebuild_hint.rebuild:
            return

        overlay_plan = self.runtime.overlay_plan if self.runtime.assembly_type is AssemblyTypes.OVERLAY else None
        if overlay_plan and overlay_plan.explicit_pin(meta):
            return
        self.changing_image_names.add(meta.distgit_key)
        self.add_assessment_reason(meta, rebuild_hint)

        # A pinned parent is a fixed build boundary; changes do not flow through it.
        if overlay_plan:
            descendants = []
            pending = list(meta.children)
            seen = {meta.distgit_key}
            while pending:
                child = pending.pop()
                if child.distgit_key in seen:
                    continue
                seen.add(child.distgit_key)
                if overlay_plan.explicit_pin(child):
                    continue
                descendants.append(child)
                pending.extend(child.children)
        else:
            descendants = meta.get_descendants()
        for descendant_meta in descendants:
            self.changing_image_names.add(descendant_meta.distgit_key)
            self.add_assessment_reason(
                descendant_meta,
                RebuildHint(RebuildHintCode.ANCESTOR_CHANGING, f'Ancestor {meta.distgit_key} is changing'),
            )

    def add_rpm_meta_change(self, meta: RPMMetadata, rebuild_hint: RebuildHint):
        # If the rebuild hint does not require a rebuild, do nothing
        if not rebuild_hint.rebuild:
            return

        self.changing_rpm_names.add(meta.distgit_key)
        self.add_assessment_reason(meta, rebuild_hint)

    def is_image_enabled(self, image_name: str) -> bool:
        image_meta = self.runtime.image_map[image_name]
        mode = image_meta.config.konflux.mode
        enabled = mode != 'disabled' and mode != 'wip'
        if not enabled:
            self.logger.warning('Excluding image %s from the report as it is not enabled in Konflux', image_name)
        return enabled

    def _find_images_with_disabled_dependencies(self) -> Set[str]:
        """Find images that have disabled images listing them as dependents.

        When a disabled image (e.g. oadp-velero with mode: disabled) has
        a 'dependents' field listing an enabled operator image (e.g. oadp-operator),
        the operator's CSV references the disabled image. Building such an operator
        will fail because the rebase cannot resolve the disabled image reference.

        Returns a set of distgit keys that should be excluded from build triggers.
        """
        images_with_disabled_deps: Set[str] = set()

        all_image_data = self.runtime.gitdata.load_data(path='images')
        for img in all_image_data.values():
            mode = img.data.get('mode', 'enabled')
            if mode != 'disabled':
                continue

            dependents = img.data.get('dependents', [])
            for dependent_key in dependents:
                if dependent_key in self.changing_image_names:
                    self.logger.warning(
                        'Image %s references disabled image %s via dependents; excluding from build trigger',
                        dependent_key,
                        img.key,
                    )
                    images_with_disabled_deps.add(dependent_key)

        return images_with_disabled_deps

    @start_as_current_span_async(TRACER, "scan-sources-konflux.detect-rhcos-status")
    async def detect_rhcos_status(self):
        """
        gather the existing RHCOS tags and compare them to latest rhcos builds. Also check outdated rpms in builds
        @return a list of status entries like:
            {
                'name': "4.2-x86_64-priv",
                'changed': False,
                'reason': "could not find an RHCOS build to sync",
            }
        """
        span = trace.get_current_span()
        span.set_attribute("group", getattr(self.runtime, "group", ""))
        span.set_attribute("arch_count", len(getattr(self.runtime, "arches", [])))
        statuses = []

        version = self.runtime.get_minor_version()
        primary_container = get_primary_container_name(self.runtime)
        for arch in self.runtime.arches:
            brew_arch = brew_arch_for_go_arch(arch)
            for private in (False, True):
                status = dict(name=f"{version}-{brew_arch}{'-priv' if private else ''}")
                if self.runtime.group_config.rhcos.get("layered_rhcos", False):
                    tagged_rhcos_value = self.tagged_rhcos_node_digest(primary_container, version, brew_arch, private)
                    latest_rhcos_value = self.latest_rhcos_node_shasum(arch)
                else:
                    tagged_rhcos_value = self.tagged_rhcos_id(primary_container, version, brew_arch, private)
                    latest_rhcos_value = self.latest_rhcos_build_id(version, brew_arch, private)

                if latest_rhcos_value and tagged_rhcos_value != latest_rhcos_value:
                    status['updated'] = True
                    status['changed'] = True
                    status['reason'] = (
                        f"latest RHCOS build is {latest_rhcos_value} which differs from istag {tagged_rhcos_value}"
                    )
                    statuses.append(status)
                if self.skip_plashet_checks:
                    continue
                # check outdate rpms in rhcos
                pullspec_for_tag = dict()
                build_id = ""
                for container_conf in self.runtime.group_config.rhcos.payload_tags:
                    if self.runtime.group_config.rhcos.get("layered_rhcos", False):
                        build_id, pullspec = get_latest_layered_rhcos_build(
                            container_conf,
                            brew_arch,
                            registry_config=self.runtime.registry_config,
                        )
                    else:
                        build_id, pullspec = rhcos.RHCOSBuildFinder(
                            self.runtime, version, brew_arch, private
                        ).latest_container(container_conf)
                    pullspec_for_tag[container_conf.name] = pullspec
                non_latest_rpms = await rhcos.RHCOSBuildInspector(
                    self.runtime,
                    pullspec_for_tag,
                    brew_arch,
                    build_id,
                    registry_config=self.runtime.registry_config,
                ).find_non_latest_rpms(exclude_rhel=True)
                if non_latest_rpms:
                    status['outdated'] = True
                    status['changed'] = True
                    status['reason'] = ";\n".join(
                        f"Outdated RPM {installed_rpm} installed in RHCOS ({brew_arch}) when {latest_rpm} was available in repo {repo}"
                        for installed_rpm, latest_rpm, repo in non_latest_rpms
                    )
                    statuses.append(status)

        self.rhcos_status = statuses
        span.set_attribute("rhcos_changed_count", sum(1 for s in statuses if s.get("changed")))

    def tagged_rhcos_node_digest(self, container_name, version, arch, private) -> Optional[str]:
        """get latest coreos image diget from tagged RHCOS in given imagestream"""
        base_namespace = rgp.default_imagestream_namespace_base_name()
        base_name = rgp.default_imagestream_base_name(version, self.runtime)
        namespace, name = rgp.payload_imagestream_namespace_and_name(base_namespace, base_name, arch, private)
        stdout, _ = exectools.cmd_assert(
            f"oc --kubeconfig '{self.ci_kubeconfig}' --namespace '{namespace}' get istag '{name}:{container_name}' -o json",
            retries=3,
            pollrate=5,
            strip=True,
        )

        try:
            istagdata = json.loads(stdout)
            # shasum format is sha256:66d827b7f70729ca9dc6f7a2358df8fb37c82380cf36ca9653efff8605cf3a82
            shasum = istagdata['image']['metadata']['name']
        except KeyError:
            self.logger.error('Could not find .metadata.name in RHCOS imagestream:\n%s', stdout)
            raise

        return shasum

    def latest_rhcos_node_shasum(self, arch) -> Optional[str]:
        """get latest node image from quay.io/openshift-release-dev/ocp-v4.0-art-dev:4.x-9.x-node-image"""
        go_arch = go_arch_for_brew_arch(arch)
        rhcos_index = next(
            (tag.rhcos_index_tag for tag in self.runtime.group_config.rhcos.payload_tags if tag.primary), ""
        )
        rhcos_info = util.oc_image_info_for_arch(rhcos_index, go_arch, registry_config=self.runtime.registry_config)
        return rhcos_info['digest']

    def tagged_rhcos_id(self, container_name, version, arch, private) -> Optional[str]:
        """determine the most recently tagged RHCOS in given imagestream"""
        base_namespace = rgp.default_imagestream_namespace_base_name()
        base_name = rgp.default_imagestream_base_name(version, self.runtime)
        namespace, name = rgp.payload_imagestream_namespace_and_name(base_namespace, base_name, arch, private)
        stdout, _ = exectools.cmd_assert(
            f"oc --kubeconfig '{self.ci_kubeconfig}' --namespace '{namespace}' get istag '{name}:{container_name}' -o json",
            retries=3,
            pollrate=5,
            strip=True,
        )

        try:
            istagdata = json.loads(stdout)
            labels = istagdata['image']['dockerImageMetadata']['Config']['Labels']
        except KeyError:
            self.logger.error(
                'Could not find .image.dockerImageMetadata.Config.Labels in RHCOS imageMetadata:\n%s', stdout
            )
            raise

        build_id = None
        if not (build_id := labels.get('org.opencontainers.image.version', None)):
            build_id = labels.get('version', None)

        return build_id

    def latest_rhcos_build_id(self, version, arch, private) -> Optional[str]:
        """
        Wrapper to return None if anything goes wrong, which will be taken as no change
        """

        try:
            return rhcos.RHCOSBuildFinder(self.runtime, version, arch, private).latest_rhcos_build_id()

        except rhcos.RHCOSNotFound as ex:
            # don't let flakiness in rhcos lookups prevent us from scanning regular builds;
            # if anything else changed it will sync anyway.
            self.logger.warning(
                f"could not determine RHCOS build for {version}-{arch}{'-priv' if private else ''}: {ex}"
            )
            return None

    def generate_report(self):
        image_results = []

        # Filter out images that are disabled or wip at the konflux level
        changing_image_names = list(
            filter(lambda image_name: self.is_image_enabled(image_name), self.changing_image_names)
        )

        # For non-openshift groups (layered products like oadp-1.4), find images
        # whose operator CSV references disabled images. OpenShift groups handle
        # disabled/okd-only filtering through their own pipeline logic.
        if self.runtime.group.startswith("openshift-"):
            images_with_disabled_deps: Set[str] = set()
        else:
            images_with_disabled_deps = self._find_images_with_disabled_dependencies()

        for image_meta in self.all_image_metas:
            dgk = image_meta.distgit_key
            is_changing = dgk in changing_image_names
            if is_changing:
                key = f'{image_meta.qualified_key}+{is_changing}'
                code = self.assessment_code.get(key)
                # Check if this is an okd-only image (mode: disabled, okd.mode: enabled)
                is_okd_only = not image_meta.enabled and self._is_okd_enabled(image_meta)
                result = {
                    'name': dgk,
                    'changed': is_changing,
                    'code': code.name if code else None,
                    'reason': self.assessment_reason.get(key),
                }
                # Only add okd_only flag if True to avoid polluting the report
                if is_okd_only:
                    result['okd_only'] = True
                if dgk in images_with_disabled_deps:
                    result['has_disabled_dependency'] = True
                image_results.append(result)

        rpm_results = []
        for rpm_meta in self.all_rpm_metas:
            dgk = rpm_meta.distgit_key
            is_changing = dgk in self.changing_rpm_names
            if is_changing:
                rpm_results.append(
                    {
                        'name': dgk,
                        'changed': is_changing,
                        'reason': self.assessment_reason.get(f'{rpm_meta.qualified_key}+{is_changing}'),
                    }
                )

        results = dict(
            images=image_results,
            rpms=rpm_results,
            rhcos=self.rhcos_status,
        )

        self.logger.debug(
            f'scan-sources coordinate: results:\n{yaml.dump(results, indent=4, Dumper=util.NoAliasSafeDumper)}'
        )

        if self.as_yaml:
            click.echo('---')
            results['issues'] = self.issues
            if self.runtime.assembly_type is AssemblyTypes.OVERLAY:
                results['data_gitref'] = self.runtime.gitdata.commit_hash
                results['overlay_pins_changed'] = self.overlay_pins_changed
            click.echo(yaml.dump(results, indent=4, Dumper=util.NoAliasSafeDumper))
        else:
            # Log change results
            for kind, items in results.items():
                if not items:
                    continue
                click.echo(kind.upper() + ":")
                for item in items:
                    code_str = f" [code: {item['code']}]" if item.get('code') else ''
                    click.echo(
                        '  {} is {} (reason: {})'.format(
                            item['name'], 'changed' if item['changed'] else 'the same', item['reason']
                        )
                        + code_str
                    )
            # Log issues
            click.echo("ISSUES:")
            for item in self.issues:
                click.echo(f"   {item['name']}: {item['issue']}")


@cli.command("beta:config:konflux:scan-sources", short_help="Determine if any rpms / images need to be rebuilt.")
@click.option(
    "--ci-kubeconfig",
    metavar='KC_PATH',
    required=False,
    help="File containing kubeconfig for looking at release-controller imagestreams",
)
@click.option("--yaml", "as_yaml", default=False, is_flag=True, help='Print results in a yaml block')
@click.option("--rebase-priv", default=False, is_flag=True, help='Try to reconcile public upstream into openshift-priv')
@click.option('--dry-run', default=False, is_flag=True, help='Do not actually perform reconciliation, just log it')
@click.option(
    '--rebuild-before',
    type=click.DateTime(formats=['%Y-%m-%d', '%Y-%m-%dT%H:%M:%S%z', '%Y-%m-%dT%H:%M:%S.%f%z']),
    default=DEFAULT_REBUILD_BEFORE,
    show_default=True,
    help='Rebuild images and RPMs whose latest successful build started before this date (date-only values use UTC).',
)
@click.option(
    '--skip-rpms', default=False, is_flag=True, help='Skip RPM checks and only scan images (useful for local testing)'
)
@click.option(
    '--skip-plashet-checks',
    is_flag=True,
    default=False,
    help='Skip image and RHCOS RPM freshness checks that read repository metadata',
)
@click_coroutine
@pass_runtime
async def config_scan_source_changes_konflux(
    runtime: Runtime, ci_kubeconfig, as_yaml, rebase_priv, dry_run, skip_rpms, rebuild_before, skip_plashet_checks
):
    """
    Determine if any rpms / images need to be rebuilt.

    \b
    The method will report RPMs in this group if:
    - Their source git hash no longer matches their upstream source.
    - The buildroot used by the previous RPM build has changed.
    - Their latest successful build started before --rebuild-before.

    \b
    It will report images if the latest build:
    - Started before --rebuild-before.
    - Contains an RPM that is about to be rebuilt based on the RPM check above.
    - If the source git hash no longer matches the upstream source.
    - Contains any RPM (from anywhere in Red Hat) which has likely changed since the image was built.
        - This indirectly detects non-member parent image changes.
    - Was built with a buildroot that has now changed (probably not useful for images, but was cheap to add).
    - Used a builder image (from anywhere in Red Hat) that has changed.
    - Used a builder image from this group that is about to change.
    - If the associated member is a descendant of any image that needs change.

    \b
    It will report RHCOS updates available per imagestream.
    """

    # runtime.variant is already set by the global --variant option (defaults to BuildVariant.OCP)
    # OKD configuration is automatically merged in get_group_config() when variant=okd
    # Determine mode: skip RPMs if --skip-rpms flag is set, OKD variant, or if variant is not OCP
    if skip_rpms or runtime.variant == BuildVariant.OKD:
        mode = 'images'
    else:
        mode = 'both'
    # Check overlay RPM eligibility before resolving or cloning upstream sources.
    runtime.initialize(mode=mode, clone_distgits=False, clone_source=False)

    async with aiohttp.ClientSession() as session:
        await ConfigScanSources(
            runtime=runtime,
            ci_kubeconfig=ci_kubeconfig,
            as_yaml=as_yaml,
            rebase_priv=rebase_priv,
            dry_run=dry_run,
            variant=runtime.variant.value,
            skip_rpms=skip_rpms,
            session=session,
            rebuild_before=rebuild_before,
            skip_plashet_checks=skip_plashet_checks,
        ).run()
