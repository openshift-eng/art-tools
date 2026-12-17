"""Build one releasable FBC from explicit layered-product minor releases."""

import asyncio
import copy
import json
import os
import re
import shutil
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from artcommonlib import exectools
from artcommonlib.arch_util import go_arch_for_brew_arch
from artcommonlib.config import BuildDataLoader
from artcommonlib.conforma import resolve_stage_policy
from artcommonlib.git_helper import validate_git_branch, validate_git_group_name, validate_git_remote_url
from artcommonlib.gitdata import GitData
from artcommonlib.github_auth import get_github_client_for_org
from artcommonlib.konflux.konflux_build_record import (
    Engine,
    KonfluxBuildOutcome,
    KonfluxBuildRecord,
    KonfluxBundleBuildRecord,
    KonfluxFbcBuildRecord,
)
from artcommonlib.konflux.konflux_db import KonfluxDb
from artcommonlib.pipeline_report import get_reporter
from artcommonlib.product_catalog import find_product_config
from artcommonlib.util import convert_remote_git_to_https, extract_ocp_version_from_fbc_nvr
from artcommonlib.variants import get_build_variant_for_product
from dockerfile_parse import DockerfileParser
from doozerlib import constants, opm, util
from doozerlib.backend.build_repo import BuildRepo
from doozerlib.backend.konflux_client import ECVerificationResult
from doozerlib.backend.konflux_fbc import (
    LIFECYCLE_SCHEMA,
    PRODUCTION_INDEX_PULLSPEC_FORMAT,
    KonfluxFbcFragmentMerger,
    KonfluxFbcRebaser,
    get_target_fbc_arches,
)
from doozerlib.backend.konflux_taskruns import record_its_taskruns


@dataclass
class LayeredFbcInput:
    record: KonfluxFbcBuildRecord
    bundle: KonfluxBundleBuildRecord
    package: str
    channels: tuple[str, ...]
    catalog: list[dict]
    group_revision: str
    csv_name: str


def _package(blob: dict) -> str:
    return blob['name'] if blob['schema'] == 'olm.package' else blob.get('package', '')


def _pullspec_digest(pullspec: str) -> str | None:
    match = re.fullmatch(r'[^@\s]+@(sha256:[0-9a-f]{64})', pullspec or '')
    return match.group(1) if match else None


def _catalog_index(blobs: list[dict], packages: set[str]) -> dict[tuple[str, str, str], dict]:
    indexed = {}
    for blob in blobs:
        package = _package(blob)
        if package not in packages or blob['schema'] == LIFECYCLE_SCHEMA:
            continue
        key = (blob['schema'], package, blob.get('name', package))
        if key in indexed and indexed[key] != blob:
            raise ValueError(f'Conflicting catalog object {key}')
        indexed[key] = copy.deepcopy(blob)
    return indexed


def merge_layered_catalogs(baseline: list[dict], inputs: list[LayeredFbcInput]) -> list[dict]:
    """Overlay only the channels owned by the supplied bundles onto production."""
    packages = {source.package for source in inputs}
    if not packages:
        raise ValueError('A unified FBC requires at least one operator package')
    merged = _catalog_index(baseline, packages)
    production_bundle_keys = {key for key in merged if key[0] == 'olm.bundle'}
    owners = {}
    defaults = {package: set() for package in packages}
    baseline_defaults = {}
    for package in packages:
        existing = merged.get(('olm.package', package, package))
        if existing:
            baseline_defaults[package] = existing['defaultChannel']

    for source in sorted(inputs, key=lambda source: source.record.nvr):
        package = source.package
        catalog = _catalog_index(source.catalog, {package})
        package_key = ('olm.package', package, package)
        if package_key not in catalog:
            raise ValueError(f'{source.record.nvr}: missing package {package}')
        csv = source.csv_name
        if not csv:
            raise ValueError(f'{source.record.nvr}: source bundle {source.bundle.nvr} has no selected CSV name')
        selected_bundle_key = ('olm.bundle', package, csv)
        if selected_bundle_key not in catalog:
            raise ValueError(f'{source.record.nvr}: missing bundle {package}/{csv} for selected CSV')
        selected_digest = _pullspec_digest(source.bundle.image_pullspec)
        catalog_digest = _pullspec_digest(catalog[selected_bundle_key].get('image', ''))
        if not selected_digest or catalog_digest != selected_digest:
            raise ValueError(
                f'{source.record.nvr}: FBC bundle {package}/{csv} does not match selected bundle {source.bundle.nvr}'
            )
        defaults[package].add(catalog[package_key]['defaultChannel'])
        if package_key not in merged:
            merged[package_key] = catalog[package_key]
        bundle_names = set()
        for channel in source.channels:
            key = ('olm.channel', package, channel)
            if key in owners:
                raise ValueError(
                    f'Channel {package}/{channel} is updated by both {owners[key]} and {source.record.nvr}'
                )
            owners[key] = source.record.nvr
            if key not in catalog:
                raise ValueError(f'{source.record.nvr}: missing channel {package}/{channel}')
            updated = catalog[key]
            entries = {entry['name'] for entry in updated['entries']}
            if csv not in entries:
                raise ValueError(f'{source.record.nvr}: selected CSV {csv} is missing from channel {package}/{channel}')
            published = {entry['name'] for entry in merged.get(key, {}).get('entries', [])}
            if missing := published - entries:
                raise ValueError(f'{source.record.nvr}: stale channel {package}/{channel} removes {sorted(missing)}')
            updated_entries = {entry['name']: entry for entry in updated['entries']}
            for entry in merged.get(key, {}).get('entries', []):
                if updated_entries[entry['name']] != entry:
                    raise ValueError(
                        f'{source.record.nvr}: conflicting published entry {package}/{channel}/{entry["name"]}'
                    )
            merged[key] = updated
            bundle_names.update(entries)
        for name in sorted(bundle_names):
            key = ('olm.bundle', package, name)
            if key not in catalog:
                raise ValueError(f'{source.record.nvr}: missing bundle {package}/{name}')
            if key in production_bundle_keys:
                published_digest = _pullspec_digest(merged[key].get('image', ''))
                if published_digest and published_digest == _pullspec_digest(catalog[key].get('image', '')):
                    # Preserve the published metadata for the same immutable bundle.
                    continue
            if key in merged and merged[key] != catalog[key]:
                raise ValueError(f'{source.record.nvr}: conflicting bundle {package}/{name}')
            merged[key] = catalog[key]

    for package in sorted(packages):
        channels = [key[2] for key in merged if key[:2] == ('olm.channel', package)]
        if len(defaults[package]) > 1 and any(re.fullmatch(r'stable-v?\d+', default) for default in defaults[package]):
            raise ValueError(f'Ambiguous incoming default channel for {package}: {sorted(defaults[package])}')
        candidates = {KonfluxFbcRebaser._resolve_default_channel(channels, default) for default in defaults[package]}
        baseline_default = baseline_defaults.get(package)
        incoming_default = next(iter(candidates)) if len(candidates) == 1 else None
        # Permit only a unanimous incoming rolling default to repair a baseline
        # pinned to a minor in that same major. Other disagreements stay errors.
        restoring_rolling = (
            incoming_default is not None
            and re.fullmatch(r'stable-v?\d+', incoming_default)
            and baseline_default in channels
            and re.fullmatch(re.escape(incoming_default) + r'\.\d+(?:\.\d+)*', baseline_default)
        )
        if baseline_default and not restoring_rolling:
            candidates.add(KonfluxFbcRebaser._resolve_default_channel(channels, baseline_default))
        if len(candidates) != 1 or not candidates.issubset(channels):
            raise ValueError(f'Ambiguous default channel for {package}: {sorted(candidates)}')
        selected_default = candidates.pop()
        if not merged[('olm.channel', package, selected_default)].get('entries'):
            raise ValueError(f'Default channel {package}/{selected_default} has no bundles')
        merged[('olm.package', package, package)]['defaultChannel'] = selected_default
    return [merged[key] for key in sorted(merged)]


class LayeredFbcMerger(KonfluxFbcFragmentMerger):
    """Reuse the FBC image builder with channel-aware content and release metadata."""

    def __init__(
        self,
        *,
        runtime,
        target_version: str,
        registry_auth: str | None,
        fbc_branch: str | None = None,
        force_rebuild: bool = False,
        **kwargs,
    ):
        if not re.fullmatch(r'\d+\.\d+', target_version):
            raise ValueError('OCP target must have MAJOR.MINOR format')
        validate_git_branch(fbc_branch)
        validate_git_remote_url(runtime.data_path)
        if kwargs.get('fbc_git_repo') is not None:
            validate_git_remote_url(kwargs['fbc_git_repo'])
        self.runtime = runtime
        self.target_version = target_version
        self.fbc_branch = fbc_branch
        self.force_rebuild = force_rebuild
        self.product = runtime.product
        self.identity = None
        self.name = None
        self.version = target_version
        self.release = f'{datetime.now(timezone.utc):%Y%m%d%H%M%S%f}.ocp{target_version}'
        self.nvr = None
        self.inputs: list[LayeredFbcInput] = []
        self.catalog: list[dict] = []
        self.provenance = {}
        self.reused_build: dict | None = None
        self.reuse_reason = 'No matching successful unified build'
        self._build_arches: list[str] | None = None
        self.db = KonfluxDb()
        self.db.bind(KonfluxFbcBuildRecord)
        self.bundle_db = KonfluxDb()
        self.bundle_db.bind(KonfluxBundleBuildRecord)
        super().__init__(
            group=runtime.group,
            group_config=runtime.group_config.primitive(),
            working_dir=Path(runtime.working_dir) / 'konflux-fbc-sources',
            registry_auth=registry_auth,
            major_minor_override=tuple(map(int, target_version.split('.'))),
            **kwargs,
        )

    def get_application_name(self, group: str):
        if not self.identity:
            raise ValueError('Prepare the operator inputs before building a unified FBC')
        return self.name.replace('.', '-').replace('_', '-')

    def get_component_name(self, group: str):
        if not self.identity:
            raise ValueError('Prepare the operator inputs before building a unified FBC')
        return self.identity

    def _get_build_arches(self) -> list[str]:
        if self._build_arches is None:
            raise ValueError('Prepare the target architectures before building a unified FBC')
        return self._build_arches

    def _build_settings(self) -> dict:
        return {
            'skip_checks': self.skip_checks,
            'skip_fips_check': self.skip_fips_check,
            'skip_tasks': sorted(
                set(self.skip_tasks) | set(self.group_config.get('konflux', {}).get('skip_tasks', []))
            ),
            'template': self.plr_template,
        }

    def _set_product_identity(self):
        """Name unified outputs using the configured group prefix or product name."""
        product_config = find_product_config(self.product)
        prefix = (product_config.build_data_group_prefix if product_config else None) or self.product
        self.name = f'{prefix}-fbc-unified'
        self.identity = f'{self.name}-{self.target_version}'.replace('.', '-').replace('_', '-')
        self.nvr = f'{self.name}-{self.version}-{self.release}'
        self.working_dir = Path(self.runtime.working_dir) / 'konflux-fbc-sources' / self.identity
        self.fbc_git_branch = self.fbc_branch or f'art-{self.identity}'

    async def _pin_image(self, pullspec: str) -> str:
        info = await util.oc_image_info_for_arch_async(pullspec, registry_config=self.registry_auth)
        digest = info.get('listDigest') or info.get('digest')
        if not digest or not re.fullmatch(r'sha256:[0-9a-f]{64}', digest):
            raise ValueError(f'Cannot determine immutable digest for {pullspec}')
        repository = pullspec.split('@')[0]
        if ':' in repository.rsplit('/', 1)[-1]:
            repository = repository.rsplit(':', 1)[0]
        return f'{repository}@{digest}'

    def _load_group(self, group: str, revision: str | None = None, assembly: str = 'stream') -> tuple[dict, str]:
        validate_git_group_name(group)
        if revision is not None and (not isinstance(revision, str) or not re.fullmatch(r'[0-9a-f]{40}', revision)):
            raise ValueError('Invalid source group revision')
        clone_base = Path(self.runtime.working_dir).resolve() / 'fbc-merge-build-data'
        clone_dir = clone_base / group
        if clone_dir.resolve() != clone_dir or not clone_dir.is_relative_to(clone_base):
            raise ValueError('Source group clone directory escapes its dedicated base')
        # Each source group gets its own clone; never switch the execution runtime's checkout.
        gitdata = GitData(
            data_path=self.runtime.data_path,
            clone_dir=str(clone_dir),
            commitish=revision or group,
            reclone=True,
        )
        loader = BuildDataLoader(
            data_path=self.runtime.data_path,
            clone_dir=gitdata.clone_dir,
            commitish=revision or group,
            build_system='konflux',
            gitdata=gitdata,
        )
        config = loader.load_group_config(assembly=assembly, releases_config=None)
        if config.get('product') != self.product or self.target_version not in config.get('OCP_TARGET_VERSIONS', []):
            raise ValueError(f'{group} does not support product {self.product} on OCP {self.target_version}')
        return config, gitdata.commit_hash

    async def prepare(
        self, builds: tuple[str, ...], assembly_inputs: dict | None = None, image_repo: str | None = None
    ):
        if not builds:
            raise ValueError('At least one FBC build is required')
        if assembly_inputs is not None and not isinstance(assembly_inputs, dict):
            raise ValueError('Assembly provenance must be an object')
        self._build_arches = None
        self._build_arches = await get_target_fbc_arches(
            self.runtime.data_path, self.major_minor_override, self._logger
        )
        self.inputs = []
        self.reused_build = None
        seen = set()
        revisions = {}
        group_selections = {}
        auth = opm.OpmRegistryAuth(self.registry_auth) if self.registry_auth else None
        migrate_level = 'bundle-object-to-csv-metadata' if self.major_minor_override >= (4, 17) else 'none'
        for build in builds:
            requested_pullspec = None
            if '/' in build:
                requested_pullspec = await self._pin_image(build)
                info = await util.oc_image_info_for_arch_async(requested_pullspec, registry_config=self.registry_auth)
                nvr = info['config']['config'].get('Labels', {}).get('com.redhat.art.nvr')
                if not nvr:
                    raise ValueError(f'Missing FBC NVR label on {build}')
            else:
                nvr = build
            # Query across groups: the generic NVR lookup guesses openshift-* for v-prefixed versions.
            record = await anext(
                self.db.search_builds_by_fields(
                    where={'nvr': nvr, 'outcome': str(KonfluxBuildOutcome.SUCCESS)}, limit=1
                ),
                None,
            )
            if not record or extract_ocp_version_from_fbc_nvr(record.nvr) != self.target_version:
                raise ValueError(f'{build} is not a successful FBC for OCP {self.target_version}')
            validate_git_group_name(record.group)
            if not record.rebase_repo_url or not re.fullmatch(r'[0-9a-f]{40}', record.rebase_commitish or ''):
                raise ValueError(f'{build} has no immutable FBC source revision')
            validate_git_remote_url(record.rebase_repo_url)
            source_selection = None
            if assembly_inputs is not None:
                source_selection = assembly_inputs.get(nvr)
                if (
                    not isinstance(source_selection, dict)
                    or source_selection.get('group') != record.group
                    or f"{source_selection.get('operator')}-fbc" != record.name
                    or not isinstance(source_selection.get('group_revision'), str)
                    or not re.fullmatch(r'[0-9a-f]{40}', source_selection['group_revision'])
                    or not isinstance(source_selection.get('assembly'), str)
                    or not re.fullmatch(r'[0-9]+\.[0-9]+\.[0-9]+', source_selection['assembly'])
                ):
                    raise ValueError(f'Invalid assembly provenance for {nvr}')
                selection_key = (source_selection['assembly'], source_selection['group_revision'])
                if record.group in group_selections and group_selections[record.group] != selection_key:
                    raise ValueError(f'Conflicting assembly selections for source group {record.group}')
                group_selections[record.group] = selection_key
            if record.group not in revisions:
                if source_selection is not None:
                    _, revisions[record.group] = await asyncio.to_thread(
                        self._load_group,
                        record.group,
                        revision=source_selection['group_revision'],
                        assembly=source_selection['assembly'],
                    )
                else:
                    _, revisions[record.group] = await asyncio.to_thread(self._load_group, record.group)
            if source_selection is not None and revisions[record.group] != source_selection['group_revision']:
                raise ValueError(f'Resolved source group revision does not match assembly provenance for {nvr}')
            if len(record.bundle_nvrs) != 1:
                raise ValueError(f'{build} must reference exactly one source bundle')
            pinned = await self._pin_image(record.image_pullspec)
            if requested_pullspec and requested_pullspec != pinned:
                raise ValueError(f'{build} does not match its recorded FBC image {pinned}')
            record.image_pullspec = pinned
            bundle_records = await self.bundle_db.get_build_records_by_nvrs(
                record.bundle_nvrs, group=record.group, exclude_large_columns=True
            )
            bundle = bundle_records[0]
            bundle_info = await util.oc_image_info_for_arch_async(
                bundle.image_pullspec, registry_config=self.registry_auth
            )
            labels = bundle_info['config']['config']['Labels']
            package = labels.get('operators.operatorframework.io.bundle.package.v1')
            channels = tuple(
                sorted(set(labels.get('operators.operatorframework.io.bundle.channels.v1', '').split(',')))
            )
            if not package or not channels or any(not channel for channel in channels):
                raise ValueError(f'{bundle.nvr} has missing package or channel labels')
            # The recorded CSV comes from package.yaml's currentCSV, which can differ from the actual CSV.
            bundle_blobs = await opm.render(bundle.image_pullspec, auth=auth, migrate_level=migrate_level)
            if len(bundle_blobs) != 1 or bundle_blobs[0].get('schema') != 'olm.bundle':
                raise ValueError(f'{bundle.nvr}: expected exactly one rendered olm.bundle')
            bundle_blob = bundle_blobs[0]
            if bundle_blob.get('package') != package:
                raise ValueError(f'{bundle.nvr}: rendered bundle package does not match label {package}')
            csv_name = bundle_blob.get('name')
            if not isinstance(csv_name, str) or not csv_name:
                raise ValueError(f'{bundle.nvr}: rendered bundle has no CSV name')
            selection = (record.name, record.group)
            if selection in seen:
                raise ValueError(f'Multiple FBC builds supplied for {selection}')
            seen.add(selection)
            catalog = await opm.render(pinned, auth=auth, migrate_level=migrate_level)
            if {blob['name'] for blob in catalog if blob['schema'] == 'olm.package'} != {package}:
                raise ValueError(f'{build} must contain exactly its source bundle package {package}')
            self.inputs.append(
                LayeredFbcInput(record, bundle, package, channels, catalog, revisions[record.group], csv_name)
            )

        if assembly_inputs is not None:
            if not isinstance(assembly_inputs, dict) or set(assembly_inputs) != {s.record.nvr for s in self.inputs}:
                raise ValueError('Assembly provenance does not match selected FBC builds')
            for source in self.inputs:
                selected = assembly_inputs[source.record.nvr]
                if (
                    selected.get('pullspec') != source.record.image_pullspec
                    or selected['group_revision'] != source.group_revision
                ):
                    raise ValueError(f'Invalid assembly provenance for {source.record.nvr}')

        baseline = await self._pin_image(
            PRODUCTION_INDEX_PULLSPEC_FORMAT.format(
                major=self.major_minor_override[0], minor=self.major_minor_override[1]
            )
        )
        self._set_product_identity()
        self.provenance = {
            'product': self.product,
            'build_data_repo': self.runtime.data_path,
            'operators': sorted({source.package for source in self.inputs}),
            'ocp_target_version': self.target_version,
            'production_index': baseline,
            'execution_group': self.runtime.group,
            'inputs': [
                {
                    'nvr': source.record.nvr,
                    'pullspec': source.record.image_pullspec,
                    'group': source.record.group,
                    'group_revision': source.group_revision,
                    'bundle_nvr': source.bundle.nvr,
                    'bundle_csv_name': source.csv_name,
                    'package': source.package,
                    'channels': list(source.channels),
                }
                for source in sorted(self.inputs, key=lambda source: source.record.nvr)
            ],
        }
        if assembly_inputs is not None:
            for source in self.provenance['inputs']:
                selected = assembly_inputs[source['nvr']]
                source['assembly'] = selected['assembly']
                source['assembly_group_revision'] = selected['group_revision']
            if any('operand_nvrs' in selected for selected in assembly_inputs.values()):
                self.provenance['image_digests'] = await self._resolve_shipment_image_digests(assembly_inputs)

        if image_repo:
            self.reused_build = await self._find_reusable_build(image_repo)
            if self.reused_build:
                self._logger.info('OCP %s plan: Reuse %s', self.target_version, self.reused_build['nvr'])
                return
        self._logger.info('OCP %s plan: Build (%s)', self.target_version, self.reuse_reason)
        baseline_blobs = await opm.render_packages(
            baseline, packages={source.package for source in self.inputs}, auth=auth, migrate_level=migrate_level
        )
        self.catalog = merge_layered_catalogs(baseline_blobs, self.inputs)

    def _read_build_provenance(self, record: KonfluxFbcBuildRecord) -> dict:
        """Read provenance from the immutable source commit recorded for a build."""
        url = urlparse(record.rebase_repo_url)
        if url.scheme != 'https' or url.netloc != 'github.com':
            raise ValueError('Unified FBC provenance requires a GitHub HTTPS source')
        owner, repository = url.path.strip('/').removesuffix('.git').split('/')
        repo = get_github_client_for_org(owner).get_repo(f'{owner}/{repository}')
        return json.loads(repo.get_contents('unified-provenance.json', ref=record.rebase_commitish).decoded_content)

    def _reuse_mismatch(self, record: KonfluxFbcBuildRecord, provenance: dict, image_repo: str) -> str | None:
        if not _pullspec_digest(record.image_pullspec) or record.image_pullspec.split('@')[0] != image_repo:
            return 'output image is missing or uses a different repository'
        if (
            convert_remote_git_to_https(record.rebase_repo_url) != convert_remote_git_to_https(self.fbc_git_repo)
            or not re.fullmatch(r'[0-9a-f]{40}', record.rebase_commitish or '')
            or not record.build_pipeline_url
            or not record.build_id
            or not record.nvr
            or not record.end_time
        ):
            return 'successful build metadata is incomplete or uses a different source repository'
        if sorted(record.arches) != sorted(self._get_build_arches()):
            return 'target architectures changed'
        if sorted(record.bundle_nvrs) != self._get_bundle_nvrs():
            return 'source bundle selection changed'
        for key, expected in self.provenance.items():
            actual = provenance.get(key)
            if key == 'production_index' and isinstance(actual, str) and actual:
                # Keep the original baseline in provenance without requiring the latest index.
                continue
            if key == 'inputs' and isinstance(actual, list):
                actual = sorted(actual, key=lambda item: item['nvr'])
            if actual != expected:
                return f'{key} changed'
        return None

    async def _inspect_reuse_output(self, pullspec: str, go_arch: str) -> dict:
        """Inspect the registry directly; cached metadata cannot prove availability."""
        cmd = ['oc', 'image', 'info', '-o', 'json', f'--filter-by-os={go_arch}']
        if self.registry_auth:
            cmd.append(f'--registry-config={self.registry_auth}')
        cmd.append(pullspec)
        _, stdout, _ = await exectools.cmd_gather_async(cmd, check=True)
        return json.loads(stdout)

    async def _find_reusable_build(self, image_repo: str) -> dict | None:
        """Reuse a successful output with matching release inputs and its original baseline.

        ARTCD calls this inside its product/target lock. A missing, invalid or
        unavailable cache entry falls back to building a new catalog. Native
        PipelineRuns may be pruned; the successful DB record is authoritative.
        Production index changes alone do not require rebuilding; use
        force-rebuild to refresh an otherwise matching catalog.
        """
        if self.force_rebuild:
            self.reuse_reason = 'force-rebuild requested'
            return None
        settings = self._build_settings()
        if (
            settings['skip_checks']
            or settings['skip_fips_check']
            or settings['skip_tasks']
            or self.plr_template != constants.KONFLUX_DEFAULT_FBC_BUILD_PLR_TEMPLATE_URL
        ):
            self.reuse_reason = 'build/check overrides require a fresh build'
            return None
        try:
            async for record in self.db.search_builds_by_fields(
                where={
                    'name': self.name,
                    'group': self.group,
                    'assembly': self.runtime.assembly,
                    'version': self.version,
                    'outcome': str(KonfluxBuildOutcome.SUCCESS),
                    'build_variant': get_build_variant_for_product(self.product).value,
                },
                limit=100,
            ):
                try:
                    provenance = await asyncio.to_thread(self._read_build_provenance, record)
                    mismatch = self._reuse_mismatch(record, provenance, image_repo)
                    if mismatch:
                        self.reuse_reason = mismatch
                        self._logger.info('Cannot reuse %s: %s', record.nvr, mismatch)
                        continue
                    for arch in self._get_build_arches():
                        go_arch = go_arch_for_brew_arch(arch)
                        info = await self._inspect_reuse_output(
                            record.image_pullspec,
                            go_arch=go_arch,
                        )
                        labels = info['config']['config']['Labels']
                        if (
                            (info.get('listDigest') or info.get('digest')) != _pullspec_digest(record.image_pullspec)
                            or info['config'].get('architecture') != go_arch
                            or labels.get('com.redhat.art.nvr') != record.nvr
                            or labels.get('com.redhat.art.name') != self.name
                        ):
                            raise ValueError(f'{arch} output metadata does not match the recorded build')
                    return {
                        'nvr': record.nvr,
                        'application': self.get_application_name(self.group),
                        'component': self.get_component_name(self.group),
                        'source_repo': record.rebase_repo_url,
                        'source_commit': record.rebase_commitish,
                        'pullspec': record.image_pullspec,
                        'build_url': record.build_pipeline_url,
                        'dry_run': self.dry_run,
                        'reused': True,
                        'provenance': provenance,
                        'provenance_url': (
                            f'{record.rebase_repo_url.removesuffix(".git")}/blob/'
                            f'{record.rebase_commitish}/unified-provenance.json'
                        ),
                    }
                except Exception as exc:
                    self.reuse_reason = 'candidate provenance or output could not be verified'
                    self._logger.warning('Cannot reuse %s: %s', record.nvr, exc)
        except Exception as exc:
            self.reuse_reason = 'unified build lookup unavailable'
            self._logger.warning('Cannot look up reusable OCP %s builds: %s', self.target_version, exc)
        return None

    async def _resolve_shipment_image_digests(self, assembly_inputs: dict) -> dict:
        """Map each contributing group's pinned build NVRs to their Konflux image digests.

        Args:
            assembly_inputs: Selected FBC builds with their assembly's effective operand pins.

        Returns:
            Image and bundle digests grouped by their contributing build-data group.

        Raises:
            ValueError: If a required build record lacks a digest or pins disagree.
        """
        operand_nvrs = {}
        records_by_group = {}
        for source in self.inputs:
            group = source.record.group
            pins = set(assembly_inputs[source.record.nvr].get('operand_nvrs', []))
            if not pins or operand_nvrs.setdefault(group, pins) != pins:
                raise ValueError(f'{group}: missing or inconsistent operand pins for unified shipment')
            records_by_group.setdefault(group, {})[source.bundle.nvr] = source.bundle

        image_db = KonfluxDb()
        image_db.bind(KonfluxBuildRecord)
        digests = {}
        for group, pins in operand_nvrs.items():
            records = records_by_group[group]
            for record in await image_db.get_build_records_by_nvrs(
                sorted(pins), where={'group': group, 'engine': Engine.KONFLUX.value}, exclude_large_columns=True
            ):
                records[record.nvr] = record
            digests[group] = {}
            for nvr, record in sorted(records.items()):
                _, _, digest = (record.image_pullspec or '').rpartition('@')
                if not re.fullmatch(r'sha256:[0-9a-f]{64}', digest):
                    raise ValueError(f'{group}: no immutable image digest recorded for {nvr}')
                digests[group][nvr] = digest
        return digests

    async def _render_catalog(self, fragments):
        return self.catalog

    def _get_bundle_nvrs(self) -> list[str]:
        if self.inputs:
            return sorted(source.bundle.nvr for source in self.inputs)
        return sorted(source['bundle_nvr'] for source in self.provenance['inputs'])

    async def _prepare_existing_source(self):
        """Read build metadata from the remote branch without regenerating any files."""
        self._set_product_identity()
        self._logger.warning('Skipping rebase; building existing FBC branch %s', self.fbc_git_branch)
        build_repo = BuildRepo(
            url=self.fbc_git_repo,
            branch=self.fbc_git_branch,
            local_dir=self.working_dir,
            username=self.fbc_git_username,
            password=self.fbc_git_password,
            logger=self._logger,
        )
        # Always fetch the remote branch, even when a previous checkout exists locally.
        await build_repo.ensure_source(upcycle=True, strict=True)
        dockerfile = build_repo.local_dir / 'catalog.Dockerfile'
        provenance_file = build_repo.local_dir / 'unified-provenance.json'
        if not dockerfile.is_file() or not provenance_file.is_file():
            raise ValueError(f'{self.fbc_git_branch} has no unified FBC Dockerfile or provenance; rebase it first')
        provenance = json.loads(provenance_file.read_text())
        dfp = DockerfileParser(str(dockerfile))
        if (
            provenance.get('product') != self.product
            or provenance.get('ocp_target_version') != self.target_version
            or provenance.get('execution_group') != self.group
            or dfp.envs.get('__doozer_group') != self.group
            or dfp.envs.get('__doozer_version') != self.version
            or dfp.labels.get('com.redhat.art.name') != self.name
        ):
            raise ValueError(f'{self.fbc_git_branch} metadata does not match the requested product, target and group')
        release = dfp.envs.get('__doozer_release', '')
        nvr = dfp.labels.get('com.redhat.art.nvr')
        if not release.endswith(f'.ocp{self.target_version}') or nvr != f'{self.name}-{self.version}-{release}':
            raise ValueError(f'{self.fbc_git_branch} has inconsistent unified FBC NVR metadata')
        self.inputs = []
        self.provenance = provenance
        production_snapshot = provenance.get('source_type') in (
            'production-index-only',
            'production-index-with-manual-fixes',
        ) and provenance.get('production_index')
        if (
            not isinstance(provenance.get('inputs'), list)
            or (not provenance['inputs'] and not production_snapshot)
            or self._get_bundle_nvrs()
            != sorted(nvr for nvr in dfp.envs.get('__doozer_bundle_nvrs', '').split(',') if nvr)
        ):
            raise ValueError(f'{self.fbc_git_branch} has inconsistent source bundle metadata')
        await opm.validate(build_repo.local_dir / 'catalog')
        self.release = release
        self.nvr = nvr
        self._build_arches = await get_target_fbc_arches(
            self.runtime.data_path, self.major_minor_override, self._logger
        )
        self.build_source = build_repo

    async def _merge_idms(self, fragments):
        def fetch_mirrors(record):
            url = urlparse(record.rebase_repo_url)
            if url.hostname != 'github.com':
                raise ValueError(f'Unsupported FBC source repository {record.rebase_repo_url}')
            repo_name = url.path.strip('/').removesuffix('.git')
            client = get_github_client_for_org(repo_name.split('/')[0])
            content = client.get_repo(repo_name).get_contents(
                '.tekton/images-mirror-set.yaml', ref=record.rebase_commitish
            )
            return opm.yaml.load(content.decoded_content)

        sources = {}
        for source in self.inputs:
            idms = await asyncio.to_thread(fetch_mirrors, source.record)
            for mirror in (idms or {}).get('spec', {}).get('imageDigestMirrors', []):
                sources.setdefault(mirror['source'], set()).update(mirror['mirrors'])
        return {
            'apiVersion': 'config.openshift.io/v1',
            'kind': 'ImageDigestMirrorSet',
            'metadata': {'name': 'art-unified-fbc-mirror-set'},
            'spec': {
                'imageDigestMirrors': [
                    {'source': source, 'mirrors': sorted(mirrors)} for source, mirrors in sorted(sources.items())
                ]
            },
        }

    async def _prepare_source(self, build_repo: BuildRepo):
        self.build_source = build_repo
        # Replace previous catalog contents and use the package layout required by validate-fbc.
        catalog_dir = build_repo.local_dir / 'catalog'
        for path in catalog_dir.iterdir():
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)
            else:
                path.unlink()
        catalogs = {}
        for blob in self.catalog:
            catalogs.setdefault(_package(blob), []).append(blob)
        for package, blobs in sorted(catalogs.items()):
            package_dir = catalog_dir / package
            package_dir.mkdir()
            with (package_dir / 'catalog.yaml').open('w') as catalog_file:
                opm.yaml.dump_all(blobs, catalog_file)
        dfp = DockerfileParser(str(build_repo.local_dir / 'catalog.Dockerfile'))
        dfp.labels['com.redhat.art.name'] = self.name
        dfp.labels['com.redhat.art.nvr'] = self.nvr
        dfp.envs = {
            '__doozer_group': self.group,
            '__doozer_version': self.version,
            '__doozer_release': self.release,
            '__doozer_bundle_nvrs': ','.join(self._get_bundle_nvrs()),
        }
        (build_repo.local_dir / 'unified-provenance.json').write_text(json.dumps(self.provenance, indent=2) + '\n')

    async def _verify_build(self, build_repo, plr_info, report) -> ECVerificationResult | None:
        policy = resolve_stage_policy(self.product, build_type='unified_fbc')
        if not policy:
            self._logger.info('Skipping FBC Conforma verification: no FBC policy configured for %s', self.product)
            return None
        results = {
            result['name']: result['value'] for result in plr_info.to_dict().get('status', {}).get('results', [])
        }
        if not results.get('IMAGE_URL') or not results.get('IMAGE_DIGEST'):
            raise ValueError(f'Unified FBC PipelineRun {plr_info.name} has no image URL or digest for Conforma')
        return await self._konflux_client.verify_enterprise_contract(
            namespace=self.konflux_namespace,
            application_name=self.get_application_name(self.group),
            component_name=self.get_component_name(self.group),
            image_pullspec=f"{results['IMAGE_URL'].rsplit(':', 1)[0]}@{results['IMAGE_DIGEST']}",
            source_url=build_repo.https_url,
            commit_sha=build_repo.commit_hash,
            ec_policy=policy,
            logger=self._logger,
            on_check_update=report.check_callback('conforma'),
        )

    async def _record_build(self, build_repo, plr_info, outcome, ec_result: ECVerificationResult | None = None):
        plr = plr_info.to_dict()
        status = plr.get('status', {})
        results = {result['name']: result['value'] for result in status.get('results', [])}
        pullspec = None
        if outcome in (KonfluxBuildOutcome.SUCCESS, KonfluxBuildOutcome.ITS_ERROR):
            if not results.get('IMAGE_URL') or not results.get('IMAGE_DIGEST'):
                raise ValueError('Successful unified FBC PipelineRun has no IMAGE_URL or IMAGE_DIGEST')
            pullspec = f"{results['IMAGE_URL'].rsplit(':', 1)[0]}@{results['IMAGE_DIGEST']}"
        record = KonfluxFbcBuildRecord(
            name=self.name,
            group=self.group,
            assembly=self.runtime.assembly,
            version=self.version,
            release=self.release,
            nvr=self.nvr,
            rebase_repo_url=build_repo.https_url,
            rebase_commitish=build_repo.commit_hash,
            source_repo=build_repo.https_url,
            commitish=build_repo.commit_hash,
            outcome=outcome,
            build_id=plr_info.name,
            build_pipeline_url=self._konflux_client.resource_url(plr),
            build_component=self.get_component_name(self.group),
            ec_pipeline_url=ec_result.ec_pipeline_url if ec_result else '',
            image_pullspec=pullspec,
            image_tag=self.nvr if pullspec else None,
            art_job_url=os.environ.get('BUILD_URL', ''),
            bundle_nvrs=self._get_bundle_nvrs(),
            arches=self._get_build_arches(),
            build_variant=get_build_variant_for_product(self.product),
            start_time=datetime.fromisoformat(status['startTime'].replace('Z', '+00:00'))
            if status.get('startTime')
            else datetime.now(timezone.utc),
            end_time=datetime.fromisoformat(status['completionTime'].replace('Z', '+00:00'))
            if status.get('completionTime')
            else None,
        )
        await asyncio.to_thread(self.db.add_build, record)
        if ec_result:
            await record_its_taskruns(ec_result.pipeline_runs, record, self._logger)

    async def _build(self, build_repo, target_index, git_auth_secret):
        if self.dry_run:
            return None
        report = get_reporter().component('fbc', self.identity, display_name=self.name, dry_run=self.dry_run)
        await report.set_status('Pending')
        policy = resolve_stage_policy(self.product, build_type='unified_fbc')
        await report.configure_checks([{'kind': 'conforma', 'name': 'Conforma', 'blocking': True}] if policy else [])
        client = self._konflux_client
        secret = await client.ensure_git_auth_secret(namespace=self.konflux_namespace)
        refresh = asyncio.create_task(client.token_refresh_loop(namespace=self.konflux_namespace))
        try:
            return await super()._build(build_repo, target_index, secret, report=report)
        except Exception as exc:
            await report.failed(str(exc))
            raise
        finally:
            await report.finish_checks()
            refresh.cancel()
            try:
                await refresh
            except asyncio.CancelledError:
                pass
            try:
                await client.delete_git_auth_secret(namespace=self.konflux_namespace)
            except Exception:
                self._logger.exception('Failed to clean up unified FBC git-auth secret')

    async def merge(self, image_repo: str, skip_rebase: bool = False) -> dict:
        if self.reused_build and not skip_rebase and not self.fbc_branch:
            return self.reused_build
        if skip_rebase or self.fbc_branch:
            await self._prepare_existing_source()
            plr_info = await self._build(self.build_source, f'{image_repo}:{self.nvr}', None)
        else:
            plr_info = await self.run(
                [source.record.image_pullspec for source in self.inputs], f'{image_repo}:{self.nvr}'
            )
        result = {
            'nvr': self.nvr,
            'application': self.get_application_name(self.group),
            'component': self.get_component_name(self.group),
            'source_repo': self.build_source.https_url if self.build_source else None,
            'source_commit': self.build_source.commit_hash if self.build_source else None,
            'pullspec': None,
            'build_url': None,
            'dry_run': self.dry_run,
            'reused': False,
            'reuse_reason': self.reuse_reason,
            'provenance': self.provenance,
            'provenance_url': None,
        }
        if plr_info:
            plr = plr_info.to_dict()
            results = {result['name']: result['value'] for result in plr['status']['results']}
            result['pullspec'] = f"{results['IMAGE_URL'].rsplit(':', 1)[0]}@{results['IMAGE_DIGEST']}"
            result['build_url'] = self._konflux_client.resource_url(plr)
            result['provenance_url'] = (
                f'{self.build_source.https_url.removesuffix(".git")}/blob/'
                f'{self.build_source.commit_hash}/unified-provenance.json'
            )
        return result
