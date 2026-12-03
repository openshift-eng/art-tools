"""Plan single-group catalog merges and recover their immutable operator inputs."""

import asyncio
import copy
import json
import os
import re
from dataclasses import dataclass
from urllib.parse import urlparse

from artcommonlib import exectools
from artcommonlib.github_auth import build_git_auth_env, get_github_client_for_org
from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxFbcBuildRecord
from artcommonlib.konflux.konflux_db import KonfluxDb
from artcommonlib.product_catalog import find_product_config
from artcommonlib.rpm_utils import parse_nvr
from artcommonlib.util import oc_image_info_for_arch_async, split_git_url
from elliottlib.shipment_model import Snapshot, SnapshotSpec

from pyartcd.fbc_util import extract_ocp_version_from_nvr
from pyartcd.git import GitRepository
from pyartcd.lp_fbc import assembly_fbc_records
from pyartcd.lp_shipment import resolve_shipment_release_plans
from pyartcd.util import load_group_config


@dataclass(frozen=True)
class FbcMergeContext:
    """Effective single-assembly configuration and its remote build-data snapshot."""

    gitref: str | None
    config: dict


async def resolve_fbc_merge_context(runtime, group, assembly, data_path, data_gitref=None) -> FbcMergeContext:
    """Pin remote configuration reads and preserve local working-tree semantics."""
    parsed = urlparse(data_path)
    local = parsed.scheme == 'file' or (not parsed.scheme and ':' not in parsed.path)
    revision = data_gitref
    if not local:
        repo = GitRepository(runtime.working_dir / 'fbc-merge-config', dry_run=runtime.dry_run)
        await repo.setup(data_path)
        await repo.fetch_switch_branch(group, upstream_ref=data_gitref or group)
        _, revision, _ = await exectools.cmd_gather_async(['git', '-C', str(repo._directory), 'rev-parse', 'HEAD'])
        revision = revision.strip()
        if not re.fullmatch(r'[0-9a-f]{40}', revision):
            raise ValueError('Cannot resolve immutable build-data revision for FBC combination')
    config = await load_group_config(group, assembly, None, data_path, revision)
    return FbcMergeContext(revision, config)


async def resolve_fbc_release_plans(runtime, repo, pull_url, create_mr, product) -> tuple[str, str]:
    """Require both combined-catalog RP mappings before catalog builds, including local runs."""
    if not create_mr:
        repo = GitRepository(runtime.working_dir / 'shipment-data-read', dry_run=runtime.dry_run)
        token = os.getenv('GITLAB_TOKEN')
        auth = {'origin': build_git_auth_env(token, username='oauth2')} if token else None
        await repo.setup(pull_url, remote_auth_envs=auth)
        await repo.fetch_switch_branch('main')
    application = unified_fbc_application(product)
    plans = resolve_shipment_release_plans(repo, application)
    if any(plan.strip().casefold() in {'n/a', 'skipped'} for plan in plans):
        raise ValueError(
            f'Unified FBC stage/prod releasePlan must be registered for {application!r} '
            f'in {repo._directory / "config.yaml"}; unresolved or skipped plans cannot be used for a merge'
        )
    return tuple(plan.strip() for plan in plans)


def validate_fbc_merge_context(context: FbcMergeContext, group, product, targets) -> None:
    """Validate every target against the same named assembly configuration."""
    unsupported = set(targets) - set(context.config.get('OCP_TARGET_VERSIONS', []))
    if (context.config.get('product') or group.split('-')[0]) != product or unsupported:
        raise ValueError(f'{group} does not support product {product} on OCP {sorted(unsupported)}')


async def merge_fbc_catalogs(runtime, group, assembly, product, targets, data_path, data_gitref=None) -> dict:
    """Combine a single assembly's operator catalogs, returning exact built snapshots.

    This is build-only and deliberately does not select the multi-assembly
    shipment workflow. Dry runs return no snapshots because no digest exists.
    """
    from pyartcd.pipelines.merge_layered_fbc import MergeLayeredFbcPipeline

    merged = {}
    for target, sources in targets.items():
        worker_runtime = copy.copy(runtime)
        worker_runtime.working_dir = runtime.working_dir / f'unified-fbc-ocp-{target}'
        worker_runtime.working_dir.mkdir(parents=True, exist_ok=True)
        worker_runtime.doozer_working = str(worker_runtime.working_dir / 'doozer-working')
        result = await MergeLayeredFbcPipeline(
            worker_runtime,
            ocp_target_version=target,
            fbc_builds=tuple(pullspec for _, pullspec in sources),
            product=product,
            data_path=data_path,
            data_gitref=data_gitref,
            source_assembly=assembly,
            registry_auth=os.getenv('QUAY_AUTH_FILE'),
            create_mr=False,
        ).run()
        if runtime.dry_run:
            continue
        application = unified_fbc_application(product)
        if (
            result.get('dry_run')
            or result.get('application') != application
            or result.get('component') != f'{application}-{target}'.replace('.', '-')
            or not result.get('nvr')
            or parse_nvr(result['nvr'])['name'] != application
            or extract_ocp_version_from_nvr(result['nvr']) != target
            or not result.get('source_repo')
            or not re.fullmatch(r'[0-9a-f]{40}', result.get('source_commit') or '')
            or not result.get('build_url')
            or not re.fullmatch(r'[^@\s]+/[^@:/\s]+@sha256:[0-9a-f]{64}', result.get('pullspec') or '')
        ):
            raise ValueError(f'Incomplete or mismatched unified FBC result for OCP {target}')
        expected = {(nvr, pullspec, group) for nvr, pullspec in sources}
        provenance = result.get('provenance') or {}
        actual = {(source['nvr'], source['pullspec'], source['group']) for source in provenance.get('inputs', [])}
        if provenance.get('product') != product or provenance.get('ocp_target_version') != target or actual != expected:
            raise ValueError(f'Unified FBC provenance does not match requested inputs for OCP {target}')
        merged[result['nvr']] = Snapshot(
            nvrs=[result['nvr']],
            spec=SnapshotSpec(
                application=application,
                components=[
                    {
                        'name': result['component'],
                        'containerImage': result['pullspec'],
                        'source': {'git': {'url': result['source_repo'], 'revision': result['source_commit']}},
                    }
                ],
            ),
        )
    return merged


def unified_fbc_application(product: str) -> str:
    """Use the same product prefix as the unified catalog builder."""
    config = find_product_config(product)
    return f'{(config.build_data_group_prefix if config else None) or product}-fbc-unified'


def fbc_merge_targets(nvrs: list[str], pullspecs: list[str]) -> dict[str, list[tuple[str, str]]]:
    """Select targets containing multiple operators, rejecting ambiguous inputs."""
    if len(nvrs) != len(pullspecs):
        raise ValueError('Cannot match source FBC NVRs to pullspecs')
    targets = {}
    identities = set()
    for nvr, pullspec in zip(nvrs, pullspecs):
        name = parse_nvr(nvr)['name']
        target = extract_ocp_version_from_nvr(nvr)
        if not target or not name.endswith('-fbc'):
            raise ValueError(f'Cannot determine source operator and OCP target for {nvr}')
        identity = (target, name)
        if identity in identities:
            raise ValueError(f'Duplicate source FBC for {name} on OCP {target}')
        identities.add(identity)
        targets.setdefault(target, []).append((nvr, pullspec))
    return {target: sources for target, sources in sorted(targets.items()) if len(sources) > 1}


def source_fbc_records(assembly, sources, operand_nvrs, *, ignore_patch_version=False, auto_version=False) -> dict:
    """Retain original operator inputs, allowing targets with different operator sets."""
    by_target = {}
    for nvr, pullspec in sources:
        by_target.setdefault(extract_ocp_version_from_nvr(nvr), []).append((nvr, pullspec))
    records = {}
    for inputs in by_target.values():
        records.update(
            assembly_fbc_records(
                assembly,
                [nvr for nvr, _ in inputs],
                [pullspec for _, pullspec in inputs],
                operand_nvrs,
                ignore_patch_version=ignore_patch_version,
                skip_nvr_version_check=auto_version,
                require_operand_pins=False,
            )
        )
    return records


async def validated_fbc_record(nvr: str, pullspec: str, group: str, registry_auth: str | None):
    """Require a successful build in the requested group matching the supplied digest."""
    db = KonfluxDb()
    db.bind(KonfluxFbcBuildRecord)
    records = await db.get_build_records_by_nvrs(
        [nvr], where={'group': group}, outcome=KonfluxBuildOutcome.SUCCESS, strict=True
    )
    record = records[0]
    if record.nvr != nvr or record.group != group or str(record.outcome) != str(KonfluxBuildOutcome.SUCCESS):
        raise ValueError(f'{nvr} is not a successful FBC in {group}')
    if not record.image_pullspec:
        raise ValueError(f'{nvr} has no recorded FBC image')
    info = await oc_image_info_for_arch_async(record.image_pullspec, registry_config=registry_auth)
    digest = info.get('listDigest') or info.get('digest')
    if not digest or digest != pullspec.rsplit('@', 1)[-1]:
        raise ValueError(f'{pullspec} does not match successful FBC {nvr} in {group}')
    recorded_pullspec = _repository_digest(record.image_pullspec, digest)
    if pullspec != recorded_pullspec:
        raise ValueError(
            f'Mirrored FBC repositories are not supported for combination: {pullspec}; use {recorded_pullspec}'
        )
    return record


def _repository_digest(pullspec: str, digest: str) -> str:
    repository = pullspec.split('@')[0]
    if ':' in repository.rsplit('/', 1)[-1]:
        repository = repository.rsplit(':', 1)[0]
    return f'{repository}@{digest}'


async def pin_fbc_pullspec(pullspec: str, registry_auth: str | None) -> str:
    """Pin a catalog input before trusting its committed provenance."""
    info = await oc_image_info_for_arch_async(pullspec, registry_config=registry_auth)
    digest = info.get('listDigest') or info.get('digest')
    if not digest or not re.fullmatch(r'sha256:[0-9a-f]{64}', digest):
        raise ValueError(f'Cannot determine immutable FBC digest for {pullspec}')
    return _repository_digest(pullspec, digest)


async def combined_fbc_sources(nvr, pullspec, group, registry_auth, *, product=None, single_group=False):
    """Recover validated original operators from a combined catalog's pinned source commit.

    Single-assembly releases restrict every input to their own group. The
    multi-stream consumer may expand several groups, keeping each source's
    assembly/configuration identity separate from shipment contributor records.
    """
    record = await validated_fbc_record(nvr, pullspec, group, registry_auth)
    if not record.rebase_repo_url or not re.fullmatch(r'[0-9a-f]{40}', record.rebase_commitish or ''):
        raise ValueError(f'{nvr} has no immutable unified source revision')

    def read_provenance():
        host, owner, repo = split_git_url(record.rebase_repo_url)
        if host != 'github.com':
            raise ValueError(f'Unsupported FBC source repository {record.rebase_repo_url}')
        return json.loads(
            get_github_client_for_org(owner)
            .get_repo(f'{owner}/{repo}')
            .get_contents('unified-provenance.json', ref=record.rebase_commitish)
            .decoded_content
        )

    provenance = await asyncio.to_thread(read_provenance)
    target = extract_ocp_version_from_nvr(nvr)
    resolved_product = provenance.get('product') if isinstance(provenance, dict) else None
    if (
        not isinstance(resolved_product, str)
        or not resolved_product
        or resolved_product == 'ocp'
        or (product and resolved_product != product)
        or parse_nvr(nvr)['name'] != unified_fbc_application(resolved_product)
        or not target
        or provenance.get('ocp_target_version') != target
        or not isinstance(provenance.get('inputs'), list)
        or not provenance['inputs']
    ):
        raise ValueError(f'{nvr} has incompatible unified FBC provenance')
    sources = []
    for source in provenance['inputs']:
        if not isinstance(source, dict):
            raise ValueError(f'{nvr} has malformed operator provenance')
        source_nvr, source_pullspec = source.get('nvr'), source.get('pullspec')
        source_group = source.get('group')
        if (
            not isinstance(source_nvr, str)
            or not isinstance(source_group, str)
            or not source_group
            or (single_group and source_group != group)
            or extract_ocp_version_from_nvr(source_nvr) != target
            or not parse_nvr(source_nvr)['name'].endswith('-fbc')
            or not isinstance(source_pullspec, str)
            or not re.fullmatch(r'[^@\s]+@sha256:[0-9a-f]{64}', source_pullspec)
        ):
            raise ValueError(f'{nvr} contains an incompatible source group or OCP target')
        await validated_fbc_record(source_nvr, source_pullspec, source_group, registry_auth)
        assembly = source.get('assembly')
        if not assembly and source_group == group:
            assembly = getattr(record, 'assembly', None)
        if assembly is not None and (not isinstance(assembly, str) or not re.fullmatch(r'[A-Za-z0-9_.-]+', assembly)):
            raise ValueError(f'{nvr} has an invalid source assembly for {source_nvr}')
        sources.append({**source, 'assembly': assembly or 'stream'})
    return resolved_product, sources


async def original_fbc_inputs(
    nvrs: list[str], pullspecs: list[str], group: str, product: str, registry_auth: str | None
) -> tuple[list[str], list[str]]:
    """Expand single-assembly basis catalogs without losing their original operator inputs."""
    if len(nvrs) != len(pullspecs):
        raise ValueError('Cannot match FBC NVRs to pullspecs')
    sources = []
    for nvr, pullspec in zip(nvrs, pullspecs):
        if not parse_nvr(nvr)['name'].endswith('-fbc-unified'):
            sources.append((nvr, pullspec))
            continue
        _, expanded = await combined_fbc_sources(
            nvr, pullspec, group, registry_auth, product=product, single_group=True
        )
        sources.extend((source['nvr'], source['pullspec']) for source in expanded)
    return [nvr for nvr, _ in sources], [pullspec for _, pullspec in sources]
