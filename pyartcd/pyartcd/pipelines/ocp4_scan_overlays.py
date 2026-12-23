"""Manually scan active overlay assemblies using the existing Konflux scan path."""

import logging
import re
from tempfile import TemporaryDirectory

import click
from artcommonlib import exectools
from artcommonlib.config import BuildDataLoader
from artcommonlib.gitdata import GitData
from artcommonlib.overlay_assemblies import get_overlay_assembly_config, overlay_chain

from pyartcd import constants
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.pipelines.ocp4_scan_konflux import run_scan
from pyartcd.runtime import Runtime

LOGGER = logging.getLogger(__name__)


def discover_overlays(runtime: Runtime, version: str, data_path: str, data_gitref: str):
    """Read group controls and releases from one immutable build-data checkout."""
    group = f'openshift-{version}'
    discovery_root = runtime.working_dir / 'overlay-discovery' / version
    discovery_root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=discovery_root) as clone_dir:
        return _discover_overlays(group, data_path, data_gitref, clone_dir)


def _discover_overlays(group, data_path, data_gitref, clone_dir):
    gitdata = GitData(
        data_path=data_path,
        clone_dir=str(clone_dir),
        commitish=data_gitref or group,
        reclone=True,
    )
    loader = BuildDataLoader(
        data_path=data_path,
        clone_dir=str(clone_dir),
        commitish=gitdata.commit_hash,
        build_system='konflux',
        gitdata=gitdata,
    )
    config = loader.load_group_config(
        assembly=None,
        releases_config=None,
        additional_vars={'runtime_assembly': 'stream', 'release_name': ''},
    )
    if config.get('name') != group:
        raise ValueError(f'Build-data group {config.get("name")} does not match {group}')
    if not get_overlay_assembly_config(group, config).enabled:
        LOGGER.info('%s: overlays are disabled; nothing to scan', group)
        return [], gitdata.commit_hash
    if config.get('assemblies', {}).get('enabled') is not True:
        raise ValueError('Overlay scanning requires assemblies.enabled: true')
    releases = loader.load_releases_config()
    assemblies = []
    for name, entry in releases.get('releases', {}).items():
        definition = entry.get('assembly', {})
        if definition.get('type') == 'overlay':
            overlay_chain(releases, name)
            if definition.get('active', True):
                assemblies.append(name)
    if not re.fullmatch(r'[0-9a-f]{40}', gitdata.commit_hash or ''):
        raise ValueError('Overlay discovery requires a resolved build-data commit')
    return sorted(assemblies), gitdata.commit_hash


async def scan_overlays(
    runtime: Runtime,
    version: str,
    data_path: str,
    data_gitref: str,
    image_list: str,
    skip_rpms: bool,
    ci_kubeconfig: str | None,
    skip_plashet_checks: bool = False,
):
    assemblies, revision = await exectools.to_thread(discover_overlays, runtime, version, data_path, data_gitref)
    if not assemblies:
        LOGGER.info('openshift-%s: no active overlay assemblies to scan', version)
        return
    LOGGER.info('Scanning overlays %s at build-data commit %s', ', '.join(assemblies), revision)
    failed = []
    for assembly in assemblies:
        try:
            await run_scan(
                runtime=runtime,
                version=version,
                assembly=assembly,
                data_path=data_path,
                data_gitref=revision,
                image_list=image_list,
                skip_rpms=skip_rpms,
                rebuild_before=None,
                ci_kubeconfig=ci_kubeconfig,
                skip_plashet_checks=skip_plashet_checks,
            )
        except Exception:
            LOGGER.exception('Overlay scan failed for %s; continuing remaining overlays', assembly)
            failed.append(assembly)
    if failed:
        raise RuntimeError('Overlay scans failed: ' + ', '.join(failed))


@cli.command('beta:konflux:ocp4-scan-overlays')
@click.option('--version', required=True, help='OpenShift version whose active overlays should be scanned')
@click.option('--data-path', default=constants.OCP_BUILD_DATA_PRIVATE_URL, help='Private build-data repository')
@click.option('--data-gitref', default='', help='Build-data branch, tag, or commit; defaults to the group branch')
@click.option('--image-list', default='', help='Optional image filter passed to each overlay scan')
@click.option('--skip-rpms', is_flag=True, help='Skip RPM source checks')
@click.option('--skip-plashet-checks', is_flag=True, help='Skip image and RHCOS RPM freshness checks')
@click.option('--ci-kubeconfig', envvar='KUBECONFIG', help='CI cluster credentials')
@pass_runtime
@click_coroutine
async def ocp4_scan_overlays(
    runtime, version, data_path, data_gitref, image_list, skip_rpms, ci_kubeconfig, skip_plashet_checks=False
):
    if not re.fullmatch(r'[0-9]+\.[0-9]+', version):
        raise click.UsageError('--version must be MAJOR.MINOR')
    await scan_overlays(
        runtime, version, data_path, data_gitref, image_list, skip_rpms, ci_kubeconfig, skip_plashet_checks
    )
