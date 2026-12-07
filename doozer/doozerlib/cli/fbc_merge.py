"""CLI for merging layered-product FBC builds for one OCP target."""

import json
import os
from pathlib import Path

import click
from artcommonlib.git_helper import validate_git_branch, validate_git_remote_url
from artcommonlib.util import resolve_konflux_kubeconfig_by_product, resolve_konflux_namespace_by_product

from doozerlib import constants
from doozerlib.backend.konflux_fbc_merge import LayeredFbcMerger
from doozerlib.cli import cli, click_coroutine, pass_runtime
from doozerlib.runtime import Runtime


@cli.command('beta:fbc:merge-layered', short_help='Build a unified layered-product FBC for one OCP target')
@pass_runtime
@click.option(
    '--fbc-build',
    'builds',
    multiple=True,
    help='Source FBC NVR or pullspec. Repeat for each source version; optional when --fbc-branch is set.',
)
@click.option('--assembly-inputs-file', type=click.Path(exists=True, dir_okay=False), hidden=True)
@click.option('--source-contexts-file', type=click.Path(exists=True, dir_okay=False), hidden=True)
@click.option('--major-minor', required=True, help='Target OCP MAJOR.MINOR version, e.g. 4.20 or 5.0.')
@click.option('--fbc-repo', default=constants.ART_FBC_GIT_REPO, show_default=True)
@click.option('--fbc-branch', help='Build this existing FBC source branch directly; implies --skip-rebase.')
@click.option(
    '--image-repo',
    default=constants.KONFLUX_DEFAULT_FBC_REPO,
    show_default=True,
    help='Push images to the specified repo.',
)
@click.option('--konflux-kubeconfig', type=click.Path())
@click.option('--konflux-context')
@click.option('--konflux-namespace')
@click.option('--registry-auth', type=click.Path(exists=True), envvar='QUAY_AUTH_FILE')
@click.option('--plr-template', default=constants.KONFLUX_DEFAULT_FBC_BUILD_PLR_TEMPLATE_URL)
@click.option('--skip-checks', is_flag=True, help='Skip post-build checks.')
@click.option('--skip-rebase', is_flag=True, help='Build the existing unified FBC source branch without rebasing.')
@click.option('--skip-task', 'skip_tasks', multiple=True)
@click.option('--dry-run', is_flag=True, help='Render and validate locally without remote writes.')
@click.option('--output-file', type=click.Path(dir_okay=False), help='Write the JSON build result to this file.')
@click_coroutine
async def fbc_merge_layered(
    runtime: Runtime,
    builds: tuple[str, ...],
    assembly_inputs_file: str | None,
    source_contexts_file: str | None,
    major_minor: str,
    fbc_repo: str,
    fbc_branch: str | None,
    image_repo: str | None,
    konflux_kubeconfig: str | None,
    konflux_context: str | None,
    konflux_namespace: str | None,
    registry_auth: str | None,
    plr_template: str,
    skip_checks: bool,
    skip_rebase: bool,
    skip_tasks: tuple[str, ...],
    dry_run: bool,
    output_file: str | None,
):
    validate_git_branch(fbc_branch)
    validate_git_remote_url(fbc_repo)
    if not builds and not fbc_branch:
        raise click.ClickException('At least one FBC build is required unless --fbc-branch is set')
    if assembly_inputs_file and (skip_rebase or fbc_branch):
        raise click.ClickException('Assembly inputs cannot be used when skipping rebase')
    if source_contexts_file and (assembly_inputs_file or skip_rebase or fbc_branch):
        raise click.ClickException('Source contexts require normal explicit-input catalog preparation')
    runtime.initialize(build_system='konflux', config_only=True)
    if runtime.product == 'ocp' and not runtime.group.startswith('openshift-') and not runtime.group_config.product:
        runtime.product = runtime.group.split('-')[0]
        runtime.group_config.product = runtime.product
    if runtime.product == 'ocp' or runtime.group.startswith('openshift-'):
        raise click.ClickException('Use beta:fbc:merge for OpenShift FBCs')
    namespace = resolve_konflux_namespace_by_product(runtime.product, konflux_namespace)
    merger = LayeredFbcMerger(
        runtime=runtime,
        target_version=major_minor,
        registry_auth=registry_auth,
        fbc_branch=fbc_branch,
        fbc_git_repo=fbc_repo,
        fbc_git_username=os.environ.get('FBC_GIT_USERNAME'),
        fbc_git_password=os.environ.get('FBC_GIT_PASSWORD'),
        dry_run=dry_run,
        upcycle=runtime.upcycle,
        konflux_namespace=namespace,
        konflux_kubeconfig=resolve_konflux_kubeconfig_by_product(runtime.product, konflux_kubeconfig),
        konflux_context=konflux_context,
        plr_template=plr_template,
        skip_checks=skip_checks,
        skip_tasks=skip_tasks,
    )
    skip_rebase = skip_rebase or bool(fbc_branch)
    if not skip_rebase:
        if assembly_inputs_file:
            inputs = json.loads(Path(assembly_inputs_file).read_text())
            await merger.prepare(builds, assembly_inputs=inputs)
        elif source_contexts_file:
            contexts = json.loads(Path(source_contexts_file).read_text())
            await merger.prepare(builds, source_contexts=contexts)
        else:
            await merger.prepare(builds)
    result = await merger.merge(image_repo, skip_rebase=skip_rebase)
    output = json.dumps(result, indent=2) + '\n'
    if output_file:
        destination = Path(output_file)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(output)
    click.echo(output, nl=False)
