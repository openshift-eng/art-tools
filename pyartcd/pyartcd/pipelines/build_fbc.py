import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

import click
from artcommonlib import exectools
from artcommonlib.build_visibility import BuildVisibility, get_konflux_nvr_visibility
from artcommonlib.pipeline_report import get_reporter
from artcommonlib.product_catalog import get_kubeconfig_env_vars
from artcommonlib.util import resolve_konflux_kubeconfig_by_product, resolve_konflux_namespace_by_product
from artcommonlib.variants import BuildVariant, get_build_variant_for_product

from pyartcd import constants, jenkins, locks
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.fbc_build import generate_fbc_lock_name
from pyartcd.locks import Lock
from pyartcd.record import parse_record_log
from pyartcd.runtime import Runtime
from pyartcd.slack import SlackClient
from pyartcd.util import load_group_config, load_releases_config, private_fixes_git_repo


class BuildFbcPipeline:
    def __init__(
        self,
        runtime: Runtime,
        version: str,
        assembly: str,
        data_path: str,
        data_gitref: str,
        only: str,
        exclude: str,
        operator_nvrs: str,
        fbc_repo: str,
        kubeconfig: str,
        plr_template: str,
        skip_checks: bool,
        skip_tasks: tuple[str, ...] = (),
        reset_to_prod: bool = True,
        prod_registry_auth: Optional[str] = None,
        force: bool = False,
        group: str = '',
        major_minor: Optional[str] = None,
        ignore_locks: bool = False,
        insert_missing_entry: bool = False,
        skip_rebase: bool = False,
    ):
        self.runtime = runtime
        self.version = version
        self.assembly = assembly
        self.group = group
        self.data_path = data_path
        self.data_gitref = data_gitref
        self.only = only
        self.exclude = exclude
        self.operator_nvrs = operator_nvrs
        self.fbc_repo = fbc_repo
        self.kubeconfig = kubeconfig
        self.plr_template = plr_template
        self.skip_rebase = skip_rebase
        self.skip_checks = skip_checks
        self.skip_tasks = skip_tasks
        self.reset_to_prod = reset_to_prod
        self.prod_registry_auth = prod_registry_auth
        self.force = force
        self.major_minor = major_minor
        self.ignore_locks = ignore_locks
        self.insert_missing_entry = insert_missing_entry

        self._logger = logging.getLogger(__name__)
        self._slack_client = runtime.new_slack_client()

    async def _check_production_index_exists(self) -> bool:
        """Check if the production operator index image exists for the target OCP version.

        Returns True if the image exists or the check is inconclusive, False if it clearly does not exist.
        """
        ocp_mm = self.major_minor if self.major_minor else self.version
        parts = ocp_mm.split('.')
        major, minor = parts[0], parts[1]

        index_image = f"registry.redhat.io/redhat/redhat-operator-index:v{major}.{minor}"
        self._logger.info('Checking if production index image exists: %s', index_image)

        cmd = ['skopeo', 'inspect', '--no-tags', f'docker://{index_image}']
        auth = self.prod_registry_auth or os.environ.get('QUAY_AUTH_FILE')
        if auth:
            cmd.extend(['--authfile', auth])

        rc, _, err = await exectools.cmd_gather_async(cmd, check=False)
        if rc != 0:
            self._logger.info('Production index image %s does not exist: %s', index_image, err.strip())
            return False
        return True

    async def run(self):
        await get_reporter().note("Waiting for FBC selection")
        # Bind Slack channel based on product field from group config
        group = f"openshift-{self.version}" if not self.group else self.group
        group_config = await load_group_config(
            group=group, assembly=self.assembly, doozer_data_path=self.data_path, doozer_data_gitref=self.data_gitref
        )
        product = group_config.get('product') or 'ocp'
        build_variant = get_build_variant_for_product(product)
        if product != 'ocp':
            self._slack_client.bind_channel(SlackClient.DEFAULT_CHANNEL_LAYERED_OPERATORS)
        else:
            self._slack_client.bind_channel(self.version)
        self._logger.info('Slack channel bound to %s (product: %s)', self._slack_client.channel, product)

        # Early check: verify the production operator index image exists for the target OCP version.
        # For new OCP versions (e.g. 5.0), neither the index image nor the base images are published yet,
        # which causes all Konflux FBC builds to fail. Exit silently rather than wasting time.
        if not self.skip_rebase and not await self._check_production_index_exists():
            await get_reporter().note(
                'Skipped FBC builds: production operator index image is not available', state='skipped'
            )
            self._logger.info('Production operator index image not available yet. Skipping FBC build.')
            return

        try:
            release_str = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
            self._logger.info('Rebasing and building FBC repo with release %s', release_str)
            build_records = await self._rebase_and_build(
                release=release_str,
                commit_message='Rebase FBC segment with release {}'.format(release_str),
                group_config=group_config,
                build_variant=build_variant,
            )

            # Parse doozer record.log
            self._logger.info('Parsing doozer record.log')
            lines = []
            for record in build_records:
                lines.append(f'{record["fbc_nvr"]} -> {record["bundle_nvrs"]}')
            self._logger.info('Successfully built: %s', '\n'.join(lines))

        except Exception as e:
            self._logger.error('Encountered error: %s', e)
            await self._slack_client.say(
                f'*:heavy_exclamation_mark: Error building FBC for {group} {self.version} assembly {self.assembly}*\n'
            )
            raise

    async def _run_doozer(self, opts: List[str], only: str, exclude: str, build_variant: BuildVariant | None = None):
        # If unspecified, assume it's for openshift
        group = f"openshift-{self.version}" if not self.group else self.group

        cmd = [
            'doozer',
            '--build-system=konflux',
            f'--working-dir={self.runtime.doozer_working}',
            f'--assembly={self.assembly}',
            f'--group={group}{"@" + self.data_gitref if self.data_gitref else ""}',
        ]
        if build_variant is not None:
            cmd.append(f'--variant={build_variant.value}')
        if self.data_path:
            cmd.append(f'--data-path={self.data_path}')
        if only:
            cmd.append(f'--images={only}')
        if exclude:
            cmd.append(f'--exclude={exclude}')
        cmd += opts
        self._logger.info(f'Running doozer command: {" ".join(cmd)}')
        await exectools.cmd_assert_async(cmd)

    async def _rebase_and_build(
        self,
        release: str,
        commit_message: str,
        group_config: dict,
        build_variant: BuildVariant | None = None,
    ):
        doozer_opts = [
            'beta:fbc:rebase-and-build',
            '--version',
            self.version,
            '--release',
            release,
            '--message',
            commit_message,
        ]
        if self.runtime.dry_run:
            doozer_opts.append('--dry-run')
        if self.fbc_repo:
            doozer_opts.extend(['--fbc-repo', self.fbc_repo])
        product = group_config.get('product') or 'ocp'

        # Set namespace based on product
        namespace = resolve_konflux_namespace_by_product(product)
        doozer_opts.extend(['--konflux-namespace', namespace])

        # Use kubeconfig from CLI parameter or product-specific environment variable
        final_kubeconfig = resolve_konflux_kubeconfig_by_product(product, self.kubeconfig)
        if not final_kubeconfig:
            available_env_vars = get_kubeconfig_env_vars()
            raise ValueError(
                f"Kubeconfig required for Konflux builds. Provide --kubeconfig parameter or set one of: {', '.join(available_env_vars)}"
            )

        doozer_opts.extend(['--konflux-kubeconfig', final_kubeconfig])
        if self.plr_template:
            plr_template_owner, plr_template_branch = (
                self.plr_template.split("@") if self.plr_template else ["openshift-priv", "main"]
            )
            plr_template_url = constants.KONFLUX_FBC_BUILD_PLR_TEMPLATE_URL_FORMAT.format(
                owner=plr_template_owner, branch_name=plr_template_branch
            )
            doozer_opts.extend(['--plr-template', plr_template_url])
        if self.skip_rebase:
            doozer_opts.append('--skip-rebase')
        if self.skip_checks:
            doozer_opts.append('--skip-checks')
        for task_name in self.skip_tasks:
            doozer_opts.extend(['--skip-task', task_name])
        if self.reset_to_prod:
            doozer_opts.append('--reset-to-prod')
        else:
            doozer_opts.append('--no-reset-to-prod')
        if self.prod_registry_auth:
            doozer_opts.extend(['--prod-registry-auth', self.prod_registry_auth])
        if self.force:
            doozer_opts.append('--force')
        if self.major_minor:
            doozer_opts.extend(['--major-minor', self.major_minor])
        if self.insert_missing_entry:
            doozer_opts.append('--insert-missing-entry')
        selectors = self.operator_nvrs.split(',') if self.operator_nvrs else []
        if any('=' in selector for selector in selectors):
            if not all(selector.count('=') == 1 for selector in selectors):
                raise ValueError("Every exact bundle selection must be OPERATOR_NVR=BUNDLE_NVR")
            operators, bundles = zip(*(selector.split('=', 1) for selector in selectors), strict=True)
            visibilities = {get_konflux_nvr_visibility(bundle) for bundle in bundles}
            if visibilities == {BuildVisibility.PRIVATE}:
                group = self.group or f"openshift-{self.version}"
                private_repo = private_fixes_git_repo(group, self.assembly, group_config)
                if not private_repo and self.assembly not in ('stream', 'test'):
                    group_ref = group + (f'@{self.data_gitref}' if self.data_gitref else '')
                    releases = await load_releases_config(group_ref, self.data_path)
                    definition = (releases or {}).get('releases', {}).get(self.assembly, {}).get('assembly', {})
                    if definition.get('type') == 'overlay':
                        private_repo = group_config.get('konflux', {}).get('private_fixes_git_repo')
                if not private_repo:
                    raise ValueError("Private fixes require a configured private Git repository")
                doozer_opts.extend(['--private-fixes', '--fbc-repo', private_repo])
            elif visibilities != {BuildVisibility.PUBLIC}:
                raise ValueError("An FBC build requires bundles with the same visibility")
            for bundle in bundles:
                doozer_opts.extend(['--bundle-nvr', bundle])
            doozer_opts.extend(['--', *operators])
        else:
            doozer_opts.extend(selectors)
        try:
            await self._run_doozer(doozer_opts, only=self.only, exclude=self.exclude, build_variant=build_variant)
        finally:
            # Parse both rebase and build records from the combined operation
            successful_rebase_records, failed_rebase_records = await self._parse_record_log('rebase_fbc_konflux')
            successful_build_records, failed_build_records = await self._parse_record_log('build_fbc_konflux')

            self._logger.info(
                'Successfully rebased: %s', ', '.join([str(entry['name']) for entry in successful_rebase_records])
            )
            if failed_rebase_records:
                self._logger.error(
                    'Failed to rebase: %s', ', '.join([str(entry['name']) for entry in failed_rebase_records])
                )

            self._logger.info(
                'Successfully built: %s', ', '.join([str(entry['name']) for entry in successful_build_records])
            )
            if failed_build_records:
                self._logger.error(
                    'Failed to build: %s', ', '.join([str(entry['name']) for entry in failed_build_records])
                )

        return successful_build_records

    async def _parse_record_log(self, entry_type: str):
        record_log_path = Path(self.runtime.doozer_working, 'record.log')
        if not record_log_path.exists():
            raise FileNotFoundError('record.log not found')
        with record_log_path.open() as file:
            record_log = parse_record_log(file)
        entries = record_log.get(entry_type, [])
        successful_records = [entry for entry in entries if entry and int(str(entry['status'])) == 0]
        failed_records = [entry for entry in entries if entry and int(str(entry['status'])) != 0]
        return successful_records, failed_records


@cli.command('build-fbc', help='Rebase and build FBC segments for OLM operators')
@click.option('--version', required=True, help='OCP version')
@click.option('--assembly', required=True, help='Assembly name')
@click.option(
    '--data-path',
    required=False,
    default=constants.OCP_BUILD_DATA_URL,
    help='ocp-build-data fork to use (e.g. assembly definition in your own fork)',
)
@click.option(
    "-g",
    "--group",
    metavar='NAME',
    required=True,
    help="The group of components on which to operate. e.g. openshift-4.9",
)
@click.option('--data-gitref', required=False, help='(Optional) Doozer data path git [branch / tag / sha] to use')
@click.option(
    '--only',
    required=False,
    help='(Optional) List **only** the operators you want to build, everything else gets ignored.\n'
    'Format: Comma and/or space separated list of brew packages (e.g.: cluster-nfd-operator-container)\n'
    'Leave empty to build all (except EXCLUDE, if defined)',
)
@click.option(
    '--exclude',
    required=False,
    help='(Optional) List the operators you **don\'t** want to build, everything else gets built.\n'
    'Format: Comma and/or space separated list of brew packages (e.g.: cluster-nfd-operator-container)\n'
    'Leave empty to build all (or ONLY, if defined)',
)
@click.option(
    '--operator-nvrs',
    required=False,
    help='(Optional) List **only** the operator NVRs you want to build FBC segments for, everything else '
    'gets ignored. The operators should not be mode:disabled/wip in ocp-build-data',
)
@click.option('--fbc-repo', required=False, default='', help='(Optional) URL of the FBC repository')
@click.option("--kubeconfig", required=False, help="Path to kubeconfig file to use for Konflux cluster connections")
@click.option(
    '--plr-template',
    required=False,
    default='',
    help='Override the Pipeline Run template commit from openshift-priv/art-konflux-template; format: <owner>@<branch>',
)
@click.option(
    "--skip-rebase", is_flag=True, help="Build existing FBC source without resetting to production or rebasing"
)
@click.option("--skip-checks", is_flag=True, help="Skip all post build checks in the FBC build pipeline")
@click.option(
    '--skip-task',
    'skip_tasks',
    multiple=True,
    help='Remove a named Tekton task from the PipelineRun. Repeatable (e.g. --skip-task clair-scan --skip-task sast-snyk-check).',
)
@click.option(
    "--reset-to-prod/--no-reset-to-prod", is_flag=True, help="Reset FBC builds to the latest production version"
)
@click.option(
    "--prod-registry-auth",
    metavar='PATH',
    help="The registry authentication file to use for the production index image.",
)
@click.option("--force", is_flag=True, help="Force rebase and build even if already up-to-date")
@click.option(
    "--major-minor",
    metavar='MAJOR.MINOR',
    help="Override the MAJOR.MINOR version from group config (e.g. 4.17).",
)
@click.option(
    '--ignore-locks',
    is_flag=True,
    default=False,
    help='Do not wait for other FBC builds in this group to complete (use only if you know they will not conflict)',
)
@click.option(
    '--insert-missing-entry',
    is_flag=True,
    default=False,
    help='Insert the new bundle entry in version order instead of appending. Use this to fix missing entries that were removed from the catalog.',
)
@pass_runtime
@click_coroutine
async def build_fbc(
    runtime: Runtime,
    version: str,
    assembly: str,
    data_path: str,
    data_gitref: str,
    only: str,
    exclude: str,
    operator_nvrs: str,
    fbc_repo: str,
    kubeconfig: str,
    plr_template: str,
    skip_checks: bool,
    skip_tasks: tuple,
    reset_to_prod: bool,
    prod_registry_auth: Optional[str],
    force: bool,
    group: str,
    major_minor: Optional[str],
    ignore_locks: bool,
    insert_missing_entry: bool,
    skip_rebase: bool,
):
    # Validate that --major-minor is provided for non-OpenShift groups
    if not group.startswith('openshift-') and not major_minor:
        raise click.BadParameter(f"--major-minor is required for non-OpenShift group '{group}'")

    pipeline = BuildFbcPipeline(
        runtime=runtime,
        version=version,
        assembly=assembly,
        data_path=data_path,
        data_gitref=data_gitref,
        only=only,
        exclude=exclude,
        operator_nvrs=operator_nvrs,
        fbc_repo=fbc_repo,
        kubeconfig=kubeconfig,
        plr_template=plr_template,
        skip_checks=skip_checks,
        skip_tasks=skip_tasks,
        reset_to_prod=reset_to_prod,
        prod_registry_auth=prod_registry_auth,
        force=force,
        group=group,
        major_minor=major_minor,
        ignore_locks=ignore_locks,
        insert_missing_entry=insert_missing_entry,
        skip_rebase=skip_rebase,
    )

    lock_identifier = jenkins.get_build_path_or_random()

    if ignore_locks:
        await pipeline.run()
    else:
        # Generate appropriate lock name based on group type (includes OCP version for non-OpenShift groups)
        lock_name = generate_fbc_lock_name(
            group=group,
            target_version=major_minor,
        )

        await locks.run_with_lock(
            coro=pipeline.run(),
            lock=Lock.FBC_BUILD,
            lock_name=lock_name,
            lock_id=lock_identifier,
        )
