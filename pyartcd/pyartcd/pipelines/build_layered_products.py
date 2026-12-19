import logging
import os
import sys
import traceback
from pathlib import Path
from typing import List, Optional

import click
import yaml
from artcommonlib import exectools
from artcommonlib.build_priority import load_build_priority_policy, resolve_image_build_priority
from artcommonlib.build_visibility import get_konflux_nvr_visibility, is_nvr_embargoed
from artcommonlib.image_version import get_image_build_ordering
from artcommonlib.pipeline_report import get_reporter
from artcommonlib.product_catalog import get_kubeconfig_env_vars
from artcommonlib.util import (
    product_version_from_group_name,
    resolve_konflux_kubeconfig_by_product,
    resolve_konflux_namespace_by_product,
)
from artcommonlib.variants import BuildVariant, get_build_variant_for_product
from doozerlib.constants import KONFLUX_DEFAULT_IMAGE_REPO
from semver import VersionInfo

from pyartcd import constants, jenkins, locks, oc, tekton
from pyartcd import record as record_util
from pyartcd.build_strategy import BuildStrategy
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.counter_models import BuildFailCounterContext, RebaseCounterContext
from pyartcd.locks import Lock
from pyartcd.runtime import Runtime
from pyartcd.util import (
    default_release_suffix,
    increment_fail_counter,
    load_group_config,
    private_fixes_git_repo,
    reset_fail_counter,
    resolve_build_version,
    update_build_fail_counters,
    update_rebase_fail_counters,
)


class BuildLayeredProductsPipeline:
    """Rebase and build layered products for an assembly"""

    def __init__(
        self,
        runtime: Runtime,
        group: str,
        version: Optional[str],
        assembly: str,
        image_list: str,
        data_path: str,
        skip_bundle_build: bool,
        image_build_strategy: str = 'only',
        skip_rebase: bool = False,
        kubeconfig: Optional[str] = None,
        data_gitref: Optional[str] = None,
        network_mode: Optional[str] = None,
        plr_template: Optional[str] = None,
        skip_ec_verify: bool = False,
        skip_custom_its: bool = False,
        logger: Optional[logging.Logger] = None,
        payload: Optional[str] = None,
    ):
        self.runtime = runtime
        self.group = group
        self.version = version
        self.assembly = assembly
        self.image_list = image_list or ''
        self.image_build_strategy = BuildStrategy(image_build_strategy)
        self.skip_bundle_build = skip_bundle_build
        self.skip_rebase = skip_rebase
        self.kubeconfig = kubeconfig
        self.data_gitref = data_gitref
        self.network_mode = network_mode
        self.plr_template = plr_template
        self.skip_ec_verify = skip_ec_verify
        self.skip_custom_its = skip_custom_its
        self.payload = payload.strip() if payload is not None else None
        self._build_args: dict[str, str] = {}
        self._logger = logger or runtime.logger
        # Operator NVRs that were dropped from the bundle build trigger because they are embargoed.
        # The caller uses this to mark the Jenkins job UNSTABLE instead of a plain SUCCESS.
        self.embargoed_operators_skipped: List[str] = []
        self.private_fixes_enabled = False

        if self.image_build_strategy == BuildStrategy.ALL and self.image_list:
            raise ValueError("image_list must be empty when image_build_strategy is 'all'")
        if self.image_build_strategy == BuildStrategy.ONLY and not self.image_list:
            raise ValueError("image_list is required when image_build_strategy is 'only'")

        self._working_dir = self.runtime.working_dir.absolute()

        # sets environment variables for Doozer
        self._doozer_env_vars = os.environ.copy()
        self._doozer_env_vars["DOOZER_WORKING_DIR"] = str(self._working_dir / "doozer-working")

        if not data_path:
            data_path = (
                self.runtime.config.get("build_config", {}).get("ocp_build_data_url") or constants.OCP_BUILD_DATA_URL
            )
        if data_path:
            self._doozer_env_vars["DOOZER_DATA_PATH"] = data_path

        if not tekton.is_tekton_context():
            jenkins.init_jenkins()
            if self.assembly.lower() == "test":
                jenkins.update_title(" [TEST]")

    def trigger_bundle_build(self):
        if self.skip_bundle_build:
            self._logger.warning("Skipping bundle build step because --skip-bundle-build flag is set")
            return

        record_log = self.parse_record_log()
        if not record_log:
            self._logger.warning('record.log not found, skipping bundle build')
            return

        try:
            records = record_log.get('image_build_konflux', [])
            if not self.runtime.dry_run and tekton.is_tekton_context():
                has_operator = any(record.get('has_olm_bundle') == '1' for record in records)
                # Only a complete, explicit image selection can prove an operand-only build.
                requested = {name.strip() for name in self.image_list.split(',') if name.strip()}
                only_operands = (
                    self.image_build_strategy == BuildStrategy.ONLY
                    and requested
                    and requested <= {record.get('name') for record in records}
                    and all(
                        record.get('has_olm_bundle') == '0'
                        and record.get('status') == '0'
                        and record.get('nvrs') not in (None, '', 'n/a')
                        for record in records
                    )
                )
                if has_operator or only_operands:
                    tekton.annotate_current_pipelinerun(
                        {"art.openshift.io/has-olm-operators": "true" if has_operator else "false"}
                    )

            operator_nvrs = []
            for record in records:
                if record['has_olm_bundle'] == '1' and record['status'] == '0' and record.get('nvrs', None):
                    operator_nvrs.append(record['nvrs'].split(',')[0])

            # Embargoed operators should not have a public bundle built for them. Drop them from
            # the trigger; the previous public bundle remains the latest until a public rebuild
            # happens. The caller marks the Jenkins job UNSTABLE when this list is non-empty.
            eligible_nvrs = []
            for nvr in operator_nvrs:
                try:
                    if self.private_fixes_enabled:
                        get_konflux_nvr_visibility(nvr)
                        eligible_nvrs.append(nvr)
                        continue
                    embargoed = is_nvr_embargoed(nvr)
                except ValueError:
                    # is_nvr_embargoed() raises when the NVR's embargo status is ambiguous
                    # (e.g. it matches more than one visibility suffix). Treat that the same
                    # as embargoed: don't guess, just skip the bundle trigger and warn.
                    self._logger.exception(
                        'Unable to determine visibility for operator NVR %s; skipping bundle build trigger for it.',
                        nvr,
                    )
                    self.embargoed_operators_skipped.append(nvr)
                    continue
                if embargoed:
                    self._logger.warning(
                        'Operator NVR %s is embargoed; skipping bundle build trigger for it. '
                        'The previous public bundle will remain the latest until a public rebuild.',
                        nvr,
                    )
                    self.embargoed_operators_skipped.append(nvr)
                else:
                    eligible_nvrs.append(nvr)
            operator_nvrs = eligible_nvrs

            if operator_nvrs:
                if tekton.is_tekton_context():
                    created_name = tekton.start_pipeline_run(
                        pipeline_name="olm-bundle-konflux",
                        params={
                            "version": self.version,
                            "assembly": self.assembly,
                            "group": self.group,
                            "operator-nvrs": ",".join(operator_nvrs),
                            "data-path": self._doozer_env_vars["DOOZER_DATA_PATH"] or '',
                            "data-gitref": self.data_gitref or '',
                        },
                    )
                    if created_name:
                        tekton.annotate_current_pipelinerun(
                            {
                                "art.openshift.io/triggered-olm-bundle-konflux": created_name,
                            }
                        )
                else:
                    propagate_params = jenkins.get_propagatable_params()
                    jenkins.start_olm_bundle_konflux(
                        build_version=self.version,
                        assembly=self.assembly,
                        group=self.group,
                        operator_nvrs=operator_nvrs,
                        doozer_data_path=self._doozer_env_vars["DOOZER_DATA_PATH"] or '',
                        doozer_data_gitref=self.data_gitref or '',
                        propagate_params=propagate_params,
                    )
        except Exception as e:
            self._logger.exception(f"Failed to trigger bundle build: {e}")

    def parse_record_log(self) -> Optional[dict]:
        record_log_path = Path(self.runtime.doozer_working, 'record.log')
        if not record_log_path.exists():
            return None

        with record_log_path.open('r') as file:
            record_log: dict = record_util.parse_record_log(file)
            return record_log

    async def run(self):
        """Run the layered products rebase and build pipeline"""
        await get_reporter().note("Waiting for image selection")
        # Load group config once for both version and product information
        group_config = await load_group_config(
            group=self.group,
            assembly=self.assembly,
            doozer_data_path=self._doozer_env_vars.get('DOOZER_DATA_PATH'),
            doozer_data_gitref=self.data_gitref,
        )

        self.private_fixes_enabled = bool(private_fixes_git_repo(self.group, self.assembly, group_config))
        product = group_config.get('product') or 'ocp'
        if product == 'openshift_agent_installer':
            if not self.payload:
                raise click.UsageError('--payload is required for product openshift_agent_installer')
        elif self.payload is not None:
            raise click.UsageError('--payload is only supported for product openshift_agent_installer')

        # Set version from group config or the OpenShift group name if not provided
        if not self.version:
            self.version = group_config.get('version')
            if not self.version and self.group.startswith('openshift-'):
                group_version = product_version_from_group_name(self.group)
                if group_version:
                    self.version = '.'.join(str(part) for part in group_version)
            if not self.version:
                raise ValueError(f"No version found in group config for {self.group}")

        self.version = resolve_build_version(self.group, self.version)
        if get_image_build_ordering(self.group, group_config) == 'timestamp':
            expected_version = resolve_build_version(self.group, 'auto')
            if self.version != expected_version:
                raise ValueError(f'timestamp ordering requires image version {expected_version}; got {self.version}')
        self._logger.info(f"Using build version {self.version}")
        if product == 'openshift_agent_installer':
            await self._configure_installer_payload(group_config)

        image_repo = group_config.get('konflux', {}).get('image_repo') or KONFLUX_DEFAULT_IMAGE_REPO
        workflow_error: Optional[BaseException] = None
        try:
            await self._rebase_and_build(product, image_repo)
            self.trigger_bundle_build()
            if self.embargoed_operators_skipped:
                self._logger.warning(
                    'Job completed, but skipped triggering bundle build for %d embargoed operator NVR(s): %s',
                    len(self.embargoed_operators_skipped),
                    ', '.join(self.embargoed_operators_skipped),
                )
                # Exit with code 2 to mark Jenkins job as UNSTABLE.
                # The Jenkinsfile should catch this exit code and set currentBuild.result = 'UNSTABLE'.
                # MintMaker sync still runs from the finally block before this exit propagates.
                sys.exit(2)
        except BaseException as exc:
            workflow_error = exc
            raise
        finally:
            try:
                await self._sync_mintmaker(product)
            except Exception:
                self._logger.exception("MintMaker sync failed")
                if workflow_error is None:
                    raise

    async def _sync_mintmaker(self, product: str) -> None:
        """Reconcile MintMaker components once for the whole group.

        Image selection for this job is not forwarded. Removed image configs are
        visible only when every configured image is considered. The caller runs
        this after rebase and build, under the layered-product group lock.
        """
        build_variant = get_build_variant_for_product(product)
        command = self._doozer_base_command(build_variant)
        namespace = resolve_konflux_namespace_by_product(product)
        kubeconfig = resolve_konflux_kubeconfig_by_product(product, self.kubeconfig)
        if not kubeconfig:
            available_env_vars = get_kubeconfig_env_vars()
            raise ValueError(
                "Kubeconfig required for MintMaker sync. Provide --kubeconfig parameter "
                f"or set one of: {', '.join(available_env_vars)}"
            )
        command.extend(
            [
                "mintmaker:sync",
                f"--konflux-namespace={namespace}",
                "--konflux-kubeconfig",
                kubeconfig,
            ]
        )
        if self.runtime.dry_run:
            command.append("--dry-run")
        self._logger.info("Reconciling MintMaker components for %s", self.group)
        await exectools.cmd_assert_async(command, env=self._doozer_env_vars)

    async def _configure_installer_payload(self, group_config: dict):
        info = await oc.get_release_image_info(
            self.payload, raise_if_not_found=True, registry_config=os.getenv('QUAY_AUTH_FILE')
        )
        payload_version = VersionInfo.parse(info['metadata']['version'])
        major_minor = f'{payload_version.major}.{payload_version.minor}'
        for source, version in (('group', group_config['version']), ('build', self.version)):
            version = resolve_build_version(self.group, str(version))
            if version.count('.') == 1:
                version += '.0'
            version = VersionInfo.parse(version)
            if (payload_version.major, payload_version.minor) != (version.major, version.minor):
                raise ValueError(
                    f'Payload version {payload_version} does not match installer {source} version {version}'
                )
        self._build_args = {
            'RELEASE_FLAG': '--release-image-url',
            'RELEASE_VALUE': self.payload,
            'MAJOR_MINOR_VERSION': major_minor,
            'PATCH_VERSION': str(payload_version.patch),
        }

    def _group_param(self) -> str:
        if self.data_gitref:
            return f"--group={self.group}@{self.data_gitref}"
        return f"--group={self.group}"

    def _doozer_base_command(self, build_variant: BuildVariant) -> List[str]:
        command = [
            "doozer",
            f"--assembly={self.assembly}",
            f"--working-dir={self.runtime.doozer_working}",
            f"--data-path={self._doozer_env_vars['DOOZER_DATA_PATH']}",
            "--build-system=konflux",
            self._group_param(),
            "--latest-parent-version",
        ]
        command.append(f"--variant={build_variant.value}")
        return command

    async def _rebase_and_build(self, product: str, image_repo: str):
        """Rebase and build layered product images."""
        build_variant = get_build_variant_for_product(product)
        strategy = self.image_build_strategy
        rebase_image_list = self.image_list if strategy == BuildStrategy.ONLY else None
        excluded: List[str] = []

        if not self.skip_rebase:
            excluded = await self._rebase(rebase_image_list, build_variant)
        else:
            self._logger.warning("Skipping rebase step because --skip-rebase flag is set")

        if strategy == BuildStrategy.ONLY:
            requested = [img.strip() for img in self.image_list.split(',') if img.strip()]
            remaining = [img for img in requested if img not in excluded]
            if not remaining:
                self._logger.error('No buildable images remaining after rebase')
                raise ValueError('No buildable images remaining after rebase')
            build_image_list = ','.join(remaining)
        else:
            build_image_list = None

        if excluded and tekton.is_tekton_context() and not self.runtime.dry_run:
            tekton.annotate_current_pipelinerun(
                {
                    "art.openshift.io/rebase-warning": ("Images excluded after rebase failure: " + ', '.join(excluded)),
                }
            )

        try:
            await self._build(strategy, build_image_list, excluded, product, image_repo, build_variant)
        finally:
            await self.update_build_fail_counters(build_variant)
            self._update_build_description()

    async def update_build_fail_counters(self, build_variant: BuildVariant):
        """Update Redis build, ITS, and release failure counters for layered-product builds."""
        if self.runtime.dry_run:
            return

        record_log = self.parse_record_log() or {}
        records_by_image = {
            entry["name"]: entry for entry in record_log.get("image_build_konflux", []) if entry.get("name")
        }
        if not records_by_image:
            return

        job_url = os.getenv("BUILD_URL")
        group = self.group
        built_images = [image for image, entry in records_by_image.items() if int(entry.get("status", -1)) == 0]
        failed_images = [image for image, entry in records_by_image.items() if int(entry.get("status", -1)) != 0]
        await update_build_fail_counters(
            context=BuildFailCounterContext(
                group=group,
                assembly=self.assembly,
                build_variant=build_variant,
                jenkins_url=job_url,
                built_images=built_images,
                failed_images=failed_images,
                failed_entries=records_by_image,
                reset_counter=reset_fail_counter,
                increment_counter=increment_fail_counter,
            )
        )

    async def _rebase(
        self,
        image_list: Optional[str],
        build_variant: BuildVariant,
    ) -> List[str]:
        """Rebase layered product images.

        Returns the list of images excluded due to rebase failure.
        """
        release = default_release_suffix()
        if image_list:
            self._logger.info(f"Rebasing {image_list} image(s) for assembly {self.assembly}")
        else:
            self._logger.info(f"Rebasing all images for assembly {self.assembly}")

        rebase_cmd = self._doozer_base_command(build_variant)
        if image_list:
            rebase_cmd.append(f"--images={image_list}")
        rebase_cmd.extend(
            [
                "beta:images:konflux:rebase",
                f"--version={self.version}",
                f"--release={release}",
                f"--message='Updating Dockerfile version and release {self.version}-{release}'",
            ]
        )
        if self.network_mode:
            rebase_cmd.extend(['--network-mode', self.network_mode])
        if not self.runtime.dry_run:
            rebase_cmd.append("--push")

        requested_images = [image.strip() for image in (image_list or '').split(',') if image.strip()]
        state_path = Path(self.runtime.doozer_working, "state.yaml")
        failed_images: list[str] = []
        skipped_due_to_parent: list[str] = []
        excluded: list[str] = []
        rebase_counter_context = RebaseCounterContext(
            group=self.group,
            assembly=self.assembly,
            build_variant=build_variant,
            jenkins_url=os.getenv("BUILD_URL"),
            image_build_strategy=self.image_build_strategy,
            group_images=[],
            requested_images=requested_images,
            images_excluded=[],
            state_path=state_path,
            reset_counter=reset_fail_counter,
            increment_counter=increment_fail_counter,
        )
        try:
            await exectools.cmd_assert_async(rebase_cmd, env=self._doozer_env_vars)
            if image_list:
                self._logger.info(f"Successfully rebased {image_list}")
            else:
                self._logger.info("Successfully rebased all images")

        except ChildProcessError:
            if not state_path.exists():
                raise

            with state_path.open('r') as f:
                state = yaml.safe_load(f)
            konflux_rebase = state.get('images:konflux:rebase', {})
            failed_images = konflux_rebase.get('failed-images', [])
            skipped_due_to_parent = konflux_rebase.get('skipped-due-to-parent-rebase-failure', [])
            excluded = list(dict.fromkeys(failed_images + skipped_due_to_parent))
            if not excluded:
                raise

            if failed_images:
                self._logger.warning(
                    'Following images failed to rebase and will be excluded from build: %s',
                    ','.join(failed_images),
                )
            if skipped_due_to_parent:
                self._logger.warning(
                    'Following images were skipped because a parent failed to rebase and will be excluded from build: %s',
                    ','.join(skipped_due_to_parent),
                )

        rebase_counter_context.failed_images = failed_images
        rebase_counter_context.skipped_due_to_parent = skipped_due_to_parent
        await update_rebase_fail_counters(context=rebase_counter_context)
        return excluded

    def _update_build_description(self):
        """Update Jenkins description with build results (succeeded/failed counts and failed image names)."""
        if tekton.is_tekton_context():
            return

        record_log = self.parse_record_log()
        if not record_log:
            return

        records = record_log.get('image_build_konflux', [])
        built_images = [entry['name'] for entry in records if not int(entry['status'])]
        failed_images = [entry['name'] for entry in records if int(entry['status'])]

        desc_parts = [f'{len(built_images)} image(s) succeeded']
        if failed_images:
            desc_parts.append(f'{len(failed_images)} image(s) failed')
        jenkins.update_description(f'{", ".join(desc_parts)}<br/>')

        if 1 <= len(failed_images) <= 10:
            jenkins.update_description(f'Failed images: {", ".join(failed_images)}<br/>')
        elif len(failed_images) > 10:
            jenkins.update_description('Check record.log for the full list of failed images<br/>')

    async def _build(
        self,
        strategy: BuildStrategy,
        image_list: Optional[str],
        excluded: List[str],
        product: str,
        image_repo: str,
        build_variant: BuildVariant,
    ):
        """Build layered product images."""
        if image_list:
            self._logger.info(f"Building {image_list} image(s) for assembly {self.assembly}")
        else:
            self._logger.info(f"Building all images for assembly {self.assembly}")

        policy = await load_build_priority_policy()
        build_priority = resolve_image_build_priority(policy.priority_for(product, self.group) or '3')
        build_cmd = self._doozer_base_command(build_variant)
        if strategy == BuildStrategy.ONLY:
            build_cmd.append(f"--images={image_list}")
        elif excluded:
            build_cmd.append("--images=")
        if excluded:
            build_cmd.append(f"--exclude={','.join(excluded)}")
        build_cmd.extend(
            [
                "beta:images:konflux:build",
                f"--image-repo={image_repo}",
                f"--build-priority={build_priority}",
            ]
        )

        namespace = resolve_konflux_namespace_by_product(product)
        build_cmd.append(f"--konflux-namespace={namespace}")

        kubeconfig = resolve_konflux_kubeconfig_by_product(product, self.kubeconfig)
        if not kubeconfig:
            available_env_vars = get_kubeconfig_env_vars()
            raise ValueError(
                f"Kubeconfig required for Konflux builds. Provide --kubeconfig parameter "
                f"or set one of: {', '.join(available_env_vars)}"
            )

        build_cmd.extend(["--konflux-kubeconfig", kubeconfig])
        for key, value in self._build_args.items():
            build_cmd.extend(['--build-arg', f'{key}={value}'])
        if self.plr_template:
            plr_template_owner, plr_template_branch = (
                self.plr_template.split("@") if self.plr_template else ["openshift-priv", "main"]
            )
            plr_template_url = constants.KONFLUX_IMAGE_BUILD_PLR_TEMPLATE_URL_FORMAT.format(
                owner=plr_template_owner, branch_name=plr_template_branch
            )
            build_cmd.extend(['--plr-template', plr_template_url])
        if self.network_mode:
            build_cmd.extend(['--network-mode', self.network_mode])
        if self.skip_ec_verify:
            build_cmd.append('--skip-ec-verify')
        if self.skip_custom_its:
            build_cmd.append('--skip-custom-its')
        if self.runtime.dry_run:
            build_cmd.append("--dry-run")

        build_env = self._doozer_env_vars.copy()
        konflux_registry_auth_file = os.getenv("QUAY_AUTH_FILE")
        if konflux_registry_auth_file:
            build_env["QUAY_AUTH_FILE"] = konflux_registry_auth_file

        await exectools.cmd_assert_async(build_cmd, env=build_env)
        if image_list:
            self._logger.info(f"Successfully built {image_list}")
        else:
            self._logger.info("Successfully built all images")


@cli.command("build-layered-products")
@click.option(
    "--data-path",
    metavar='BUILD_DATA',
    default=None,
    help=f"Git repo or directory containing groups metadata e.g. {constants.OCP_BUILD_DATA_URL}",
)
@click.option(
    "-g",
    "--group",
    metavar='NAME',
    required=True,
    help="The group of components on which to operate. e.g. openshift-4.9",
)
@click.option(
    "--version",
    metavar='NAME',
    required=False,
    help="Layered product version (defaults to group config); 'auto' derives MAJOR.MINOR.0 from the group name",
)
@click.option(
    "--assembly",
    metavar="ASSEMBLY_NAME",
    required=True,
    help="The name of an assembly to rebase & build for. e.g. 4.9.1",
)
@click.option(
    "--image-build-strategy",
    type=click.Choice(['all', 'only']),
    default='only',
    help="'all' builds every image in the group; 'only' builds IMAGE_LIST images only",
)
@click.option(
    "--image-list",
    metavar="IMAGE_NAME",
    help="List of images to build (required when --image-build-strategy=only)",
)
@click.option("--skip-bundle-build", is_flag=True, default=False, help="(For testing) Skip the bundle build step")
@click.option("--skip-rebase", is_flag=True, default=False, help="(For testing) Skip the rebase step")
@click.option(
    '--payload',
    metavar='PULLSPEC',
    help='Release image pullspec. Required for openshift_agent_installer; not supported for other products.',
)
@click.option(
    "--kubeconfig",
    metavar="KUBECONFIG_PATH",
    default=None,
    help="Path to the Konflux kubeconfig file (optional)",
)
@click.option("--data-gitref", required=False, default='', help="Doozer data path git [branch / tag / sha] to use")
@click.option(
    '--network-mode',
    type=click.Choice(['hermetic', 'internal-only', 'open']),
    help='Override network mode for Konflux builds. Takes precedence over image and group config settings.',
)
@click.option(
    "--skip-ec-verify", is_flag=True, default=False, help="Skip Enterprise Contract verification for built images"
)
@click.option(
    "--skip-custom-its",
    is_flag=True,
    default=False,
    help="Skip custom IntegrationTestScenarios configured in group.yml",
)
@click.option("--ignore-locks", is_flag=True, default=False, help="(For testing) Do not wait for locks")
@click.option(
    '--plr-template',
    required=False,
    default='',
    help='Override the Pipeline Run template commit from openshift-priv/art-konflux-template; format: <owner>@<branch>',
)
@pass_runtime
@click_coroutine
async def build_layered_products(
    runtime: Runtime,
    data_path: str,
    group: str,
    version: Optional[str],
    assembly: str,
    image_build_strategy: str,
    image_list: str,
    skip_bundle_build: bool,
    skip_rebase: bool,
    kubeconfig: Optional[str],
    data_gitref: Optional[str],
    network_mode: Optional[str],
    skip_ec_verify: bool,
    skip_custom_its: bool,
    ignore_locks: bool,
    plr_template: str,
    payload: Optional[str],
):
    """Rebase and build layered product image for an assembly"""
    try:
        pipeline = BuildLayeredProductsPipeline(
            runtime=runtime,
            group=group,
            version=version,
            assembly=assembly,
            image_list=image_list,
            image_build_strategy=image_build_strategy,
            data_path=data_path,
            skip_bundle_build=skip_bundle_build,
            skip_rebase=skip_rebase,
            kubeconfig=kubeconfig,
            data_gitref=data_gitref,
            network_mode=network_mode,
            plr_template=plr_template,
            skip_ec_verify=skip_ec_verify,
            skip_custom_its=skip_custom_its,
            payload=payload,
        )

        lock_identifier = jenkins.get_build_path_or_random()

        if ignore_locks:
            await pipeline.run()
        else:
            await locks.run_with_lock(
                coro=pipeline.run(),
                lock=Lock.LAYERED_PRODUCTS_BUILD,
                lock_name=Lock.LAYERED_PRODUCTS_BUILD.value.format(group=group),
                lock_id=lock_identifier,
            )
    except Exception as err:
        error_message = f"build-layered-products pipeline encountered error: {err}\n{traceback.format_exc()}"
        runtime.logger.error(error_message)
        raise
