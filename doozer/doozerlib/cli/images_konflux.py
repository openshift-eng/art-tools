import asyncio
import json
import logging
import os
import re
import sys
import traceback
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import click
from artcommonlib import exectools
from artcommonlib.assembly import AssemblyTypes
from artcommonlib.build_priority import load_build_priority_policy, resolve_bundle_build_priority
from artcommonlib.build_visibility import (
    KONFLUX_PUBLIC_IMAGE_PATTERNS,
    BuildVisibility,
    bundle_matches_stream_visibility,
    get_konflux_nvr_visibility,
)
from artcommonlib.conforma import resolve_stage_policy
from artcommonlib.constants import KONFLUX_DEFAULT_NAMESPACE
from artcommonlib.github_auth import require_private_github_repository
from artcommonlib.konflux.konflux_build_record import (
    KonfluxBuildOutcome,
    KonfluxBuildRecord,
    KonfluxBundleBuildRecord,
)
from artcommonlib.konflux.konflux_db import KonfluxDb
from artcommonlib.model import Missing
from artcommonlib.pipeline_report import get_reporter
from artcommonlib.telemetry import start_as_current_span_async
from artcommonlib.util import (
    KubeCondition,
    normalize_k8s_dns_label,
    product_version_from_group_name,
    resolve_konflux_fbc_stage_release_plan,
    validate_build_priority,
)
from artcommonlib.variants import BuildVariant
from kubernetes.dynamic import exceptions as k8s_exceptions
from opentelemetry import trace
from ruamel.yaml.error import YAMLError
from semver import VersionInfo

from doozerlib import constants, util
from doozerlib.backend.base_image_handler import BaseImageHandler, BaseImageSnapshotInput
from doozerlib.backend.konflux_client import (
    API_VERSION,
    KIND_RELEASE,
    KIND_RELEASE_PLAN,
    KIND_SNAPSHOT,
    KonfluxClient,
)
from doozerlib.backend.konflux_fbc import get_referenced_images, load_csv_from_bundle
from doozerlib.backend.konflux_image_builder import KonfluxImageBuilder, KonfluxImageBuilderConfig
from doozerlib.backend.konflux_olm_bundler import (
    KonfluxOlmBundleBuilder,
    KonfluxOlmBundleRebaser,
    NoPrivateFixes,
)
from doozerlib.backend.konflux_post_build import build_post_build_callbacks
from doozerlib.backend.rebaser import KonfluxRebaser
from doozerlib.cli import (
    cli,
    click_coroutine,
    option_commit_message,
    option_push,
    pass_runtime,
    validate_semver_major_minor,
    validate_semver_major_minor_patch,
)
from doozerlib.exceptions import DoozerFatalError, ParentRebaseFailedError
from doozerlib.image import ImageMetadata
from doozerlib.lockfile_prototype.constants import LockfileBackend
from doozerlib.runtime import Runtime

TRACER = trace.get_tracer(__name__)
LOGGER = logging.getLogger(__name__)


def _validate_version(ctx, param, version):
    """
    Accept both X.Y (microshift-bootc) and X.Y.Z versions, preserving segment count.
    """
    if version is None or version == "auto":
        return version

    if len(version.split(".")) == 2:  # used by microshift-bootc
        return validate_semver_major_minor(ctx, param, version)

    return validate_semver_major_minor_patch(ctx, param, version)


def _parse_build_args(build_args: Sequence[str]) -> Dict[str, str]:
    """
    Parse repeated --build-arg KEY=VALUE options into a dict.

    :param build_args: KEY=VALUE strings.
    """
    parsed = {}
    for arg in build_args:
        key, separator, value = arg.partition('=')
        key = key.strip()
        if not separator or not key:
            raise click.BadParameter('Expected KEY=VALUE', param_hint='--build-arg')
        parsed[key] = value
    return parsed


def _filter_okd_excluded_metas(runtime: Runtime, metas: Sequence[ImageMetadata]) -> list[ImageMetadata]:
    """
    Filter explicitly excluded images after metadata dependency expansion.

    OKD image metadata can add dependents to the runtime image map while an
    image selected by --images is initialized. Apply --exclude after that
    expansion so an embargoed dependent cannot be submitted for build.
    """
    if runtime.variant is not BuildVariant.OKD or not runtime.exclude:
        return list(metas)

    excluded_names = {
        name.strip() for value in runtime.exclude for name in value.replace(' ', ',').split(',') if name.strip()
    }
    return [meta for meta in metas if meta.distgit_key not in excluded_names]


class KonfluxRebaseCli:
    def __init__(
        self,
        runtime: Runtime,
        version: str,
        release: str,
        embargoed: bool,
        force_yum_updates: bool,
        repo_type: str,
        image_repo: str,
        message: str,
        push: bool,
        extra_labels: Optional[dict[str, str]] = None,
        kind: str = "image",
        build_args: tuple[str, ...] = (),
    ):
        self.runtime = runtime
        self.kind = kind
        self.version = version
        self.release = release
        self.embargoed = embargoed
        self.force_yum_updates = force_yum_updates
        if repo_type not in ['signed', 'unsigned']:
            raise click.BadParameter(f"repo_type must be one of 'signed' or 'unsigned'. Got: {repo_type}")
        self.repo_type = repo_type
        self.image_repo = image_repo
        self.message = message
        self.push = push
        self.extra_labels = extra_labels or {}
        self.build_args = _parse_build_args(build_args)
        self.upcycle = runtime.upcycle

    @start_as_current_span_async(TRACER, "beta:images:konflux:rebase")
    async def run(self):
        runtime = self.runtime
        if self.kind == "binary":
            runtime.initialize(mode='binaries', clone_distgits=False, build_system='konflux')
            metas = runtime.binary_metas()
        else:
            runtime.initialize(mode='images', clone_distgits=False, build_system='konflux')
            metas = runtime.ordered_image_metas()
        if getattr(runtime, 'assembly_type', None) is AssemblyTypes.OVERLAY:
            await runtime.overlay_plan.prepare()
        assert runtime.source_resolver is not None, "source_resolver is required for this command"

        # Update span name to include metas count
        span = trace.get_current_span()
        span.update_name(f"beta:images:konflux:rebase ({len(metas)}) images")
        span.set_attribute("doozer.images.count", len(metas))
        base_dir = Path(runtime.working_dir, constants.WORKING_SUBDIR_KONFLUX_BUILD_SOURCES)
        rebaser = KonfluxRebaser(
            runtime=runtime,
            base_dir=base_dir,
            source_resolver=runtime.source_resolver,
            repo_type=self.repo_type,
            upcycle=self.upcycle,
            force_private_bit=self.embargoed,
            image_repo=self.image_repo,
            extra_labels=self.extra_labels,
            build_args=self.build_args,
        )

        art_internal_metas = [
            m for m in metas if m.get_lockfile_backend() != LockfileBackend.RPM_LOCKFILE_PROTOTYPE.value
        ]
        if art_internal_metas:
            await rebaser.rpm_lockfile_generator.ensure_repositories_loaded(art_internal_metas, base_dir)

        async def rebase_one(meta):
            report = get_reporter().component(meta.kind, meta.distgit_key)
            async with report.preparing():
                return await rebaser.rebase_to(
                    meta,
                    self.version,
                    self.release,
                    force_yum_updates=self.force_yum_updates,
                    commit_message=self.message,
                    push=self.push,
                )

        tasks = []
        for image_meta in metas:
            tasks.append(asyncio.create_task(rebase_one(image_meta)))
        results = await asyncio.gather(*tasks, return_exceptions=True)
        failed_images = []
        skipped_due_to_parent = []
        images_state = {}
        for index, result in enumerate(results):
            image_name = metas[index].distgit_key
            if isinstance(result, Exception):
                if isinstance(result, ParentRebaseFailedError):
                    skipped_due_to_parent.append(image_name)
                    images_state[image_name] = {'status': 'skipped'}
                    LOGGER.warning(
                        "Skipping rebase for %s: parent rebase(s) failed: %s", image_name, result.failed_parents
                    )
                else:
                    failed_images.append(image_name)
                    images_state[image_name] = {'status': 'failure'}
                    LOGGER.error(f"Failed to rebase {image_name}: {result}")
                    LOGGER.error(f"Stack trace for {image_name}:")
                    LOGGER.error(''.join(traceback.format_exception(type(result), result, result.__traceback__)))
            else:
                images_state[image_name] = {'status': 'success'}

        # Always write per-image state (for counter reset and diagnostics)
        state_payload = {'images': images_state}
        if failed_images:
            state_payload['failed-images'] = failed_images
        if skipped_due_to_parent:
            state_payload['skipped-due-to-parent-rebase-failure'] = skipped_due_to_parent
        runtime.state['images:konflux:rebase'] = state_payload

        if failed_images or skipped_due_to_parent:
            summary = failed_images + [f"{k} (parent failure)" for k in skipped_due_to_parent]
            raise DoozerFatalError(f"Failed to rebase images: {summary}")
        LOGGER.info("Rebase complete")


@cli.command("beta:images:konflux:rebase", short_help="Refresh a group's konflux source content from source content.")
@click.option(
    "--version",
    metavar='VERSION',
    required=True,
    callback=_validate_version,
    help="Version string to populate in Dockerfiles.",
)
@click.option("--release", metavar='RELEASE', required=True, help="Release string to populate in Dockerfiles.")
@click.option(
    "--embargoed",
    is_flag=True,
    help="Add .p3 to the release string for all images, which indicates those images have embargoed fixes",
)
@click.option(
    "--force-yum-updates",
    is_flag=True,
    default=False,
    help="Inject \"yum update -y\" in the final stage of an image build. This ensures the component image will be able to override RPMs it is inheriting from its parent image using RPMs in the rebuild plashet.",
)
@click.option(
    "--repo-type",
    metavar="REPO_TYPE",
    envvar="OIT_IMAGES_REPO_TYPE",
    default="unsigned",
    help="Repo group type to use (e.g. signed, unsigned).",
)
@click.option('--image-repo', default=constants.KONFLUX_DEFAULT_IMAGE_REPO, help='Image repo for base images')
@click.option(
    '--network-mode',
    type=click.Choice(['hermetic', 'internal-only', 'open']),
    help='Override network mode for Konflux builds. Takes precedence over image and group config settings.',
)
@click.option(
    '--extra-label',
    multiple=True,
    metavar='KEY=VALUE',
    help='Extra labels to add to the Dockerfile. Can be specified multiple times. e.g. --extra-label assembly=4.18.1',
)
@option_commit_message
@option_push
@pass_runtime
@click_coroutine
async def images_konflux_rebase(
    runtime: Runtime,
    version: str,
    release: str,
    embargoed: bool,
    force_yum_updates: bool,
    repo_type: str,
    image_repo: str,
    network_mode: Optional[str],
    extra_label: tuple,
    message: str,
    push: bool,
):
    """
    Refresh a group's konflux content from source content.
    """
    if network_mode:
        runtime.network_mode_override = network_mode

    # Parse extra labels from KEY=VALUE format
    extra_labels = {}
    for label in extra_label:
        if '=' not in label:
            raise click.BadParameter(f"Extra label must be in KEY=VALUE format, got: {label}")
        key, value = label.split('=', 1)
        extra_labels[key] = value

    cli = KonfluxRebaseCli(
        runtime=runtime,
        version=version,
        release=release,
        embargoed=embargoed,
        force_yum_updates=force_yum_updates,
        repo_type=repo_type,
        image_repo=image_repo,
        message=message,
        push=push,
        extra_labels=extra_labels,
    )
    await cli.run()


class KonfluxBuildCli:
    def __init__(
        self,
        runtime: Runtime,
        konflux_kubeconfig: Optional[str],
        konflux_context: Optional[str],
        konflux_namespace: str,
        image_repo: str,
        registry_auth_file: str,
        skip_checks: bool,
        dry_run: bool,
        plr_template: str,
        build_priority: Optional[str],
        skip_ec_verify: bool = False,
        effective_time: str = "now",
        skip_custom_its: bool = False,
        skip_post_build: bool = False,
        skip_tasks: tuple[str, ...] = (),
        build_args: tuple[str, ...] = (),
        kind: str = "image",
    ):
        self.runtime = runtime
        self.kind = kind
        self.konflux_kubeconfig = konflux_kubeconfig
        self.konflux_context = konflux_context
        self.konflux_namespace = konflux_namespace
        self.image_repo = image_repo
        self.registry_auth_file = registry_auth_file
        self.skip_checks = skip_checks
        self.skip_tasks = skip_tasks
        self.build_args = _parse_build_args(build_args)
        self.dry_run = dry_run
        self.plr_template = plr_template
        self.build_priority = build_priority
        self.skip_ec_verify = skip_ec_verify
        self.effective_time = effective_time
        self.skip_custom_its = skip_custom_its
        self.skip_post_build = skip_post_build

        validate_build_priority(self.build_priority)

    @start_as_current_span_async(TRACER, "images:konflux:build", record_resources=True)
    async def run(self):
        runtime = self.runtime

        # OKD configuration is automatically merged in get_group_config() when variant=okd
        if self.kind == "binary":
            runtime.initialize(mode='binaries', clone_distgits=False)
            metas = runtime.binary_metas()
        else:
            runtime.initialize(mode='images', clone_distgits=False)
            metas = _filter_okd_excluded_metas(runtime, runtime.ordered_image_metas())
            if runtime.variant == BuildVariant.OKD:
                # Rebase merges image OKD overrides separately; build loads fresh metadata.
                for meta in metas:
                    meta.config = meta.get_okd_config()

        runtime.konflux_db.bind(KonfluxBuildRecord)
        assert runtime.source_resolver is not None, "source_resolver is not initialized. Doozer bug?"

        post_build_callbacks = build_post_build_callbacks(
            metas=metas, runtime=runtime, skip=self.skip_post_build or self.dry_run
        )

        # Update span name to include metas count
        span = trace.get_current_span()
        span.update_name(f"images:konflux:build.{len(metas)}metas")
        span.set_attribute("doozer.images.count", len(metas))

        if self.runtime.variant is BuildVariant.OKD:
            major, minor = runtime.get_major_minor_fields()
            group = f'okd-{major}.{minor}'
        else:
            group = runtime.group

        lifecycle = runtime.group_config.get("software_lifecycle")
        ec_policy = resolve_stage_policy(
            runtime.product,
            lifecycle_phase=lifecycle.get("phase") if lifecycle is not None else None,
            assembly=runtime.assembly,
        )

        integration_test_scenarios = runtime.group_config.get("konflux", {}).get("integration_test_scenarios", [])
        if integration_test_scenarios is Missing or integration_test_scenarios is None:
            integration_test_scenarios = []
        if not isinstance(integration_test_scenarios, (list, tuple)) or not all(
            isinstance(name, str) and name for name in integration_test_scenarios
        ):
            raise ValueError("konflux.integration_test_scenarios must be a list of non-empty scenario names")

        integration_test_snapshot_annotations = runtime.group_config.get("konflux", {}).get(
            "integration_test_snapshot_annotations", {}
        )
        if integration_test_snapshot_annotations is Missing or integration_test_snapshot_annotations is None:
            integration_test_snapshot_annotations = {}
        if not isinstance(integration_test_snapshot_annotations, dict) or not all(
            isinstance(key, str) and key and isinstance(value, str)
            for key, value in integration_test_snapshot_annotations.items()
        ):
            raise ValueError("konflux.integration_test_snapshot_annotations must be a string-to-string mapping")
        annotation_key_pattern = re.compile(
            r"^(?:[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?/)?[A-Za-z0-9](?:[-_.A-Za-z0-9]*[A-Za-z0-9])?$"
        )
        invalid_annotation_names = [
            key for key in integration_test_snapshot_annotations if not annotation_key_pattern.fullmatch(key)
        ]
        if invalid_annotation_names:
            raise ValueError(
                "konflux.integration_test_snapshot_annotations contains invalid annotation names: "
                f"{', '.join(sorted(invalid_annotation_names))}"
            )
        reserved_snapshot_annotations = {"test.appstudio.openshift.io/status"}
        invalid_annotations = reserved_snapshot_annotations.intersection(integration_test_snapshot_annotations)
        if invalid_annotations:
            raise ValueError(
                "konflux.integration_test_snapshot_annotations contains controller-managed keys: "
                f"{', '.join(sorted(invalid_annotations))}"
            )

        # Freeze one policy snapshot for the batch before submitting any builds.
        # Golang builders use their fixed default without depending on the policy service.
        priority_policy = None
        if self.build_priority == 'auto' and 'golang' not in group:
            priority_policy = await load_build_priority_policy()
        config = KonfluxImageBuilderConfig(
            base_dir=Path(runtime.working_dir, constants.WORKING_SUBDIR_KONFLUX_BUILD_SOURCES),
            group_name=group,
            kubeconfig=self.konflux_kubeconfig,
            context=self.konflux_context,
            namespace=self.konflux_namespace,
            image_repo=self.image_repo,
            registry_auth_file=self.registry_auth_file,
            skip_checks=self.skip_checks,
            skip_tasks=self.skip_tasks,
            dry_run=self.dry_run,
            plr_template=self.plr_template,
            build_priority=self.build_priority,
            build_priority_policy=priority_policy,
            ec_policy_configuration=ec_policy,
            skip_ec_verify=self.skip_ec_verify,
            effective_time=self.effective_time,
            integration_test_scenarios=tuple(dict.fromkeys(integration_test_scenarios)),
            integration_test_snapshot_annotations=dict(integration_test_snapshot_annotations),
            skip_custom_its=self.skip_custom_its,
            build_args=self.build_args,
            post_build_callbacks=post_build_callbacks,
        )
        builder = KonfluxImageBuilder(config=config, record_logger=runtime.record_logger)
        await builder.validate_custom_integration_test_scenarios()

        # Mint a per-invocation GitHub App token and create a transient Secret.
        # All PipelineRuns in this batch share the same secret — no contention.
        git_auth_secret = await builder._konflux_client.ensure_git_auth_secret(
            namespace=self.konflux_namespace,
        )
        refresh_task = asyncio.create_task(builder._konflux_client.token_refresh_loop(namespace=self.konflux_namespace))

        # Start base_image_release builds first so their PLRs reach the
        # Kubernetes API (and Kueue) before leaf images during mass rebuild
        # batches.  Creating these tasks first and yielding once gives them
        # a genuine head start in the event loop.
        base_image_release_metas = [m for m in metas if m.should_trigger_base_image_release()]
        if base_image_release_metas:
            base_keys = {m.distgit_key for m in base_image_release_metas}
            other_metas = [m for m in metas if m.distgit_key not in base_keys]
            runtime.logger.info(
                "Prioritised %d base_image_release image(s) for early PLR submission: %s",
                len(base_image_release_metas),
                [m.distgit_key for m in base_image_release_metas],
            )
        else:
            other_metas = list(metas)

        # Phase 1: create tasks for base_image_release images
        tasks = []
        for image_meta in base_image_release_metas:
            tasks.append(asyncio.create_task(builder.build(image_meta, git_auth_secret=git_auth_secret)))

        # Yield to the event loop so base_image_release tasks begin
        # processing before leaf-image tasks are even scheduled.
        if tasks:
            await asyncio.sleep(0)

        # Phase 2: create tasks for the remaining images
        for image_meta in other_metas:
            tasks.append(asyncio.create_task(builder.build(image_meta, git_auth_secret=git_auth_secret)))

        # Reorder metas to match task list for result correlation
        metas = list(base_image_release_metas) + list(other_metas)
        try:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            failed_images = []
            successfully_built_metas = []
            build_nvrs: Dict[str, str] = {}  # distgit_key -> NVR for successfully built images
            for index, result in enumerate(results):
                if isinstance(result, Exception):
                    image_name = metas[index].distgit_key
                    failed_images.append(image_name)
                    stack_trace = ''.join(traceback.TracebackException.from_exception(result).format())
                    LOGGER.error(f"Failed to build {image_name}: {result}; {stack_trace}")
                else:
                    successfully_built_metas.append(metas[index])
                    # builder.build() returns (nvr, pipelinerun_name, pipelinerun_info_dict)
                    nvr = result[0]
                    build_nvrs[metas[index].distgit_key] = nvr

            # Trigger standalone stage releases for successfully built images that opt in
            if successfully_built_metas and runtime.assembly == "stream":
                stage_release_metas = [m for m in successfully_built_metas if m.config.konflux.stage_release]
                if stage_release_metas:
                    await self._trigger_standalone_stage_releases(stage_release_metas, build_nvrs)

        finally:
            refresh_task.cancel()
            try:
                await refresh_task
            except asyncio.CancelledError:
                pass
            try:
                await builder._konflux_client.delete_git_auth_secret(
                    namespace=self.konflux_namespace,
                )
                await builder._konflux_client.cleanup_stale_git_auth_secrets(
                    namespace=self.konflux_namespace,
                )
            except Exception as e:
                LOGGER.warning("Failed to cleanup git-auth secrets: %s", e)

        if failed_images:
            raise DoozerFatalError(f"Failed to build images: {failed_images}")
        LOGGER.info("Build complete")

    async def _trigger_standalone_stage_releases(self, metas: List[ImageMetadata], build_nvrs: Dict[str, str]) -> None:
        """Trigger standalone stage releases for images with ``konflux.stage_release: true``.

        Failures are logged but do NOT fail the overall build — the stage release is best-effort.
        All eligible images are released in parallel via ``asyncio.gather``.

        :param metas: Image metadata objects for images that should be stage-released.
        :param build_nvrs: Mapping of distgit_key → NVR from the builds that just completed.
        """
        runtime = self.runtime
        assert runtime.group_config is not None, "group_config is not initialized. Doozer bug?"

        # Prefer group name for product version (handles products like RHOSDT
        # where group.yml version is the upstream version, not the product version).
        version_str = runtime.group_config.version
        group_version = product_version_from_group_name(runtime.group)
        if group_version:
            product_major, product_minor = group_version
        elif version_str:
            parts = str(version_str).split(".")
            product_major, product_minor = int(parts[0]), int(parts[1])
        else:
            product_major = int(runtime.group_config.vars.MAJOR)
            product_minor = int(runtime.group_config.vars.MINOR)

        release_plan = resolve_konflux_fbc_stage_release_plan(runtime.product, product_major, product_minor)
        if not release_plan:
            LOGGER.info(
                "No stage release plan configured for product '%s' (%d.%d); skipping standalone image stage releases",
                runtime.product,
                product_major,
                product_minor,
            )
            return

        LOGGER.info(
            "Triggering standalone stage release for %d image(s) via ReleasePlan '%s'",
            len(metas),
            release_plan,
        )
        await asyncio.gather(
            *[self._stage_release_standalone_image(meta, release_plan, build_nvrs[meta.distgit_key]) for meta in metas],
        )

    async def _stage_release_standalone_image(
        self, image_meta: ImageMetadata, release_plan_name: str, nvr: str
    ) -> Optional[str]:
        """Stage-release a single standalone image (not part of an operator bundle).

        Delegates Snapshot creation, Release creation, and wait-for-completion to
        :class:`~doozerlib.backend.base_image_handler.BaseImageHandler` so the
        Snapshot→Release→wait pattern is not duplicated.

        :param image_meta: The image metadata.
        :param release_plan_name: Konflux ReleasePlan to use.
        :param nvr: Exact NVR from the build that just completed — used to look up the
            build record without ambiguity (avoids a race with concurrent builds).

        Returns the release URL on success, or ``None`` on failure (logged, not raised).
        """
        runtime = self.runtime
        logger = LOGGER.getChild(f"[stage-release:{image_meta.distgit_key}]")

        try:
            # Look up the build record by exact NVR from the build that just completed.
            # Using the exact NVR avoids a race condition where get_latest_build(name=...)
            # could pick up a different concurrent build.
            build_record = await runtime.konflux_db.get_latest_build(
                nvr=nvr,
                outcome=KonfluxBuildOutcome.SUCCESS,
                exclude_large_columns=True,
            )
            if not build_record:
                logger.warning(
                    "No successful build record found for %s (NVR: %s); skipping stage release",
                    image_meta.distgit_key,
                    nvr,
                )
                return None

            application_name = util.konflux_application_name(runtime.group)

            # Reuse BaseImageHandler with overridden release plan and application so
            # the Snapshot/Release/wait infrastructure is shared, not reimplemented.
            handler = BaseImageHandler(
                runtime,
                dry_run=self.dry_run,
                release_plan_name=release_plan_name,
                application_name=application_name,
                namespace=self.konflux_namespace,
                kubeconfig=self.konflux_kubeconfig,
                context=self.konflux_context,
            )

            snapshot_input = BaseImageSnapshotInput(
                nvr=build_record.nvr,
                distgit_key=image_meta.distgit_key,
                container_image=build_record.image_pullspec,
                rebase_repo_url=build_record.rebase_repo_url,
                rebase_commitish=build_record.rebase_commitish,
            )

            component = handler._build_component_from_snapshot_input(snapshot_input)

            snapshot_name = await handler._snapshot_from_component(
                component,
                extra_labels={"release.appstudio.openshift.io/auto-release": "false"},
            )
            if not snapshot_name:
                logger.error("Failed to create snapshot for %s", image_meta.distgit_key)
                return None

            result = await handler._create_release_from_snapshot(
                snapshot_name,
                snapshot_input,
                component["name"],
                extra_annotations={"art.redhat.com/kind": "standalone-image-stage-release"},
            )
            if not result:
                logger.error("Failed to create release for %s", image_meta.distgit_key)
                return None

            release_name, release_url = result

            if not await handler._wait_for_release_completion(release_name):
                raise RuntimeError(
                    f"Stage release {release_name} for {image_meta.distgit_key} did not succeed. See {release_url}"
                )

            logger.info("Standalone stage release succeeded for %s: %s", image_meta.distgit_key, release_url)
            return release_url

        except Exception:
            logger.exception(
                "Standalone stage release failed for %s (non-fatal, build is not affected)",
                image_meta.distgit_key,
            )
            return None


@cli.command("beta:images:konflux:build", short_help="Build images for the group.")
@click.option(
    '--konflux-kubeconfig', metavar='PATH', help='Path to the kubeconfig file to use for Konflux cluster connections.'
)
@click.option(
    '--konflux-context',
    metavar='CONTEXT',
    help='The name of the kubeconfig context to use for Konflux cluster connections.',
)
@click.option(
    '--konflux-namespace',
    metavar='NAMESPACE',
    default=KONFLUX_DEFAULT_NAMESPACE,
    help='The namespace to use for Konflux cluster connections.',
)
@click.option('--image-repo', default=constants.KONFLUX_DEFAULT_IMAGE_REPO, help='Push images to the specified repo.')
@click.option(
    '--build-arg',
    'build_args',
    multiple=True,
    metavar='KEY=VALUE',
    help='Override a Docker build argument. Repeatable; takes precedence over image and group configuration.',
)
@click.option('--skip-checks', default=False, is_flag=True, help='Skip all post build checks')
@click.option(
    '--skip-task',
    'skip_tasks',
    multiple=True,
    help='Remove a named Tekton task from the PipelineRun. Repeatable (e.g. --skip-task clair-scan --skip-task sast-snyk-check).',
)
@click.option('--dry-run', default=False, is_flag=True, help='Do not build anything, but only print build operations.')
@click.option(
    '--plr-template',
    required=False,
    help='Use a custom PipelineRun template to build the image. Overrides the default template from openshift-priv/art-konflux-template or the value from group.yaml if it is set',
)
@click.option(
    '--build-priority',
    type=str,
    metavar='PRIORITY',
    default='auto',
    required=True,
    help='Kueue image priority. Use "auto" for the central policy when enabled, then image/group config. Priorities are bounded to 3-6; explicitly specify 1 for an emergency.',
)
@click.option(
    '--network-mode',
    type=click.Choice(['hermetic', 'internal-only', 'open']),
    help='Override network mode for Konflux builds. Takes precedence over image and group config settings.',
)
@click.option(
    '--skip-ec-verify',
    default=False,
    is_flag=True,
    help='Skip enterprise-contract verification after builds.',
)
@click.option(
    '--effective-time',
    default='now',
    show_default=True,
    help='Effective time passed only to ART-managed Enterprise Contract verification.',
)
@click.option(
    '--skip-custom-its',
    default=False,
    is_flag=True,
    help='Skip custom IntegrationTestScenarios configured in group.yml.',
)
@click.option('--skip-post-build', is_flag=True, help='Skip configured Konflux post-build callbacks.')
@pass_runtime
@click_coroutine
async def images_konflux_build(
    runtime: Runtime,
    konflux_kubeconfig: Optional[str],
    konflux_context: Optional[str],
    konflux_namespace: str,
    image_repo: str,
    skip_checks: bool,
    skip_tasks: tuple,
    dry_run: bool,
    plr_template: Optional[str],
    build_priority: Optional[str],
    network_mode: Optional[str],
    skip_ec_verify: bool,
    effective_time: str,
    skip_custom_its: bool,
    build_args: tuple[str, ...],
    skip_post_build: bool,
):
    if network_mode:
        runtime.network_mode_override = network_mode

    cli = KonfluxBuildCli(
        runtime=runtime,
        konflux_kubeconfig=konflux_kubeconfig,
        konflux_context=konflux_context,
        konflux_namespace=konflux_namespace,
        image_repo=image_repo,
        registry_auth_file=runtime.registry_config,
        skip_checks=skip_checks,
        skip_tasks=skip_tasks,
        dry_run=dry_run,
        plr_template=plr_template,
        build_priority=build_priority,
        skip_ec_verify=skip_ec_verify,
        effective_time=effective_time,
        skip_custom_its=skip_custom_its,
        build_args=build_args,
        skip_post_build=skip_post_build,
    )
    await cli.run()


class KonfluxBundleCli:
    def __init__(
        self,
        runtime: Runtime,
        operator_nvrs: Sequence[str],
        force: bool,
        dry_run: bool,
        konflux_kubeconfig: Optional[str],
        konflux_context: Optional[str],
        konflux_namespace: str,
        image_repo: str,
        skip_checks: bool,
        release: Optional[str],
        plr_template: str,
        output: str,
        skip_tasks: tuple[str, ...] = (),
        stream_visibility: BuildVisibility | None = None,
        private_source_repo: str | None = None,
        public_operator_fallback: bool = False,
        build_priority: str | None = None,
    ):
        self.runtime = runtime
        self.stream_visibility = stream_visibility
        self.private_source_repo = private_source_repo
        self.public_operator_fallback = public_operator_fallback
        if build_priority is not None:
            validate_build_priority(build_priority)
        if build_priority == "auto":
            raise ValueError("Bundle build priority must be numeric")
        self.build_priority = build_priority
        self.operator_nvrs = list(operator_nvrs)
        self.force = force
        self.dry_run = dry_run
        self.konflux_kubeconfig = konflux_kubeconfig
        self.konflux_context = konflux_context
        self.konflux_namespace = konflux_namespace
        self.image_repo = image_repo
        self.skip_checks = skip_checks
        self.skip_tasks = skip_tasks
        self.release = release
        self.output = output
        self.plr_template = plr_template
        self._db_for_bundles = KonfluxDb()
        self._db_for_bundles.bind(KonfluxBundleBuildRecord)

    async def get_operator_builds(self):
        """Get build records for the given operator nvrs or latest build records for all operators.

        :return: A dictionary of operator name to build records.
        """
        runtime = self.runtime
        assert runtime.konflux_db is not None, "konflux_db is not initialized. Doozer bug?"
        assert runtime.assembly is not None, "assembly is not initialized. Doozer bug?"
        dgk_records: Dict[str, KonfluxBuildRecord] = {}  # operator name to build records
        if self.operator_nvrs:
            # Get build records for the given operator nvrs
            LOGGER.info("Fetching given nvrs from Konflux DB...")
            records = await runtime.konflux_db.get_build_records_by_nvrs(self.operator_nvrs, exclude_large_columns=True)
            for record in records:
                assert record is not None and isinstance(record, KonfluxBuildRecord), "Invalid record. Doozer bug?"
                dgk_records[record.name] = record
            # Load image metas for the given operators
            runtime.images = list(dgk_records.keys())
            runtime.initialize(mode='images', clone_distgits=False)
            if getattr(runtime, 'assembly_type', None) is AssemblyTypes.OVERLAY:
                await runtime.overlay_plan.prepare_images(runtime.image_metas())
            for dgk in dgk_records.keys():
                metadata = runtime.image_map[dgk]
                if not metadata.is_olm_operator:
                    raise DoozerFatalError(f"Operator {dgk} does not have 'update-csv' config")
        else:
            # Get latest build records for all specified operators
            runtime.initialize(mode='images', clone_distgits=False)
            LOGGER.info("Fetching latest operator builds from Konflux DB...")
            operator_metas: List[ImageMetadata] = [
                operator_meta for operator_meta in runtime.ordered_image_metas() if operator_meta.is_olm_operator
            ]
            if getattr(runtime, 'assembly_type', None) is AssemblyTypes.OVERLAY:
                await runtime.overlay_plan.prepare_images(operator_metas)
            records = await asyncio.gather(
                *(metadata.get_latest_build(exclude_large_columns=True) for metadata in operator_metas)
            )
            not_found = [metadata.distgit_key for metadata, record in zip(operator_metas, records) if record is None]
            if not_found:
                raise IOError(f"Couldn't find build records for {not_found}")
            for metadata, record in zip(operator_metas, records):
                assert record is not None and isinstance(record, KonfluxBuildRecord)
                dgk_records[metadata.distgit_key] = record
        return dgk_records

    async def _get_bundle_build_for(
        self, operator_build: KonfluxBuildRecord, strict: bool = True, operand_nvrs: set[str] | None = None
    ) -> Optional[KonfluxBundleBuildRecord]:
        """Get bundle build record for the given operator build.

        :param operator_build: Operator build record.
        :return: Bundle build record.
        """
        operator_meta = self.runtime.image_map.get(operator_build.name)
        bundle_name = operator_meta.get_olm_bundle_short_name() if operator_meta else f"{operator_build.name}-bundle"
        LOGGER.info("Fetching bundle build for %s from Konflux DB...", operator_build.nvr)
        where = {
            "name": bundle_name,
            "group": self.runtime.group,
            "operator_nvr": operator_build.nvr,
            "outcome": str(KonfluxBuildOutcome.SUCCESS),
        }
        overlay = getattr(self.runtime, 'assembly_type', None) is AssemblyTypes.OVERLAY
        if not overlay:
            where["assembly"] = self.runtime.assembly
        bundle_build = await anext(
            (
                build
                async for build in self._db_for_bundles.search_builds_by_fields(where=where)
                if (operand_nvrs is None or (set(build.operand_nvrs) == operand_nvrs and build.image_pullspec))
                and (not overlay or self.runtime.overlay_plan.bundle_is_eligible(build))
                and (
                    self.runtime.assembly != "stream"
                    or bundle_matches_stream_visibility(
                        build.nvr, build.operator_nvr, build.operand_nvrs, BuildVisibility.PUBLIC
                    )
                )
            ),
            None,
        )
        if not bundle_build:
            if strict:
                raise IOError(f"Bundle build not found for {operator_build.name}. Please build the bundle first.")
            return None
        assert isinstance(bundle_build, KonfluxBundleBuildRecord)
        return bundle_build

    async def _get_bundle_build_by_nvr(self, nvr: str) -> Optional[KonfluxBundleBuildRecord]:
        """Find a successful bundle build by its exact NVR, regardless of assembly."""
        where = {
            "nvr": nvr,
            "outcome": str(KonfluxBuildOutcome.SUCCESS),
        }
        bundle_build = await anext(self._db_for_bundles.search_builds_by_fields(where=where, limit=1), None)
        if bundle_build is None:
            return None
        assert isinstance(bundle_build, KonfluxBundleBuildRecord)
        return bundle_build

    async def _rebase_and_build(
        self,
        rebaser: KonfluxOlmBundleRebaser,
        builder: KonfluxOlmBundleBuilder,
        image_meta: ImageMetadata,
        operator_build: KonfluxBuildRecord,
        git_auth_secret: Optional[str] = None,
    ) -> str | None:
        if self.stream_visibility is not None:
            return await self._build_stream_bundle(
                rebaser,
                builder,
                image_meta,
                git_auth_secret,
                operator_build=operator_build if self.operator_nvrs else None,
            )

        logger = LOGGER.getChild(f"[{image_meta.distgit_key}]")
        report = get_reporter().component('bundle', image_meta.distgit_key, dry_run=self.dry_run)
        async with report.preparing():
            input_release = self.release
            is_overlay = getattr(self.runtime, 'assembly_type', None) is AssemblyTypes.OVERLAY
            if is_overlay:
                input_release = (
                    input_release
                    if self.force and input_release
                    else await self._next_bundle_release(image_meta, operator_build)
                )
            elif not self.force or not input_release:
                logger.info("Checking if a previous bundle build exists...")
                bundle_build = await self._get_bundle_build_for(operator_build, strict=False)
                if bundle_build is not None:
                    logger.info(f"A previous bundle build already exists: {bundle_build.nvr}")
                    if not self.force:
                        logger.info("Skipping because --force is not set")
                        await report.set_status('Reused', reason='Existing successful bundle reused')
                        return bundle_build.nvr
                input_release = await self._next_bundle_release(image_meta, operator_build)

            logger.info("Rebasing OLM bundle...")
            reused = None

            async def find_existing(operands):
                nonlocal reused
                reused = await self._get_bundle_build_for(operator_build, strict=False, operand_nvrs=operands)
                return reused.nvr if reused else None

            if is_overlay and not self.force:
                nvr = await rebaser.rebase(image_meta, operator_build, input_release, find_existing=find_existing)
                if reused:
                    if self.runtime.record_logger:
                        self.runtime.record_logger.add_record(
                            'build_olm_bundle_konflux',
                            status=0,
                            operator_nvr=operator_build.nvr,
                            bundle_nvr=nvr,
                            reused='true',
                        )
                    await report.set_status('Reused', reason='Existing successful bundle reused')
                    return nvr
            else:
                nvr = await rebaser.rebase(image_meta, operator_build, input_release)

            # The assembly-scoped lookup above determines whether this assembly already has a
            # bundle for the operator. The resulting NVR, however, is derived from the operator's
            # labels and can collide with a bundle recorded under another assembly. Check the exact
            # NVR globally before starting a PipelineRun so a cross-assembly invocation cannot
            # create two successful builds with the same NVR.
            existing_build = await self._get_bundle_build_by_nvr(nvr)
            if existing_build is not None:
                raise ValueError(
                    f"Successful bundle NVR {nvr} already exists in DB! "
                    f"Existing build assembly: {existing_build.assembly}; "
                    f"pullspec: {existing_build.image_pullspec}. "
                    "To rebuild, use a different bundle release."
                )

            logger.info("Building OLM bundle...")
            await builder.build(image_meta, git_auth_secret=git_auth_secret)
            logger.info("Bundle build complete")
            return nvr

    async def _build_stream_bundle(
        self, rebaser, builder, image_meta, git_auth_secret, operator_build=None
    ) -> str | None:
        private = self.stream_visibility is BuildVisibility.PRIVATE
        if operator_build is not None and operator_build.assembly != "stream":
            raise DoozerFatalError(f"Requested operator {operator_build.nvr} is not a stream build")
        query = {"assembly": "stream", "honor_is": False, "exclude_large_columns": True}
        if not private:
            query["embargoed"] = False
            query["extra_patterns"] = KONFLUX_PUBLIC_IMAGE_PATTERNS
        operator = operator_build
        if (
            operator is not None
            and not private
            and self.public_operator_fallback
            and get_konflux_nvr_visibility(operator.nvr) is BuildVisibility.PRIVATE
        ):
            operator = None
        if operator is None:
            operator = await image_meta.get_latest_konflux_build(**query)
        if not operator or operator.assembly != "stream":
            raise DoozerFatalError(f"No eligible stream operator build for {image_meta.distgit_key}")
        operator_visibility = get_konflux_nvr_visibility(operator.nvr)
        if not private and operator_visibility is not BuildVisibility.PUBLIC:
            raise DoozerFatalError(f"No eligible public operator build for {image_meta.distgit_key}")

        release = self.release if self.force else None
        if not release:
            release = await self._next_bundle_release(image_meta, operator)
        reused = False

        async def find_existing(operands: set[str]) -> str | None:
            nonlocal reused
            where = {
                "name": image_meta.get_olm_bundle_short_name(),
                "group": self.runtime.group,
                "assembly": "stream",
                "operator_nvr": operator.nvr,
                "outcome": str(KonfluxBuildOutcome.SUCCESS),
            }
            async for bundle in self._db_for_bundles.search_builds_by_fields(where=where):
                if (
                    set(bundle.operand_nvrs) == operands
                    and bool(bundle.image_pullspec)
                    and bundle_matches_stream_visibility(
                        bundle.nvr, bundle.operator_nvr, bundle.operand_nvrs, self.stream_visibility
                    )
                ):
                    reused = True
                    return bundle.nvr
            return None

        try:
            nvr = await rebaser.rebase(
                image_meta, operator, release, find_existing=None if self.force else find_existing
            )
        except NoPrivateFixes:
            return None
        if not reused:
            if await self._get_bundle_build_by_nvr(nvr):
                raise DoozerFatalError(f"Successful bundle {nvr} already exists")
            await builder.build(image_meta, git_auth_secret=git_auth_secret)
        if self.runtime.record_logger:
            self.runtime.record_logger.add_record(
                "build_stream_bundle",
                operator_nvr=operator.nvr,
                bundle_nvr=nvr,
                planned="true" if self.dry_run and not reused else "false",
                reused=str(reused).lower(),
            )
        return nvr

    async def _next_bundle_release(self, image_meta: ImageMetadata, operator_build: KonfluxBuildRecord) -> str:
        """Allocate after all successful releases of this operator, across assemblies."""
        where = {
            "name": image_meta.get_olm_bundle_short_name(),
            "group": self.runtime.group,
            "operator_nvr": operator_build.nvr,
            "outcome": str(KonfluxBuildOutcome.SUCCESS),
        }
        is_overlay = getattr(self.runtime, 'assembly_type', None) is AssemblyTypes.OVERLAY
        if self.stream_visibility is not None or is_overlay:
            version = f"{operator_build.version}.{operator_build.release}"
            if self.stream_visibility is BuildVisibility.PRIVATE or is_overlay:
                version = re.sub(r"\.p2(?=\.|$)", ".p3", version)
            del where["operator_nvr"]
            where["version"] = version
        releases = [int(build.release) async for build in self._db_for_bundles.search_builds_by_fields(where=where)]
        return str(max(releases, default=0) + 1)

    @start_as_current_span_async(TRACER, "images:konflux:bundle")
    async def run(self):
        runtime = self.runtime
        if runtime.images and self.operator_nvrs:
            raise click.BadParameter("Do not specify operator NVRs when --images is specified")

        runtime.initialize(config_only=True)
        assembly = runtime.assembly
        if assembly is None:
            raise ValueError("Assemblies feature is disabled for this group. This is no longer supported.")
        assert runtime.konflux_db is not None, "konflux_db is not initialized. Doozer bug?"
        konflux_db = runtime.konflux_db
        konflux_db.bind(KonfluxBuildRecord)

        if self.stream_visibility is not None and (
            assembly != "stream" or runtime.group.startswith(("openshift-", "okd-"))
        ):
            raise ValueError("Stream visibility is only supported for layered product stream bundles")
        git_auth_options = {}
        if self.stream_visibility is BuildVisibility.PRIVATE:
            if not self.private_source_repo:
                raise ValueError("The private bundle flow requires a private source Git repository")
            org = await exectools.to_thread(require_private_github_repository, self.private_source_repo)
            git_auth_options["org"] = org
        elif self.private_source_repo:
            raise ValueError("A private source repository requires private stream visibility")

        dgk_records = await self.get_operator_builds()

        assert runtime.source_resolver is not None, "source_resolver is not initialized. Doozer bug?"
        assert runtime.group_config is not None, "group_config is not initialized. Doozer bug?"

        base_dir = Path(runtime.working_dir, constants.WORKING_SUBDIR_KONFLUX_BUILD_SOURCES)
        if self.private_source_repo:
            base_dir = base_dir.with_name(f"{base_dir.name}-private-fixes")

        rebaser = KonfluxOlmBundleRebaser(
            base_dir=base_dir,
            group=runtime.group,
            assembly=assembly,
            group_config=runtime.group_config,
            konflux_db=runtime.konflux_db,
            source_resolver=runtime.source_resolver,
            upcycle=runtime.upcycle,
            image_repo=self.image_repo,
            dry_run=self.dry_run,
            record_logger=runtime.record_logger,
            stream_visibility=self.stream_visibility,
            private_source_repo=self.private_source_repo,
        )

        builder = KonfluxOlmBundleBuilder(
            base_dir=base_dir,
            group=runtime.group,
            assembly=assembly,
            source_resolver=runtime.source_resolver,
            db=self._db_for_bundles,
            konflux_namespace=self.konflux_namespace,
            konflux_kubeconfig=self.konflux_kubeconfig,
            konflux_context=self.konflux_context,
            image_repo=self.image_repo,
            skip_checks=self.skip_checks,
            skip_tasks=self.skip_tasks,
            pipelinerun_template_url=self.plr_template,
            dry_run=self.dry_run,
            assembly_type=runtime.assembly_type,
            record_logger=runtime.record_logger,
            private_source_repo=self.private_source_repo,
            build_priority=resolve_bundle_build_priority(runtime.product, assembly, self.build_priority),
        )

        # Mint a per-invocation GitHub App token for git-clone auth
        git_auth_secret = await builder._konflux_client.ensure_git_auth_secret(
            namespace=self.konflux_namespace,
            **git_auth_options,
        )
        refresh_task = asyncio.create_task(
            builder._konflux_client.token_refresh_loop(namespace=self.konflux_namespace, **git_auth_options)
        )

        tasks = []
        for dgk, record in dgk_records.items():
            image_meta = runtime.image_map[dgk]
            tasks.append(
                asyncio.create_task(
                    self._rebase_and_build(rebaser, builder, image_meta, record, git_auth_secret=git_auth_secret)
                )
            )

        try:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            successful_nvrs = []
            failed_tasks = []
            errors = []
            for dgk, result in zip(dgk_records, results):
                if isinstance(result, Exception):
                    failed_tasks.append(dgk)
                    stack_trace = ''.join(traceback.TracebackException.from_exception(result).format())
                    errors.append(
                        {
                            "operator": dgk,
                            "operator_nvr": dgk_records[dgk].nvr,
                            "bundle_nvr": None,
                            "error": str(result),
                            "traceback": stack_trace,
                        }
                    )
                    LOGGER.error(f"Failed to rebase/build OLM bundle for {dgk}: {result}; {stack_trace}")
                elif result is not None:
                    successful_nvrs.append(result)
        finally:
            refresh_task.cancel()
            try:
                await refresh_task
            except asyncio.CancelledError:
                pass
            try:
                await builder._konflux_client.delete_git_auth_secret(
                    namespace=self.konflux_namespace,
                )
                await builder._konflux_client.cleanup_stale_git_auth_secrets(
                    namespace=self.konflux_namespace,
                )
            except Exception as e:
                LOGGER.warning("Failed to cleanup git-auth secrets: %s", e)

        if self.output == 'json':
            output_data = {
                "nvrs": successful_nvrs,
                "errors": errors,
                "failed_count": len(failed_tasks),
                "success_count": len(successful_nvrs),
            }
            click.echo(json.dumps(output_data, indent=4))
            if failed_tasks:
                LOGGER.error(f"Failed to rebase/build bundles: {failed_tasks}")
                sys.exit(1)
        elif failed_tasks:
            raise DoozerFatalError(f"Failed to rebase/build bundles: {failed_tasks}")
        LOGGER.info("Build complete")


@cli.command("beta:images:konflux:bundle", short_help="Rebase and build an OLM bundle for an operator with Konflux.")
@click.argument('operator_nvrs', nargs=-1, required=False)
@click.option(
    "-f",
    "--force",
    required=False,
    is_flag=True,
    help="Perform a build even if previous bundles for given NVRs already exist",
)
@click.option(
    '--dry-run',
    default=False,
    is_flag=True,
    help='Do not push to build repo or build anything, but print what would be done.',
)
@click.option(
    '--konflux-kubeconfig', metavar='PATH', help='Path to the kubeconfig file to use for Konflux cluster connections.'
)
@click.option(
    '--konflux-context',
    metavar='CONTEXT',
    help='The name of the kubeconfig context to use for Konflux cluster connections.',
)
@click.option(
    '--konflux-namespace',
    metavar='NAMESPACE',
    default=KONFLUX_DEFAULT_NAMESPACE,
    help='The namespace to use for Konflux cluster connections.',
)
@click.option('--image-repo', default=constants.KONFLUX_DEFAULT_IMAGE_REPO, help='Push images to the specified repo.')
@click.option('--skip-checks', default=False, is_flag=True, help='Skip all post build checks')
@click.option(
    '--skip-task',
    'skip_tasks',
    multiple=True,
    help='Remove a named Tekton task from the PipelineRun. Repeatable (e.g. --skip-task clair-scan --skip-task sast-snyk-check).',
)
@click.option(
    '--build-priority',
    type=click.Choice([str(priority) for priority in range(1, 11)]),
    default=None,
    help='Kueue priority: defaults to 3 for LP stream bundles, otherwise 7; release preparation requests 2.',
)
@click.option("--release", metavar='RELEASE', help="Release string to populate in bundle's Dockerfiles.")
@click.option(
    "--stream-visibility", type=click.Choice(["public", "private"]), help="Select layered product stream bundle inputs."
)
@click.option("--private-source-repo", help="Private Git repository for generated private fixes bundle source.")
@click.option(
    "--public-operator-fallback",
    is_flag=True,
    help="Allow the public stream flow to select a public operator when given a private operator NVR.",
)
@click.option(
    '--plr-template',
    required=False,
    default=constants.KONFLUX_DEFAULT_BUNDLE_BUILD_PLR_TEMPLATE_URL,
    help='Use a custom PipelineRun template to build the bundle. Overrides the default template from openshift-priv/art-konflux-template',
)
@click.option(
    '--output',
    '-o',
    type=click.Choice(['json'], case_sensitive=False),
    default='json',
    help='Output format for the build records.',
)
@pass_runtime
@click_coroutine
async def images_konflux_bundle(
    runtime: Runtime,
    operator_nvrs: Tuple[str, ...],
    force: bool,
    dry_run: bool,
    konflux_kubeconfig: Optional[str],
    konflux_context: Optional[str],
    konflux_namespace: str,
    image_repo: str,
    skip_checks: bool,
    skip_tasks: tuple,
    release: Optional[str],
    plr_template: str,
    output: str,
    stream_visibility: str | None,
    private_source_repo: str | None,
    public_operator_fallback: bool = False,
    build_priority: str | None = None,
):
    cli = KonfluxBundleCli(
        runtime=runtime,
        operator_nvrs=operator_nvrs,
        force=force,
        dry_run=dry_run,
        konflux_kubeconfig=konflux_kubeconfig,
        konflux_context=konflux_context,
        konflux_namespace=konflux_namespace,
        image_repo=image_repo,
        skip_checks=skip_checks,
        skip_tasks=skip_tasks,
        release=release,
        plr_template=plr_template,
        output=output,
        stream_visibility=BuildVisibility[stream_visibility.upper()] if stream_visibility else None,
        private_source_repo=private_source_repo,
        public_operator_fallback=public_operator_fallback,
        build_priority=build_priority,
    )
    await cli.run()


class BundleStageReleaseRelatedImagesCli:
    """Stage-release operator + operand images (bundle related images) via a Konflux advisory-stage ReleasePlan.

    Runs at the end of the bundle build job, before FBC builds are triggered. Each operator gets its own
    Snapshot/Release, created one after another, so a failure is contained to the operator that caused it.
    The release plan is resolved from the product version in group config (MAJOR.MINOR),
    not from the OCP version.
    """

    def __init__(
        self,
        runtime: Runtime,
        operator_nvrs: Tuple[str, ...],
        stage_release_plan: Optional[str],
        konflux_kubeconfig: Optional[str],
        konflux_context: Optional[str],
        konflux_namespace: str,
        dry_run: bool,
        bundle_nvrs: tuple[str, ...] = (),
    ):
        self.runtime = runtime
        self.operator_nvrs = operator_nvrs
        self.exact_bundle_nvrs = dict(zip(operator_nvrs, bundle_nvrs, strict=True)) if bundle_nvrs else {}
        self.stage_release_plan = stage_release_plan
        self.konflux_kubeconfig = konflux_kubeconfig
        self.konflux_context = konflux_context
        self.konflux_namespace = konflux_namespace
        self.dry_run = dry_run
        self._logger = LOGGER.getChild("BundleStageReleaseRelatedImagesCli")
        self._db_for_bundles = KonfluxDb()
        self._db_for_bundles.bind(KonfluxBundleBuildRecord)

    async def run(self):
        runtime = self.runtime
        runtime.initialize(config_only=True)
        assembly = runtime.assembly

        if assembly != "stream":
            self._logger.info("Assembly is '%s' (not 'stream'); skipping stage release of related images", assembly)
            return

        assert runtime.konflux_db is not None, "konflux_db is not initialized. Doozer bug?"
        runtime.konflux_db.bind(KonfluxBuildRecord)

        # Prefer group name for product version (handles products like RHOSDT
        # where group.yml version is the upstream version, not the product version).
        # Layered products (e.g. ACM) set `version: 2.16.0` in group.yml; MAJOR/MINOR there are the OCP
        # version used for the brew branch — do NOT use them for product version resolution.
        # OCP groups (e.g. openshift-5.0) have no `version:` field; MAJOR/MINOR ARE the product version.
        # MissingModel.__bool__ is False, so `if version_str:` is the correct guard for the missing case.
        assert runtime.group_config is not None, "group_config is not initialized. Doozer bug?"
        version_str = runtime.group_config.version
        group_version = product_version_from_group_name(runtime.group)
        if group_version:
            product_major, product_minor = group_version
        elif version_str:
            parts = str(version_str).split(".")
            product_major, product_minor = int(parts[0]), int(parts[1])
        else:
            product_major = int(runtime.group_config.vars.MAJOR)
            product_minor = int(runtime.group_config.vars.MINOR)

        # Resolve release plan once (same for all operators in this group)
        release_plan = self.stage_release_plan
        if not release_plan:
            release_plan = resolve_konflux_fbc_stage_release_plan(runtime.product, product_major, product_minor)
        if not release_plan:
            self._logger.info(
                "No stage release plan configured for product '%s' (%d.%d); skipping stage release",
                runtime.product,
                product_major,
                product_minor,
            )
            return

        # Look up operator build records. strict=False so a single missing NVR is reported against that
        # operator only, instead of raising and taking down every other operator's stage release.
        records = await runtime.konflux_db.get_build_records_by_nvrs(
            list(self.operator_nvrs), strict=False, exclude_large_columns=True, group=runtime.group
        )
        resolved: List[Tuple[str, KonfluxBuildRecord]] = []
        failed_nvrs: List[str] = []
        for nvr, record in zip(self.operator_nvrs, records):
            if record is None:
                self._logger.error("No build record found for operator NVR %s", nvr)
                self._add_record(nvr, operator=None, error=f"No build record found for operator NVR {nvr}")
                failed_nvrs.append(nvr)
            else:
                resolved.append((nvr, record))

        if not resolved:
            raise DoozerFatalError(f"No build records found for operator NVRs: {self.operator_nvrs}")

        # NOTE: this second initialize() is not skipped only because the config_only call above
        # returns before Runtime sets self.initialized. If that ever changes, the
        # `if self.initialized: return` guard would swallow this call and leave image_map empty.
        runtime.images = [r.name for _, r in resolved]
        runtime.initialize(mode='images', clone_distgits=False)

        konflux_client = KonfluxClient.from_kubeconfig(
            default_namespace=self.konflux_namespace,
            config_file=self.konflux_kubeconfig,
            context=self.konflux_context,
            dry_run=self.dry_run,
        )

        # One Snapshot/Release per operator: an operator whose stage release fails must not prevent the
        # other operators in this job from being released and moving on to their FBC builds.
        # All operators are stage-released in parallel via asyncio.gather — each operator's
        # Snapshot and Release are independent resources, so concurrent creation is safe.

        async def _release_one(nvr: str, record: KonfluxBuildRecord) -> None:
            """Stage-release a single operator, logging failures without propagating."""
            try:
                release_url = await self._stage_release_operator(
                    konflux_client=konflux_client,
                    record=record,
                    release_plan_name=release_plan,
                    assembly=assembly,
                )
            except Exception as e:  # noqa: BLE001 - failures are contained to this operator
                self._logger.error(
                    "Stage release failed for operator %s (%s): %s\n%s",
                    record.name,
                    nvr,
                    e,
                    ''.join(traceback.TracebackException.from_exception(e).format()),
                )
                self._add_record(nvr, operator=record.name, error=str(e))
                failed_nvrs.append(nvr)
            else:
                self._add_record(nvr, operator=record.name, release_url=release_url)

        await asyncio.gather(*[_release_one(nvr, record) for nvr, record in resolved])

        if failed_nvrs:
            raise DoozerFatalError(f"Stage release of related images failed for: {', '.join(failed_nvrs)}")
        self._logger.info("Stage release of related images completed for %d operator(s)", len(resolved))

    def _add_record(
        self,
        operator_nvr: str,
        operator: Optional[str],
        release_url: str = "",
        error: str = "",
    ):
        """Record this operator's stage release outcome in record.log for the calling pipeline.

        pyartcd reads these to drop failed operators from the FBC trigger list while letting the rest through.
        """
        if not self.runtime.record_logger:
            return
        # '|' is the record field separator; keep an error message from inventing fields
        message = error.replace("|", "/")[:500]
        self.runtime.record_logger.add_record(
            "stage_release_related_images",
            status=1 if error else 0,
            operator_nvr=operator_nvr,
            operator=operator or "",
            release_url=release_url,
            message=message,
        )

    async def _stage_release_operator(
        self,
        konflux_client: KonfluxClient,
        record: KonfluxBuildRecord,
        release_plan_name: str,
        assembly: str,
    ) -> str:
        """Stage-release one operator's related images (itself + its operands). Returns the release URL."""
        runtime = self.runtime
        operator_name = record.name
        operator_meta = runtime.image_map.get(operator_name)
        if not operator_meta:
            raise DoozerFatalError(f"No image metadata for operator '{operator_name}'; cannot resolve bundle name")

        where = {
            "name": operator_meta.get_olm_bundle_short_name(),
            "group": runtime.group,
            "operator_nvr": record.nvr,
            "outcome": str(KonfluxBuildOutcome.SUCCESS),
        }
        if bundle_nvr := self.exact_bundle_nvrs.get(record.nvr):
            where.update(nvr=bundle_nvr, assembly=assembly)
        bundle_build = await anext(
            (
                build
                async for build in self._db_for_bundles.search_builds_by_fields(where=where)
                if assembly != "stream"
                or bundle_matches_stream_visibility(
                    build.nvr, build.operator_nvr, build.operand_nvrs, BuildVisibility.PUBLIC
                )
            ),
            None,
        )
        if not bundle_build:
            raise DoozerFatalError(f"No standard bundle build found for operator {operator_name} ({record.nvr})")
        if bundle_nvr and assembly == "stream":
            for nvr in (bundle_build.nvr, record.nvr, *bundle_build.operand_nvrs):
                if nvr != "external" and get_konflux_nvr_visibility(nvr) is not BuildVisibility.PUBLIC:
                    raise DoozerFatalError(f"Standard stage release cannot use private build {nvr}")

        release_data = None
        # An override plan may intentionally exclude the operator from its mapping.
        if not self.dry_run and not self.stage_release_plan and not runtime.group.startswith("openshift-"):
            try:
                csv = await load_csv_from_bundle(bundle_build, "manifests/")
                version = VersionInfo.parse(csv["spec"]["version"])
            except (OSError, KeyError, TypeError, ValueError, YAMLError) as exc:
                raise DoozerFatalError(
                    f"Cannot read CSV version from bundle {bundle_build.nvr} for operator {record.nvr}: {exc}"
                ) from exc

            # OCI tags use underscores in place of SemVer's build metadata separator.
            version_tag = str(version).replace("+", "_")
            tag = f"v{version_tag}"
            if len(tag) > 128:
                raise DoozerFatalError(
                    f"CSV version tag {tag!r} from bundle {bundle_build.nvr} for operator {record.nvr} "
                    "exceeds the 128-character tag limit"
                )
            # Apply both CSV version tags to the operator, operands, and bundle in this snapshot.
            release_data = {
                "mapping": {
                    "defaults": {"tags": [tag, version_tag]},
                },
            }

        # Dedup by component name within this operator: an operator can list itself among its operands.
        components: Dict[str, dict] = {}
        for build in await get_referenced_images(runtime.konflux_db, bundle_build):
            name = build.get_konflux_component_name()
            if name in components:
                continue
            components[name] = {
                "name": name,
                "source": {"git": {"url": build.rebase_repo_url, "revision": build.rebase_commitish}},
                "containerImage": build.image_pullspec,
            }

        # Include the bundle build itself in the snapshot
        bundle_component_name = bundle_build.get_konflux_component_name()
        if bundle_component_name not in components:
            components[bundle_component_name] = {
                "name": bundle_component_name,
                "source": {"git": {"url": bundle_build.rebase_repo_url, "revision": bundle_build.rebase_commitish}},
                "containerImage": bundle_build.image_pullspec,
            }

        if not components:
            self._logger.info(
                "No related image builds found for operator %s (%s); nothing to stage-release",
                operator_name,
                record.nvr,
            )
            return ""

        self._logger.info(
            "Stage-releasing %d related image(s) for operator %s (%s) via ReleasePlan '%s'...",
            len(components),
            operator_name,
            record.nvr,
            release_plan_name,
        )
        release_url = await self._stage_release(
            konflux_client=konflux_client,
            components=sorted(components.values(), key=lambda c: c["name"]),
            release_plan_name=release_plan_name,
            group=runtime.group,
            assembly=assembly,
            operator_name=operator_name,
            operator_nvr=record.nvr,
            release_data=release_data,
        )
        self._logger.info("Stage release succeeded for operator %s (%s): %s", operator_name, record.nvr, release_url)
        return release_url

    async def _stage_release(
        self,
        konflux_client: KonfluxClient,
        components: List[dict],
        release_plan_name: str,
        group: str,
        assembly: str,
        operator_name: str,
        operator_nvr: str,
        release_data: Optional[dict] = None,
    ) -> str:
        """Create one Snapshot + Release for one operator's related images and wait for it.

        Returns the release URL.
        """
        application_name = util.konflux_application_name(group)
        # Snapshot names are generated server-side: two operators truncated to the same 63-char DNS label
        # would otherwise collide.
        # 63-char DNS label budget: "fbc-ri-stage-" (13) + group + "-" + operator + "-" + 5 chars the
        # apiserver appends for generateName.
        group_safe = normalize_k8s_dns_label(group, max_length=20)
        operator_safe = normalize_k8s_dns_label(operator_name, max_length=max(1, 43 - len(group_safe)))
        generate_name = f"fbc-ri-stage-{group_safe}-{operator_safe}-"

        if self.dry_run:
            self._logger.info(
                "[DRY-RUN] Would create Snapshot '%s*' with %d component(s) and Release via '%s'",
                generate_name,
                len(components),
                release_plan_name,
            )
            return "https://dry-run.invalid"

        # Create Snapshot
        snapshot_obj = {
            "apiVersion": API_VERSION,
            "kind": KIND_SNAPSHOT,
            "metadata": {
                "generateName": generate_name,
                "namespace": self.konflux_namespace,
                "labels": {
                    "test.appstudio.openshift.io/type": "override",
                    "appstudio.openshift.io/application": application_name,
                    # This workflow creates and waits for its own Release below.
                    "release.appstudio.openshift.io/auto-release": "false",
                },
            },
            "spec": {"application": application_name, "components": components},
        }
        result_snapshot = await konflux_client._create(snapshot_obj)
        snapshot_name = result_snapshot.metadata.name
        snapshot_url = konflux_client.resource_url(result_snapshot)
        self._logger.info("Created Snapshot %s (%s)", snapshot_name, snapshot_url)

        # Wait for Snapshot to be readable
        timeout_s, poll_s, elapsed = 60, 10, 0
        while elapsed < timeout_s:
            try:
                await konflux_client._get(API_VERSION, KIND_SNAPSHOT, snapshot_name)
                break
            except k8s_exceptions.NotFoundError:
                await asyncio.sleep(poll_s)
                elapsed += poll_s
        else:
            raise RuntimeError(f"Snapshot {snapshot_name} not available after 1 minute")

        # Verify ReleasePlan exists before creating Release
        try:
            await konflux_client._get(API_VERSION, KIND_RELEASE_PLAN, release_plan_name)
        except k8s_exceptions.NotFoundError:
            raise RuntimeError(
                f"ReleasePlan '{release_plan_name}' not found in namespace '{self.konflux_namespace}'. "
                "Ensure ART-17452 has landed and the ReleasePlan name is correct."
            ) from None

        # Create Release
        release_annotations = {
            "art.redhat.com/kind": "bundle-ri-stage-release",
            "art.redhat.com/group": group,
            "art.redhat.com/assembly": assembly,
            "art.redhat.com/distgit-key": operator_name,
            "art.redhat.com/operator-nvr": operator_nvr,
        }
        if job_url := os.getenv("BUILD_URL"):
            release_annotations["art.redhat.com/job-url"] = job_url

        release_obj = {
            "apiVersion": API_VERSION,
            "kind": KIND_RELEASE,
            "metadata": {
                "generateName": generate_name,
                "namespace": self.konflux_namespace,
                "labels": {"appstudio.openshift.io/application": application_name},
                "annotations": release_annotations,
            },
            "spec": {"releasePlan": release_plan_name, "snapshot": snapshot_name},
        }
        if release_data:
            release_obj["spec"]["data"] = release_data
        created_release = await konflux_client._create(release_obj)
        release_name = created_release.metadata.name
        release_url = konflux_client.resource_url(created_release)
        self._logger.info("Created Release %s for Snapshot %s (%s)", release_name, snapshot_name, release_url)

        released = KubeCondition.find_condition(await konflux_client.wait_for_release(release_name), 'Released')
        if not released or released.status != "True" or released.reason != "Succeeded":
            raise RuntimeError(
                f"Stage release {release_name} for {operator_nvr} did not succeed "
                f"({released.reason if released else 'no Released condition'}): "
                f"{released.message if released else 'timed out'}. See {release_url}"
            )
        self._logger.info("Stage release %s succeeded", release_name)
        return release_url


@cli.command(
    "beta:bundle:stage-release-related-images",
    short_help="Stage-release bundle related images (operator + operands) before FBC builds are triggered.",
)
@click.option(
    '--konflux-kubeconfig', metavar='PATH', help='Path to the kubeconfig file to use for Konflux cluster connections.'
)
@click.option(
    '--konflux-context',
    metavar='CONTEXT',
    help='The name of the kubeconfig context to use for Konflux cluster connections.',
)
@click.option(
    '--konflux-namespace',
    metavar='NAMESPACE',
    default=KONFLUX_DEFAULT_NAMESPACE,
    help='The namespace to use for Konflux cluster connections.',
)
@click.option(
    "--stage-release-plan",
    metavar="NAME",
    default=None,
    help="Override the auto-resolved Konflux ReleasePlan and use its configured tags.",
)
@click.option(
    '--dry-run', default=False, is_flag=True, help='Do not create Snapshots/Releases, only print what would be done.'
)
@click.argument('operator_nvrs', nargs=-1, required=True)
@click.option(
    '--bundle-nvr', 'bundle_nvrs', multiple=True, help='Exact bundle NVR for each operator, in the same order.'
)
@pass_runtime
@click_coroutine
async def bundle_stage_release_related_images(
    runtime: Runtime,
    konflux_kubeconfig: Optional[str],
    konflux_context: Optional[str],
    konflux_namespace: str,
    stage_release_plan: Optional[str],
    dry_run: bool,
    operator_nvrs: Tuple[str, ...],
    bundle_nvrs: tuple[str, ...] = (),
):
    """Stage-release operator and operand images to the advisory before FBC builds.

    Takes operator NVRs and, for each one in turn, looks up its bundle build, extracts the referenced
    images (operator + operands), and releases them through a Konflux advisory-stage ReleasePlan as its
    own Snapshot/Release. One operator's failure does not stop the others: every outcome is written to
    record.log as a `stage_release_related_images` entry, and the command exits non-zero if any operator
    failed so the caller can drop just those operators.

    Only runs for the 'stream' assembly. If no release plan is configured for the product, the command
    exits successfully without doing anything.
    """
    if not konflux_kubeconfig:
        konflux_kubeconfig = os.environ.get('KONFLUX_SA_KUBECONFIG')

    stage_cli = BundleStageReleaseRelatedImagesCli(
        runtime=runtime,
        operator_nvrs=operator_nvrs,
        stage_release_plan=stage_release_plan,
        konflux_kubeconfig=konflux_kubeconfig,
        konflux_context=konflux_context,
        konflux_namespace=konflux_namespace,
        dry_run=dry_run,
        bundle_nvrs=bundle_nvrs,
    )
    await stage_cli.run()
