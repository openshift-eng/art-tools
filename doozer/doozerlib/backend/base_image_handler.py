"""
Konflux snapshot → release orchestration for OCP base / golang-builder images.

:class:`BaseImageHandler` accepts exactly one :class:`BaseImageSnapshotInput` per run. Hydration from Konflux DB for the
CLI lives in ``doozerlib.cli.images`` (see ``images:release-to-base-repo``).
"""

import asyncio
import os
from dataclasses import dataclass
from typing import Optional, Tuple

from artcommonlib import logutil
from artcommonlib.model import Missing
from artcommonlib.util import (
    get_utc_now_formatted_str,
    normalize_group_name_for_k8s,
    normalize_k8s_dns_label,
    resolve_konflux_base_image_release_targets,
    resolve_konflux_kubeconfig_by_product,
    resolve_konflux_namespace_by_product,
    validate_k8s_dns_label,
)
from doozerlib import util as doozer_util
from doozerlib.backend.konflux_client import API_VERSION, KIND_RELEASE, KIND_RELEASE_PLAN, KIND_SNAPSHOT, KonfluxClient
from kubernetes.dynamic import exceptions


def _truncate_for_k8s_name(name: str, max_len: int) -> str:
    """Truncate *name* to *max_len* chars, stripping any trailing dash."""
    if len(name) <= max_len:
        return name
    return name[:max_len].rstrip('-')


def _software_lifecycle_phase(runtime) -> Optional[str]:
    """Return group.yml software_lifecycle.phase when configured on the runtime."""
    group_config = getattr(runtime, 'group_config', None)
    if group_config in (None, Missing):
        return None
    software_lifecycle = getattr(group_config, 'software_lifecycle', None)
    if software_lifecycle in (None, Missing):
        return None
    phase = getattr(software_lifecycle, 'phase', None)
    if phase in (None, Missing):
        return None
    return str(phase)


@dataclass(frozen=True)
class BaseImageSnapshotInput:
    """One base-image snapshot component (container + optional source git for the Konflux Snapshot CR)."""

    nvr: str
    distgit_key: str
    container_image: str
    rebase_repo_url: str = ''
    rebase_commitish: str = ''
    is_golang_builder: bool = False


@dataclass(frozen=True)
class BaseImageReleaseResult:
    """Outcome and tracking information from :meth:`BaseImageHandler.snapshot_release`."""

    release_name: str
    snapshot_name: str
    nvr: str
    release_pipeline: str
    released_pullspec: str
    failure_reason: str = ""


class BaseImageHandler:
    """
    Create a Konflux Snapshot for the product's base-image Application with **one** component, then a Release using
    the product's silent base-image ReleasePlan, and wait until the Release reports success.

    The handler can also be used for non-base-image release workflows (e.g. standalone stage releases) by passing
    explicit ``release_plan_name`` and ``application_name`` overrides to ``__init__``.  When these are provided the
    automatic base-image-specific resolution is skipped, making the handler a generic Snapshot→Release executor.
    """

    def __init__(
        self,
        runtime,
        dry_run: bool = False,
        *,
        release_plan_name: Optional[str] = None,
        application_name: Optional[str] = None,
        namespace: Optional[str] = None,
        kubeconfig: Optional[str] = None,
        context: Optional[str] = None,
    ):
        self.runtime = runtime
        self.dry_run = dry_run
        self.logger = logutil.EntityLoggingAdapter(self.runtime.logger, extra={'entity': 'base-image'})

        self.namespace = namespace or resolve_konflux_namespace_by_product(self.runtime.product, None)
        resolved_kubeconfig = kubeconfig or resolve_konflux_kubeconfig_by_product(self.runtime.product, None)

        if release_plan_name is not None and application_name is not None:
            # Caller-supplied overrides: skip base-image-specific resolution.
            self.base_image_release_plan = release_plan_name
            self.base_image_application = application_name
        else:
            lifecycle_phase = _software_lifecycle_phase(self.runtime)
            resolved_plan, resolved_application = resolve_konflux_base_image_release_targets(
                self.runtime.product,
                lifecycle_phase=lifecycle_phase,
            )
            self.base_image_release_plan = resolved_plan
            self.base_image_application = resolved_application

        self.logger.info(
            f"Base image Konflux targets: namespace={self.namespace} "
            f"releasePlan={self.base_image_release_plan} application={self.base_image_application}"
        )

        self.konflux_client = KonfluxClient.from_kubeconfig(
            default_namespace=self.namespace,
            config_file=resolved_kubeconfig,
            context=context,
            dry_run=dry_run,
        )

    def _scoped_logger(self, entity: str):
        return logutil.EntityLoggingAdapter(self.runtime.logger, extra={'entity': entity})

    def _get_snapshot_url(self, snapshot_name: str) -> str:
        """
        Construct the Konflux UI URL for a snapshot.

        Args:
            snapshot_name: The name of the snapshot resource.

        Returns:
            The Konflux UI URL for the snapshot.
        """
        # Build a minimal resource dict to pass to resource_url()
        resource_dict = {
            'kind': 'Snapshot',
            'metadata': {
                'name': snapshot_name,
                'namespace': self.namespace,
                'labels': {
                    'appstudio.openshift.io/application': self.base_image_application,
                },
            },
        }
        return self.konflux_client.resource_url(resource_dict)

    async def snapshot_release(
        self, snapshot_input: BaseImageSnapshotInput, *, on_demand: bool = False
    ) -> Optional[BaseImageReleaseResult]:
        """
        Run snapshot→release for exactly one base-image component.

        An on-demand caller must already have checked that the selected image can be published.

        Returns:
            :class:`BaseImageReleaseResult` on success, else ``None``.
        """
        self.logger = self._scoped_logger(f"containers/{snapshot_input.distgit_key}")

        if not snapshot_input.container_image:
            self.logger.error(f"No container image pullspec (nvr={snapshot_input.nvr})")
            return None

        metadata = self.runtime.image_map.get(snapshot_input.distgit_key)
        if metadata is None:
            self.logger.error("Image metadata not found in runtime.image_map")
            return None

        self.logger = self._scoped_logger(metadata.qualified_key)

        if not on_demand and not metadata.should_trigger_base_image_release():
            self.logger.warning("Does not qualify for base image release workflow")
            return None

        if snapshot_input.rebase_repo_url and snapshot_input.rebase_commitish:
            self.logger.debug("Snapshot input includes source git revision")
        else:
            self.logger.warning("No source git URL/revision on snapshot input")

        component = self._build_component_from_snapshot_input(snapshot_input)
        self.logger.info(f"Starting snapshot-release (nvr={snapshot_input.nvr}, component={component['name']})")

        snapshot_name = await self._snapshot_from_component(component)
        if not snapshot_name:
            self.logger.error("Failed to create snapshot")
            return None

        result = await self._create_release_from_snapshot(snapshot_name, snapshot_input, component["name"])
        if not result:
            # Release creation failed, but we have the snapshot - return partial result with snapshot URL for tracking
            snapshot_url = self._get_snapshot_url(snapshot_name)
            self.logger.error(
                f"Failed to create release (snapshot={snapshot_name}), returning partial result with snapshot URL"
            )
            return BaseImageReleaseResult(
                release_name='',
                snapshot_name=snapshot_name,
                nvr=snapshot_input.nvr,
                release_pipeline=snapshot_url,  # Use snapshot URL as fallback when release wasn't created
                released_pullspec='',  # No pullspec on failure
                failure_reason="Failed to create the Konflux release",
            )

        release_name, release_url = result

        succeeded, failure_reason = await self._wait_for_release_result(release_name)
        if not succeeded:
            self.logger.error(f"Release did not complete successfully (release={release_name})")
            # Return partial result with release_pipeline URL for failure tracking
            return BaseImageReleaseResult(
                release_name=release_name,
                snapshot_name=snapshot_name,
                nvr=snapshot_input.nvr,
                release_pipeline=release_url,
                released_pullspec='',  # No pullspec on failure
                failure_reason=failure_reason,
            )

        released_pullspec = doozer_util.rh_art_images_base_pullspec(snapshot_input.nvr)

        self.logger.info(
            f"Snapshot-release completed (nvr={snapshot_input.nvr}, snapshot={snapshot_name}, release={release_name})"
        )

        return BaseImageReleaseResult(
            release_name=release_name,
            snapshot_name=snapshot_name,
            nvr=snapshot_input.nvr,
            release_pipeline=release_url,
            released_pullspec=released_pullspec,
        )

    def _build_component_from_snapshot_input(self, snapshot_input: BaseImageSnapshotInput) -> dict:
        """One Konflux snapshot component dict from :class:`BaseImageSnapshotInput`."""
        app_name = doozer_util.konflux_application_name(self.runtime.group_config.name)
        nvr = snapshot_input.nvr

        if snapshot_input.is_golang_builder:
            comp_name = doozer_util.konflux_golang_builder_component_name(nvr, distgit_key=snapshot_input.distgit_key)
        else:
            comp_name = doozer_util.konflux_image_component_name(app_name, snapshot_input.distgit_key)

        component = {
            "name": comp_name,
            "containerImage": snapshot_input.container_image,
        }

        if snapshot_input.rebase_repo_url and snapshot_input.rebase_commitish:
            component["source"] = {
                "git": {
                    "url": snapshot_input.rebase_repo_url,
                    "revision": snapshot_input.rebase_commitish,
                }
            }
            self.logger.debug("Added source git from snapshot input")

        return component

    async def _snapshot_from_component(self, component: dict, extra_labels: Optional[dict] = None) -> Optional[str]:
        """Build Snapshot CR with one component and create it in Konflux.

        Args:
            component: Snapshot component dict (``name``, ``containerImage``, optional ``source``).
            extra_labels: Additional labels merged into the Snapshot metadata (e.g.
                ``{"release.appstudio.openshift.io/auto-release": "false"}``).
        """
        try:
            timestamp = get_utc_now_formatted_str()
            # The component name already carries the version (e.g. "ose-4-15-openshift-enterprise-base-rhel9"),
            # so embedding group_safe in the snapshot name is redundant and wastes budget.
            # With only {component_safe}-{timestamp}, the component gets up to 63 - len(timestamp) - 1 chars,
            # which avoids collisions between long component names that previously truncated to the same prefix.
            component_safe = normalize_k8s_dns_label(component["name"], max_length=63 - len(timestamp) - 1)
            if not component_safe:
                raise ValueError(
                    f"Component name '{component['name']}' produces invalid normalized name for Kubernetes"
                )
            snapshot_name = f"{component_safe}-{timestamp}"
            validate_k8s_dns_label(snapshot_name, "Generated snapshot name")

            if self.dry_run:
                self.logger.info(f"[DRY-RUN] Would create snapshot {snapshot_name}")
                return snapshot_name

            labels = {
                "test.appstudio.openshift.io/type": "override",
                "appstudio.openshift.io/application": self.base_image_application,
            }
            if extra_labels:
                labels.update(extra_labels)

            snapshot_obj = {
                "apiVersion": API_VERSION,
                "kind": KIND_SNAPSHOT,
                "metadata": {
                    "name": snapshot_name,
                    "namespace": self.namespace,
                    "labels": labels,
                },
                "spec": {
                    "application": self.base_image_application,
                    "components": [component],
                },
            }

            return await self._create_snapshot_object(snapshot_obj)

        except Exception as e:
            self.logger.error(f"Failed to create snapshot ({type(e).__name__}: {e})")
            return None

    async def _create_snapshot_object(self, snapshot_obj) -> Optional[str]:
        """Create snapshot resource with unique timestamped name."""
        try:
            result_snapshot = await self.konflux_client._create(snapshot_obj)
            snapshot_url = self.konflux_client.resource_url(result_snapshot)
            name = result_snapshot.metadata.name
            self.logger.info(f"Created snapshot {name} ({snapshot_url})")
            return name
        except Exception as e:
            meta_name = snapshot_obj.get("metadata", {}).get("name", "")
            self.logger.error(f"Failed to create snapshot object (name={meta_name}): {type(e).__name__}: {e}")
            return None

    async def _create_release_from_snapshot(
        self,
        snapshot_name: str,
        snapshot_input: BaseImageSnapshotInput,
        component_name: str = "",
        extra_annotations: Optional[dict] = None,
    ) -> Optional[Tuple[str, str]]:
        """
        Create Konflux Release from snapshot using the product's silent base-image ReleasePlan.

        Args:
            snapshot_name: Snapshot resource name.
            snapshot_input: Base-image component input (NVR and distgit key stored on Release annotations).
            component_name: Konflux component name, included in the Release generateName for traceability.
            extra_annotations: Additional or overriding annotations merged into the Release metadata.
                Use to customise ``art.redhat.com/kind`` etc. for non-base-image workflows.

        Returns:
            ``(release_name, release_console_url)`` or ``None`` on failure.
        """
        try:
            validate_k8s_dns_label(snapshot_name, "Release snapshot reference")

            if not self.dry_run:
                self.logger.info(f"Verifying release plan {self.base_image_release_plan} exists")
                try:
                    await self.konflux_client._get(API_VERSION, KIND_RELEASE_PLAN, self.base_image_release_plan)
                except exceptions.NotFoundError:
                    raise RuntimeError(
                        f"Release plan {self.base_image_release_plan} not found in namespace {self.namespace}"
                    ) from None

                self.logger.info(f"Waiting for snapshot {snapshot_name} to become available")
                snapshot_available = await self._wait_for_snapshot_availability(snapshot_name)
                if not snapshot_available:
                    raise RuntimeError(f"Snapshot {snapshot_name} did not become available in time")

            group_safe = normalize_group_name_for_k8s(self.runtime.group)
            release_annotations = {
                "art.redhat.com/kind": "image",
                "art.redhat.com/group": self.runtime.group_config.name,
                "art.redhat.com/assembly": getattr(self.runtime, "assembly", "stream"),
                "art.redhat.com/env": "base-image-workflow",
                "art.redhat.com/nvr": snapshot_input.nvr,
                "art.redhat.com/distgit-key": snapshot_input.distgit_key,
            }
            if job_url := os.getenv("BUILD_URL"):
                release_annotations["art.redhat.com/job-url"] = job_url
            if extra_annotations:
                release_annotations.update(extra_annotations)

            comp_safe = _truncate_for_k8s_name(component_name, 248 - len(group_safe) - 1) if component_name else ""
            generate_name = f"{group_safe}-{comp_safe}-" if comp_safe else f"{group_safe}-base-image-release-"
            release_metadata = {
                "generateName": generate_name,
                "namespace": self.namespace,
                "labels": {
                    "appstudio.openshift.io/application": self.base_image_application,
                },
                "annotations": release_annotations,
            }

            release_obj = {
                "apiVersion": API_VERSION,
                "kind": KIND_RELEASE,
                "metadata": release_metadata,
                "spec": {
                    "releasePlan": self.base_image_release_plan,
                    "snapshot": snapshot_name,
                },
            }

            if self.dry_run:
                self.logger.info(
                    f"[DRY-RUN] Would create release for snapshot={snapshot_name} plan={self.base_image_release_plan}"
                )
                self.logger.debug(f"[DRY-RUN] Release object: {release_obj}")
                return f"dry-run-release-{snapshot_name}", "https://dry-run.invalid"

            created_release = await self.konflux_client._create(release_obj)
            release_name = created_release.metadata.name
            release_url = self.konflux_client.resource_url(created_release)

            self.logger.info(f"Created release {release_name} for snapshot {snapshot_name} ({release_url})")
            return release_name, release_url

        except Exception as e:
            self.logger.error(f"Failed to create release from snapshot {snapshot_name} ({type(e).__name__}: {e})")
            return None

    async def _wait_for_release_completion(self, release_name: str, timeout_minutes: int = 30) -> bool:
        """Wait for Konflux release ``Released/Succeeded`` condition."""
        succeeded, _ = await self._wait_for_release_result(release_name, timeout_minutes)
        return succeeded

    async def _wait_for_release_result(self, release_name: str, timeout_minutes: int = 30) -> tuple[bool, str]:
        """Wait for the Konflux release and return the failure reason when available."""
        try:
            if self.dry_run:
                return True, ""

            timeout_seconds = timeout_minutes * 60
            poll_interval = 30
            elapsed = 0

            while elapsed < timeout_seconds:
                try:
                    release_obj = await self.konflux_client._get(API_VERSION, KIND_RELEASE, release_name)
                    release_status = release_obj.get("status", {})
                    conditions = release_status.get("conditions", [])

                    for condition in conditions:
                        if condition.get("type") == "Released":
                            cond_status = condition.get("status")
                            reason = condition.get("reason", "")

                            if cond_status == "True" and reason == "Succeeded":
                                self.logger.info(f"Release {release_name} completed successfully")
                                return True, ""
                            elif cond_status == "False" and reason == "Failed":
                                message = condition.get("message") or "Konflux release failed"
                                self.logger.error(f"Release {release_name} failed: {message}")
                                for cond in conditions:
                                    if cond.get("type") == "ManagedPipelineProcessed" and cond.get("status") == "False":
                                        pipeline_msg = cond.get("message", "")
                                        if pipeline_msg:
                                            self.logger.error(f"Pipeline failure: {pipeline_msg}")
                                            message = pipeline_msg
                                return False, message
                            elif cond_status == "False" and reason == "Progressing":
                                if elapsed % 60 == 0:
                                    self.logger.info(
                                        f"Release {release_name} still progressing ({elapsed // 60} min elapsed)"
                                    )
                                break

                except exceptions.NotFoundError:
                    self.logger.error(f"Release {release_name} not found")
                    return False, "Konflux release was not found"

                await asyncio.sleep(poll_interval)
                elapsed += poll_interval

            self.logger.error(f"Release {release_name} timed out after {timeout_minutes} minutes")
            return False, f"Konflux release timed out after {timeout_minutes} minutes"

        except Exception as e:
            self.logger.error(f"Failed to monitor release {release_name}: {type(e).__name__}: {e}")
            return False, "Failed to monitor the Konflux release"

    async def _wait_for_snapshot_availability(self, snapshot_name: str, timeout_minutes: int = 1) -> bool:
        """Wait until Snapshot object is readable after create."""
        try:
            if self.dry_run:
                return True

            timeout_seconds = timeout_minutes * 60
            poll_interval = 10
            elapsed = 0

            while elapsed < timeout_seconds:
                try:
                    await self.konflux_client._get(API_VERSION, KIND_SNAPSHOT, snapshot_name)
                    self.logger.info(f"Snapshot {snapshot_name} is available")
                    return True
                except exceptions.NotFoundError:
                    self.logger.info(f"Waiting for snapshot {snapshot_name} ({elapsed}s elapsed)")
                    await asyncio.sleep(poll_interval)
                    elapsed += poll_interval

            self.logger.error(f"Snapshot {snapshot_name} not available after {timeout_minutes} minutes")
            return False

        except Exception as e:
            self.logger.error(f"Failed waiting for snapshot {snapshot_name}: {type(e).__name__}: {e}")
            return False
