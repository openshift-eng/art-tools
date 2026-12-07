import asyncio
import json
import logging
import os
import shutil
import tempfile
from copy import deepcopy
from datetime import datetime, timezone
from functools import cached_property
from io import StringIO
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse

import click
import yaml as stdlib_yaml
from artcommonlib import exectools
from artcommonlib.assembly import assembly_image_pins
from artcommonlib.constants import KONFLUX_RELEASE_BUILD_PRIORITY, SHIPMENT_DATA_URL_TEMPLATE
from artcommonlib.gitdata import SafeFormatter
from artcommonlib.github_auth import build_git_auth_env, get_github_client_for_org
from artcommonlib.gitlab import GitLabClient
from artcommonlib.image_version import get_image_build_ordering
from artcommonlib.konflux.konflux_build_record import KonfluxBundleBuildRecord, KonfluxFbcBuildRecord
from artcommonlib.konflux.konflux_db import KonfluxDb
from artcommonlib.model import Model
from artcommonlib.rpm_utils import parse_nvr
from artcommonlib.util import (
    new_roundtrip_yaml_handler,
    resolve_konflux_kubeconfig_by_product,
    resolve_konflux_namespace_by_product,
)
from elliottlib.cli.konflux_release_cli import validate_snapshot_against_rpa
from elliottlib.shipment_model import (
    Data,
    Environments,
    Mapping,
    MappingDefaults,
    Metadata,
    ReleaseNotes,
    Shipment,
    ShipmentConfig,
    ShipmentEnv,
    Snapshot,
    SnapshotSpec,
)
from elliottlib.util import get_advisory_boilerplate
from github import GithubException

from pyartcd import constants, locks
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.fbc_build import build_fbc_catalogs
from pyartcd.fbc_util import (
    extract_ocp_version_from_nvr,
    validate_fbc_related_images,
    validate_layered_product_fbc_nvrs,
    validate_layered_product_group_assembly,
)
from pyartcd.git import GitRepository
from pyartcd.lp_assembly import persist_direct_assembly, replace_assembly_mapping
from pyartcd.lp_fbc import assembly_fbc_records, update_assembly_fbcs
from pyartcd.lp_shipment import (
    FbcRefreshRecord,
    ShipmentMRValidationError,
    add_fbc_refresh_comment,
    add_superseded_mr_comment,
    close_superseded_shipment_mr,
    create_shipment_mr_with_retry,
    get_shipment_mr_url,
    reconcile_shipment_mr,
    resolve_layered_product_release_notes,
    resolve_shipment_release_plans,
    set_shipment_mr_draft,
    update_shipment_mr_url,
    validate_fbc_refresh_provenance,
    validate_shipment_mr_for_operation,
    verify_shipment_mr_url,
)
from pyartcd.release_fbc import (
    FbcMergeContext,
    fbc_merge_targets,
    merge_fbc_catalogs,
    resolve_fbc_merge_context,
    resolve_fbc_release_plans,
    source_fbc_records,
    unified_fbc_application,
    validate_fbc_merge_context,
    validated_fbc_record,
)
from pyartcd.runtime import Runtime
from pyartcd.util import load_group_config

yaml = new_roundtrip_yaml_handler()


def _normalize_release_date(date_str: str) -> str:
    """Normalize a supported release date to ``YYYY-Mon-DD``.

    Args:
        date_str: Date in ``YYYY-Mon-DD`` or ``YYYY-MM-DD`` format.

    Returns:
        The normalized date string.

    Raises:
        click.ClickException: If the input is not in a supported format.
    """
    for fmt in ("%Y-%b-%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(date_str.strip(), fmt).strftime("%Y-%b-%d")
        except ValueError:
            continue
    raise click.ClickException(f"Invalid date format '{date_str}'. Use YYYY-Mon-DD or YYYY-MM-DD")


class PrepareReleaseLPPipeline:
    """
    Pipeline for preparing Layered Product releases from assembly definitions.

    This is the LP equivalent of prepare-release-konflux for OCP. It reads
    a named assembly from releases.yml, triggers bundle and FBC builds
    from the pinned operand NVRs, and creates a shipment MR.

    Key differences from OCP prepare-release:
    - No ET advisories (LP is Konflux-only)
    - No RHCOS / payload verification
    - Actively builds bundles and FBCs (OCP finds existing builds)
    - Uses the named assembly for all doozer/elliott commands
    """

    def __init__(
        self,
        runtime: Runtime,
        group: str,
        assembly: str,
        build_data_repo_url: Optional[str] = None,
        shipment_data_repo_url: Optional[str] = None,
        create_mr: bool = False,
        force: bool = False,
        refresh_fbcs: bool = False,
        unified_fbc: bool = False,
        jira_bugs: Optional[List[str]] = None,
        target_release_date: Optional[str] = None,
    ) -> None:
        """Initialize a layered-product prepare-release pipeline.

        Args:
            runtime: pyartcd runtime and configuration.
            group: ocp-build-data group branch.
            assembly: Named layered-product assembly to prepare.
            build_data_repo_url: Optional ocp-build-data pull URL override.
            shipment_data_repo_url: Optional shipment-data repository override.
            create_mr: Create or reuse a shipment merge request.
            force: Replace the configured shipment MR instead of reusing it.
            refresh_fbcs: Force FBC rebuilds from the latest production catalogs.
            unified_fbc: Record FBCs in the assembly and omit individual FBC shipments.
            jira_bugs: Jira issues to include in generated release notes.
            target_release_date: Optional normalized target ship date.
        """
        self._logger = logging.getLogger(__name__)
        self.runtime = runtime
        self.group = group
        self.assembly = assembly
        self.create_mr = create_mr
        self.force = force
        self.refresh_fbcs = refresh_fbcs
        self.unified_fbc = unified_fbc
        self.dry_run = self.runtime.dry_run
        self.jira_bugs = jira_bugs
        self.target_release_date = target_release_date

        self._working_dir = self.runtime.working_dir.absolute()
        self._elliott_working_dir = self._working_dir / "elliott-working"
        self._shipment_data_repo_dir = self._working_dir / "shipment-data-push"

        self.build_data_repo_url = build_data_repo_url or constants.OCP_BUILD_DATA_URL

        self.gitlab_url = self.runtime.config.get("gitlab_url", "https://gitlab.cee.redhat.com")
        self.gitlab_token: Optional[str] = None
        self.shipment_mr_url: Optional[str] = None
        self._configured_shipment_mr_url: Optional[str] = None
        self.job_url: Optional[str] = None

        self.product: Optional[str] = None
        self._auto_build_version = False
        self._image_build_ordering = 'nvr'
        self._releases_config: Optional[Dict] = None
        self._fbc_refresh_records: list[FbcRefreshRecord] = []
        self._fbc_merge_context: FbcMergeContext | None = None
        self._configuration_context: FbcMergeContext | None = None
        self._unified_release_plans: tuple[str, str] | None = None
        self._combined_assembly_definition: dict | None = None

        shipment_data_pull_url = (
            shipment_data_repo_url
            or self.runtime.config.get("shipment_config", {}).get("shipment_data_url")
            or SHIPMENT_DATA_URL_TEMPLATE
        )
        shipment_data_push_url = (
            shipment_data_repo_url
            or self.runtime.config.get("shipment_config", {}).get("shipment_data_push_url")
            or SHIPMENT_DATA_URL_TEMPLATE
        )
        self.shipment_data_repo_pull_url = shipment_data_pull_url
        self.shipment_data_repo_push_url = shipment_data_push_url
        self.shipment_data_repo = GitRepository(self._shipment_data_repo_dir, self.dry_run)

        group_param = f'--group={group}'
        self._doozer_base_command = [
            'doozer',
            group_param,
            f'--assembly={assembly}',
            '--build-system=konflux',
            f'--data-path={self.build_data_repo_url}',
        ]
        self._elliott_base_command = [
            'elliott',
            group_param,
            f'--assembly={assembly}',
            '--build-system=konflux',
            f'--data-path={self.build_data_repo_url}',
            f'--working-dir={self._elliott_working_dir}',
        ]

    def _check_env_vars(self):
        if self.create_mr:
            gitlab_token = os.getenv("GITLAB_TOKEN")
            if not gitlab_token:
                raise ValueError("GITLAB_TOKEN environment variable is required to create a merge request")
            self.gitlab_token = gitlab_token
        self.job_url = os.getenv('BUILD_URL')

    def _setup_working_dir(self):
        self._working_dir.mkdir(parents=True, exist_ok=True)
        if self._elliott_working_dir.exists():
            shutil.rmtree(self._elliott_working_dir, ignore_errors=True)
        if self.create_mr and self._shipment_data_repo_dir.exists():
            shutil.rmtree(self._shipment_data_repo_dir, ignore_errors=True)

    @cached_property
    def _gitlab(self) -> GitLabClient:
        return GitLabClient(self.gitlab_url, self.gitlab_token, self.dry_run)

    def _get_gitlab_project(self, url: str):
        parsed = urlparse(url)
        project_path = parsed.path.strip('/').removesuffix('.git')
        return self._gitlab.get_project(project_path)

    async def _load_product_from_group_config(self) -> str:
        """Load the product and FBC version policy from the effective assembly group config."""
        group_config = (
            self._configuration_context.config
            if self._configuration_context
            else await load_group_config(
                group=self.group, assembly=self.assembly, doozer_data_path=self.build_data_repo_url
            )
        )
        self._image_build_ordering = get_image_build_ordering(self.group, group_config)
        self._auto_build_version = group_config.get('version') == 'auto'
        if group_config.get('product'):
            return group_config['product']
        product = self.group.split('-')[0]
        if product == 'openshift':
            product = 'ocp'
        return product

    async def _load_mr_approvers_from_group_config(self) -> dict[str, list[str]]:
        """
        Load the mr_approvers field from group configuration using doozer command.
        Returns a dict mapping approval group names to lists of GitLab usernames,
        e.g. {"QE": ["user1", "user2"]}. Returns empty dict if not configured.
        """
        try:
            cmd = ['doozer', f'--group={self.group}', 'config:read-group', 'mr_approvers']
            _, output, _ = await exectools.cmd_gather_async(cmd)
            output = output.strip()
            if output and output not in ('None', 'null'):
                parsed = stdlib_yaml.safe_load(output)
                if not isinstance(parsed, dict):
                    self._logger.warning("mr_approvers is not a dict (got %s), ignoring", type(parsed).__name__)
                    return {}
                return parsed
        except Exception as e:
            self._logger.warning(f"Failed to load mr_approvers from group config: {e}")
        return {}

    async def _load_assembly(self) -> Dict:
        """Read the named assembly definition from ocp-build-data.

        Returns:
            The complete assembly mapping from ``releases.yml``.

        Raises:
            click.ClickException: If ``releases.yml`` or the named assembly is
                missing.
        """
        self._logger.info("Reading assembly '%s' from releases.yml...", self.assembly)

        if not self.unified_fbc:
            self._configuration_context = await resolve_fbc_merge_context(
                self.runtime, self.group, self.assembly, self.build_data_repo_url
            )
            if self._configuration_context.gitref:
                for command in (self._doozer_base_command, self._elliott_base_command):
                    command[1] = f'--group={self.group}@{self._configuration_context.gitref}'

        build_data_path = self._working_dir / "ocp-build-data-read"
        build_data = GitRepository(build_data_path, dry_run=self.dry_run)
        await build_data.setup(self.build_data_repo_url)
        if self._configuration_context and self._configuration_context.gitref:
            await build_data.fetch_switch_branch(self.group, upstream_ref=self._configuration_context.gitref)
        else:
            await build_data.fetch_switch_branch(self.group)

        releases_yaml_path = build_data_path / "releases.yml"
        if not releases_yaml_path.exists():
            raise click.ClickException(f"releases.yml not found in {self.build_data_repo_url} on branch {self.group}")

        releases_config = yaml.load(releases_yaml_path) or {}
        assembly = releases_config.get('releases', {}).get(self.assembly)
        if assembly is None:
            raise click.ClickException(f"Assembly '{self.assembly}' not found in releases.yml")

        self._releases_config = releases_config
        self._configured_shipment_mr_url = get_shipment_mr_url(releases_config, self.assembly)
        return assembly

    def _extract_operand_nvrs(self, assembly_config: Dict) -> List[str]:
        """Extract pinned operand NVRs from the assembly definition.

        Resolve the assembly's basis chain and collect the effective NVR for
        every image member. Child ``nvr!`` entries replace inherited NVRs.

        Args:
            assembly_config: Direct configuration for ``self.assembly``.

        Returns:
            Effective operand NVRs in assembly order.

        Raises:
            ValueError: If the assembly basis chain contains a cycle.
        """
        releases = self._releases_config
        if releases is None:
            # Standalone callers can supply a direct definition without its basis chain.
            definition = {**assembly_config, 'assembly': {**assembly_config.get('assembly', {}), 'basis': {}}}
            releases = {'releases': {self.assembly: definition}}
        return list(assembly_image_pins(Model(releases), self.assembly).values())

    async def _find_existing_bundles(self) -> Dict[str, List[str]]:
        """Check for existing bundle builds that match the assembly's pinned operands.

        Uses ``elliott find-builds --all-image-types --json=-`` to discover
        bundles that already exist with the correct operand pins.

        Returns a dict with keys ``metadata`` (found bundle NVRs) and
        ``olm_builds_not_found`` (operator NVRs that still need bundles built).
        """
        self._logger.info("Checking for existing bundle builds for assembly '%s'...", self.assembly)

        cmd = self._elliott_base_command + [
            'find-builds',
            '--kind=image',
            '--all-image-types',
            '--include-shipped',
            '--json=-',
        ]

        if self.dry_run and self.unified_fbc:
            self._logger.info("[DRY-RUN] Would run: %s", ' '.join(cmd))
            return {"metadata": [], "olm_builds_not_found": []}

        try:
            stdout, _ = exectools.cmd_assert(cmd)
        except Exception as e:
            raise RuntimeError("Cannot discover assembly operators and bundles") from e

        if not stdout.strip():
            raise RuntimeError("find-builds returned no assembly build information")

        out = json.loads(stdout)
        result = {
            "metadata": out.get("olm_builds", []),
            "olm_builds_not_found": out.get("olm_builds_not_found", []),
            "olm_operator_nvrs": out.get("olm_operator_nvrs", []),
            "olm_builds_detail": out.get("olm_builds_detail", {}),
        }
        self._logger.info(
            "Found %d existing bundle NVRs; %d operators still need bundles",
            len(result["metadata"]),
            len(result["olm_builds_not_found"]),
        )
        return result

    def _konflux_build_args(self) -> List[str]:
        """Return --konflux-kubeconfig and --konflux-namespace args for doozer build commands."""
        product = self.product or "ocp"
        args: List[str] = []
        kubeconfig = resolve_konflux_kubeconfig_by_product(product)
        if kubeconfig:
            args.append(f"--konflux-kubeconfig={kubeconfig}")
        namespace = resolve_konflux_namespace_by_product(product)
        args.append(f"--konflux-namespace={namespace}")
        return args

    async def _trigger_bundle_build(self, operand_nvrs: List[str]) -> Tuple[List[str], List[str]]:
        """Build OLM bundles, reusing existing ones when possible.

        Discover OLM operators by component name, then use their exact assembly
        pins. Rebuild missing bundles and bundles whose provenance does not
        match those pins, even when a bundle already exists for the operator.

        Returns ``(bundle_nvrs, assembly_operator_nvrs)`` where
        ``bundle_nvrs`` is the combined list of bundle NVRs (existing + newly
        built) and ``assembly_operator_nvrs`` is the list of OLM operator
        NVRs that are pinned in this assembly (used to scope FBC builds).
        """
        existing = await self._find_existing_bundles()
        pinned_by_name = {parse_nvr(nvr)['name']: nvr for nvr in operand_nvrs}
        discovered_operators = existing.get("olm_operator_nvrs", []) + existing["olm_builds_not_found"]
        assembly_operator_nvrs = list(
            dict.fromkeys(
                pinned_by_name[parse_nvr(nvr)['name']]
                for nvr in discovered_operators
                if parse_nvr(nvr)['name'] in pinned_by_name
            )
        )
        builds_detail = existing.get("olm_builds_detail", {})
        existing_bundle_nvrs = []
        reusable_operators = set()
        for bundle_nvr in existing["metadata"]:
            detail = builds_detail.get(bundle_nvr, {})
            operator_nvr = detail.get('operator_nvr')
            if operator_nvr not in assembly_operator_nvrs:
                continue
            operands = detail.get('operand_nvrs')
            if not operands:
                self._logger.info("Rebuilding bundle %s without operand provenance", bundle_nvr)
                continue
            mismatches = [
                nvr
                for nvr in operands
                # Digest-pinned external images have no ART NVR.
                if nvr != 'external'
                if parse_nvr(nvr)['name'] in pinned_by_name and pinned_by_name[parse_nvr(nvr)['name']] != nvr
            ]
            if mismatches:
                self._logger.info(
                    "Rebuilding bundle %s with operands that differ from assembly pins: %s", bundle_nvr, mismatches
                )
                continue
            existing_bundle_nvrs.append(bundle_nvr)
            reusable_operators.add(operator_nvr)
        missing_operator_nvrs = [nvr for nvr in assembly_operator_nvrs if nvr not in reusable_operators]

        if existing_bundle_nvrs:
            self._logger.info(
                "Reusing %d existing bundle NVRs: %s",
                len(existing_bundle_nvrs),
                existing_bundle_nvrs,
            )

        if not missing_operator_nvrs:
            self._logger.info("All bundles already exist -- skipping bundle build")
            return existing_bundle_nvrs, assembly_operator_nvrs

        self._logger.info(
            "Building bundles for %d operators without existing bundles...",
            len(missing_operator_nvrs),
        )

        cmd = self._doozer_base_command + [
            'beta:images:konflux:bundle',
            '--force',
            *self._konflux_build_args(),
            '--output=json',
            '--',
            *missing_operator_nvrs,
        ]

        if self.dry_run:
            self._logger.info("[DRY-RUN] Would run: %s", ' '.join(cmd))
            return existing_bundle_nvrs, assembly_operator_nvrs

        rc, stdout, _ = await exectools.cmd_gather_async(cmd, check=False, stderr=None)
        if rc != 0:
            self._logger.error("Bundle build command exited with rc=%s", rc)

        try:
            output_data = json.loads(stdout)
        except json.JSONDecodeError:
            raise RuntimeError(f"Bundle build command failed (rc={rc}) and did not produce valid JSON output.")

        new_bundle_nvrs = output_data.get("nvrs", [])
        errors = output_data.get("errors", [])

        if (
            rc != 0
            or errors
            or output_data.get("failed_count", 0)
            or len(new_bundle_nvrs) != len(missing_operator_nvrs)
        ):
            raise RuntimeError(
                f"Bundle build incomplete: rc={rc}, errors={errors}, "
                f"returned {len(new_bundle_nvrs)} bundles for {len(missing_operator_nvrs)} operators"
            )

        all_bundle_nvrs = existing_bundle_nvrs + new_bundle_nvrs
        self._logger.info(
            "Bundle builds complete: %d existing + %d new = %d total",
            len(existing_bundle_nvrs),
            len(new_bundle_nvrs),
            len(all_bundle_nvrs),
        )
        return all_bundle_nvrs, assembly_operator_nvrs

    async def _load_ocp_target_versions(self) -> List[str]:
        """Read OCP_TARGET_VERSIONS from group config.

        Falls back to reading group.yml directly from ocp-build-data
        if doozer config:read-group fails (e.g. LP groups that doozer
        doesn't fully support yet).
        """
        if self._fbc_merge_context is not None:
            return self._fbc_merge_context.config.get('OCP_TARGET_VERSIONS', [])
        if self._configuration_context is not None:
            return self._configuration_context.config.get('OCP_TARGET_VERSIONS', [])
        try:
            group_config = await load_group_config(
                group=self.group,
                assembly=self.assembly,
                doozer_data_path=self.build_data_repo_url,
            )
            return group_config.get("OCP_TARGET_VERSIONS", [])
        except Exception as e:
            self._logger.warning(
                "doozer config:read-group failed (%s), reading group.yml directly",
                e,
            )

        build_data_path = self._working_dir / "ocp-build-data-group"
        build_data = GitRepository(build_data_path, dry_run=self.dry_run)
        await build_data.setup(self.build_data_repo_url)
        await build_data.fetch_switch_branch(self.group)

        group_yml = build_data_path / "group.yml"
        if group_yml.exists():
            group_config = stdlib_yaml.safe_load(group_yml.read_text())
            if isinstance(group_config, dict):
                return group_config.get("OCP_TARGET_VERSIONS", [])

        return []

    async def _trigger_fbc_build(self, operator_nvrs: Optional[List[str]] = None) -> Tuple[List[str], List[str]]:
        """Build FBCs for every configured OCP target version.

        For non-OpenShift groups, reads ``OCP_TARGET_VERSIONS`` from the
        group config and builds one FBC per version using ``--major-minor``.
        Falls back to a single build if no target versions are configured.

        Args:
            operator_nvrs: Exact assembly-scoped operator NVRs.

        Returns:
            A tuple containing the complete FBC NVR and pullspec lists.
        """
        self._logger.info("Triggering FBC builds for assembly '%s'...", self.assembly)
        if not operator_nvrs:
            self._logger.info("No pinned OLM operators; skipping FBC builds")
            return [], []
        ocp_target_versions = await self._load_ocp_target_versions()
        if ocp_target_versions:
            self._logger.info(
                "Building FBCs for %d OCP target versions: %s",
                len(ocp_target_versions),
                ocp_target_versions,
            )
            requests = {target_version: operator_nvrs or [] for target_version in ocp_target_versions}
        else:
            self._logger.info("No OCP_TARGET_VERSIONS configured; building single FBC")
            requests = {None: operator_nvrs or []}

        results = await build_fbc_catalogs(
            runtime=self.runtime,
            group=self.group,
            assembly=self.assembly,
            version=self.assembly,
            product=self.product or "ocp",
            operator_nvrs_by_target=requests,
            build_priority=str(KONFLUX_RELEASE_BUILD_PRIORITY),
            data_path=self.build_data_repo_url,
            **(
                {'data_gitref': (self._fbc_merge_context or self._configuration_context).gitref}
                if self._fbc_merge_context or self._configuration_context
                else {}
            ),
            force=self.refresh_fbcs,
            # This preserves prepare-release-lp's existing behavior. Doozer's
            # rebase-and-build command resets to production by default.
            reset_to_prod=True,
            allow_partial=False,
        )
        fbc_nvrs = [nvr for result in results for nvr in result.nvrs]
        fbc_pullspecs = [pullspec for result in results for pullspec in result.pullspecs]
        if self.refresh_fbcs:
            self._fbc_refresh_records = [
                FbcRefreshRecord(result.target_version, (), result.pullspecs) for result in results
            ]
        self._logger.info("FBC builds produced %d NVRs", len(fbc_nvrs))
        return fbc_nvrs, fbc_pullspecs

    async def _record_assembly_fbcs(self, nvrs: List[str], pullspecs: List[str], operand_nvrs: List[str]) -> None:
        if self.dry_run:
            self._logger.info('[DRY-RUN] Would record FBC builds in %s assembly %s', self.group, self.assembly)
            return
        records = assembly_fbc_records(
            self.assembly, nvrs, pullspecs, operand_nvrs, skip_nvr_version_check=self._auto_build_version
        )
        push_url = self.runtime.config.get('build_config', {}).get('ocp_build_data_repo_push_url')
        if not push_url:
            raise ValueError('build_config.ocp_build_data_repo_push_url is required to record assembly FBCs')
        repo = GitRepository(self._working_dir / 'ocp-build-data-fbcs', dry_run=False)
        await repo.setup(push_url)
        await update_assembly_fbcs(repo, self.group, self.assembly, records, self._releases_config, repo_url=push_url)

    async def _validate_fbc_pins(self, fbc_nvrs: List[str], bundle_nvrs: List[str], operand_nvrs: List[str]) -> None:
        """Validate selected bundle provenance without rejecting historical catalog entries."""
        if not fbc_nvrs or self.dry_run:
            return
        db = KonfluxDb()
        db.bind(KonfluxFbcBuildRecord)
        catalogs = await db.get_build_records_by_nvrs(fbc_nvrs, where={'group': self.group}, strict=True)
        selected_bundles = set()
        for catalog in catalogs:
            if not catalog.bundle_nvrs:
                raise ValueError(f"FBC {catalog.nvr} has no selected bundle provenance")
            selected_bundles.update(catalog.bundle_nvrs)
        if selected_bundles != set(bundle_nvrs):
            raise ValueError(
                f"FBC selected bundles {sorted(selected_bundles)} differ from prepared bundles {bundle_nvrs}"
            )
        db.bind(KonfluxBundleBuildRecord)
        bundles = await db.get_build_records_by_nvrs(sorted(selected_bundles), where={'group': self.group}, strict=True)
        pins = {parse_nvr(nvr)['name']: nvr for nvr in operand_nvrs}
        for bundle in bundles:
            if not bundle.operator_nvr or not bundle.operand_nvrs:
                raise ValueError(f"Bundle {bundle.nvr} has incomplete operator/operand provenance")
            for nvr in [bundle.operator_nvr, *bundle.operand_nvrs]:
                if nvr == 'external':
                    # The bundle rebaser records this marker for external images.
                    continue
                expected = pins.get(parse_nvr(nvr)['name'])
                if expected and nvr != expected:
                    raise ValueError(f"Bundle {bundle.nvr} references {nvr}, expected assembly pin {expected}")

    async def _create_snapshot(self, builds: List[str]) -> List[Snapshot]:
        """Create Konflux snapshot(s) from a list of build NVRs using elliott.

        ``elliott snapshot new`` groups builds by Konflux application and
        outputs one YAML document per application.  Returns one
        :class:`Snapshot` per document.
        """
        if not builds:
            return []

        self._logger.info("Creating Konflux snapshot for %d builds...", len(builds))

        with tempfile.NamedTemporaryFile(delete=False, mode='w') as f:
            for nvr in builds:
                f.write(nvr + '\n')
            f.flush()
            temp_path = f.name

        cmd = self._elliott_base_command + [
            'snapshot',
            'new',
            f'--builds-file={temp_path}',
        ]
        quay_auth = os.getenv("QUAY_AUTH_FILE")
        if quay_auth:
            cmd.append(f'--pull-secret={quay_auth}')

        try:
            stdout, _ = exectools.cmd_assert(cmd)
        finally:
            os.unlink(temp_path)

        snapshots = []
        for doc in yaml.load_all(stdout):
            snapshots.append(Snapshot(spec=SnapshotSpec(**doc.get("spec")), nvrs=sorted(builds)))
        return snapshots

    def _create_shipment_config(
        self,
        kind: str,
        snapshot: Optional[Snapshot],
        release_notes: Optional[ReleaseNotes] = None,
    ) -> ShipmentConfig:
        """Create a shipment configuration for the given kind."""
        metadata = Metadata(
            product=self.product,
            application=snapshot.spec.application if snapshot else "default-app",
            group=self.group,
            assembly=self.assembly,
            fbc=kind == 'fbc',
        )

        stage_rpa = "n/a"
        prod_rpa = "n/a"
        if self._unified_release_plans and metadata.application == unified_fbc_application(self.product):
            stage_rpa, prod_rpa = self._unified_release_plans
        elif self.create_mr:
            stage_rpa, prod_rpa = resolve_shipment_release_plans(
                self.shipment_data_repo,
                snapshot.spec.application if snapshot else "default-app",
            )

        environments = Environments(
            stage=ShipmentEnv(releasePlan=stage_rpa),
            prod=ShipmentEnv(releasePlan=prod_rpa),
        )

        data = None
        if kind == 'image':
            mapping = Mapping(
                defaults=MappingDefaults(
                    tags=[
                        'v{{ assembly }}',
                        'v{{ assembly }}-{{ incrementer }}',
                        '{{ assembly }}',
                        '{{ assembly }}-{{ incrementer }}',
                    ]
                )
            )
            data = Data(releaseNotes=release_notes, mapping=mapping)

        shipment = Shipment(metadata=metadata, environments=environments, snapshot=snapshot, data=data)
        return ShipmentConfig(shipment=shipment)

    def _generate_release_notes(self) -> Optional[ReleaseNotes]:
        """Process JIRA bugs into release notes."""
        if not self.jira_bugs:
            return None

        jira_bugs_str = ",".join(self.jira_bugs)
        self._logger.info("Processing JIRA bugs for release notes: %s", jira_bugs_str)

        cmd = self._elliott_base_command + [
            'process-release-from-fbc-bugs',
            f'--jira-bugs={jira_bugs_str}',
        ]

        stdout, _ = exectools.cmd_assert(cmd)
        release_notes_data = stdlib_yaml.safe_load(stdout)
        return ReleaseNotes(**release_notes_data)

    def _load_release_notes_template(self, errata_type: str = "RHBA") -> Optional[Dict]:
        """Load release notes template from ocp-build-data."""
        try:
            boilerplate = get_advisory_boilerplate(
                runtime=self,
                et_data={},
                art_advisory_key=self.product,
                errata_type=errata_type,
            )
        except Exception:
            return None

        try:
            group_content = self.get_file_from_branch(self.group, "group.yml")
            group_config = stdlib_yaml.safe_load(group_content) or {}
            vars_section = group_config.get("vars", {}) or {}
            replace_vars = {str(key): str(value) for key, value in vars_section.items() if value is not None}

            # Keep supporting existing groups that define this value at the group.yml top level,
            # but don't require it for templates that don't use OCP release-note placeholders.
            ocp_version = replace_vars.get("OCP_RELEASE_NOTES_VERSION") or group_config.get("OCP_RELEASE_NOTES_VERSION")
            if ocp_version:
                ocp_version = str(ocp_version)
                replace_vars.setdefault("OCP_RELEASE_NOTES_VERSION", ocp_version)
                replace_vars.setdefault("OCP_RELEASE_NOTES_VERSION_DASHED", ocp_version.replace(".", "-"))

            assembly_parts = self.assembly.split(".")
            replace_vars.update(
                {
                    "PRODUCT_MAJOR": assembly_parts[0] if len(assembly_parts) > 0 else "",
                    "PRODUCT_MINOR": assembly_parts[1] if len(assembly_parts) > 1 else "",
                    "PRODUCT_PATCH": assembly_parts[2] if len(assembly_parts) > 2 else "",
                }
            )

            formatter = SafeFormatter()
            template_fields = ("synopsis", "topic", "description", "solution")
            required_ocp_vars = {
                field_name
                for field in template_fields
                for _, field_name, _, _ in formatter.parse(boilerplate.get(field, ""))
                if field_name in {"OCP_RELEASE_NOTES_VERSION", "OCP_RELEASE_NOTES_VERSION_DASHED"}
            }
            missing_ocp_vars = sorted(name for name in required_ocp_vars if not replace_vars.get(name))
            if missing_ocp_vars:
                self._logger.warning(
                    "Skipping release notes template for product '%s'; group '%s' is missing %s",
                    self.product,
                    self.group,
                    ", ".join(missing_ocp_vars),
                )
                return None

            return {field: formatter.format(boilerplate.get(field, ""), **replace_vars) for field in template_fields}
        except Exception:
            return None

    def get_file_from_branch(self, branch: str, filename: str, data_path: str | None = None) -> bytes:
        if data_path is None:
            data_path = self.build_data_repo_url
        try:
            data_path = data_path.removesuffix(".git")
            parts = data_path.rstrip("/").split("/")
            user, repo_name = parts[-2], parts[-1]
            github_client = get_github_client_for_org(user)
            repo = github_client.get_repo(f"{user}/{repo_name}")
            file_content = repo.get_contents(filename, ref=branch)
            return file_content.decoded_content
        except GithubException as e:
            raise ValueError(f"Failed to fetch {filename} from {data_path} branch {branch}: {e}")

    async def _setup_shipment_repo(self):
        if not self.create_mr:
            return
        await self.shipment_data_repo.setup(
            remote_url=self.shipment_data_repo_push_url,
            upstream_remote_url=self.shipment_data_repo_pull_url,
            remote_auth_envs={"origin": build_git_auth_env(self.gitlab_token, username="oauth2")},
        )
        await self.shipment_data_repo.fetch_switch_branch("main")

    async def _write_shipment_file(
        self,
        advisory_kind: str,
        shipment_config: ShipmentConfig,
        env: str,
        timestamp: str,
    ) -> str:
        if advisory_kind.startswith('fbc'):
            counter = advisory_kind[3:]
            filename = f"{self.assembly}.fbc.{timestamp}{counter}.yaml"
        else:
            filename = f"{self.assembly}.{advisory_kind}.{timestamp}.yaml"

        product = shipment_config.shipment.metadata.product
        group = shipment_config.shipment.metadata.group
        application = shipment_config.shipment.metadata.application
        relative_dir = Path("shipment") / product / group / application / env
        target_dir = self.shipment_data_repo._directory / relative_dir
        target_dir.mkdir(parents=True, exist_ok=True)
        filepath = relative_dir / filename

        out = StringIO()
        yaml.dump(shipment_config.model_dump(exclude_unset=True, exclude_none=True), out)
        await self.shipment_data_repo.write_file(filepath, out.getvalue())
        return str(filepath)

    async def _create_shipment_mr(self, shipments_by_kind: Dict[str, ShipmentConfig]) -> Optional[str]:
        if not self.create_mr:
            return None

        self._logger.info("Creating shipment MR...")
        timestamp = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
        source_branch = f"prepare-shipment-lp-{self.assembly}-{timestamp}"

        # Fetch main again immediately before cutting a forced replacement so
        # concurrent shipment-data changes are included in the new branch.
        if self.force:
            await self.shipment_data_repo.fetch_switch_branch("main")

        await self.shipment_data_repo.create_branch(source_branch)

        for kind, config in shipments_by_kind.items():
            filepath = await self._write_shipment_file(kind, config, "prod", timestamp)
            self._logger.info("Wrote shipment file: %s", filepath)

        await self.shipment_data_repo.add_all()
        await self.shipment_data_repo.log_diff()
        commit_msg = f"Add shipment configs for {self.product} {self.assembly}"
        pushed = await self.shipment_data_repo.commit_push(commit_msg, safe=True)
        if not pushed:
            raise ValueError("Failed to push shipment data. Nothing to commit.")

        source_project = self._get_gitlab_project(self.shipment_data_repo_push_url)
        target_project = self._get_gitlab_project(self.shipment_data_repo_pull_url)

        if self.target_release_date:
            mr_title = f"Draft: Shipment for {self.product} {self.assembly} (ship date: {self.target_release_date})"
        else:
            mr_title = f"Draft: Shipment for {self.product} {self.assembly}"

        mr_description = ""
        if self.job_url:
            mr_description += f"Created by job: {self.job_url}\n\n"
        mr_description += f"Shipment files for {self.product} {self.assembly} (prepare-release-lp)"

        if self.dry_run:
            self._logger.info("[DRY-RUN] Would create MR: %s", mr_title)
            return f"{self.gitlab_url}/placeholder/-/merge_requests/placeholder"

        mr = await create_shipment_mr_with_retry(
            source_project,
            {
                'source_branch': source_branch,
                'target_project_id': target_project.id,
                'target_branch': 'main',
                'title': mr_title,
                'description': mr_description,
                'remove_source_branch': True,
            },
            self._logger,
        )
        mr_url = mr.web_url
        self._logger.info("Created MR: %s", mr_url)

        approvers_config = await self._load_mr_approvers_from_group_config()
        if approvers_config:
            try:
                await self._gitlab.set_mr_approval_rules(mr_url, approvers_config)
            except Exception as e:
                self._logger.warning(f"Failed to set MR approval rules: {e}")

        self.shipment_mr_url = mr_url
        return mr_url

    async def _set_shipment_mr_ready(self):
        if not self.shipment_mr_url:
            return
        if self.dry_run:
            self._logger.info("[DRY-RUN] Would set shipment MR ready: %s", self.shipment_mr_url)
            return

        mr = await self._gitlab.set_mr_ready(self.shipment_mr_url)
        if mr and not self.dry_run:
            self._logger.info("Waiting 30s for MR update...")
            await asyncio.sleep(30)
            try:
                pipeline_url = await self._gitlab.trigger_ci_pipeline(mr)
                if pipeline_url:
                    self._logger.info("CI pipeline triggered: %s", pipeline_url)
            except Exception as e:
                self._logger.warning("Failed to trigger CI pipeline: %s", e)

    async def _update_assembly_with_shipment_url(self, shipment_mr_url: str) -> None:
        """Update the assembly in releases.yml with the shipment MR URL.

        Wait for the build-data PR to merge the assembly's ``group.shipment.mr`` update.

        Args:
            shipment_mr_url: Shipment merge request URL to persist.

        Raises:
            RuntimeError: If the assembly pointer changed concurrently.
        """
        if self.dry_run:
            self._logger.warning(
                "[DRY RUN] Would update assembly %s with shipment MR URL: %s",
                self.assembly,
                shipment_mr_url,
            )
            return

        push_url = self.runtime.config["build_config"]["ocp_build_data_repo_push_url"]
        build_data = GitRepository(self._working_dir / "ocp-build-data-push", dry_run=self.dry_run)
        await build_data.setup(push_url)
        if self._combined_assembly_definition is not None:
            updated = await persist_direct_assembly(
                build_data,
                self.group,
                self.assembly,
                self._combined_assembly_definition,
                self._releases_config,
                shipment_mr_url,
                repo_url=push_url,
            )
        else:
            updated = await update_shipment_mr_url(
                build_data,
                self.group,
                self.assembly,
                shipment_mr_url,
                self._configured_shipment_mr_url,
                create_as_stream=False,
                repo_url=push_url,
            )
        if updated:
            self._logger.info("Updated releases.yml with shipment MR URL: %s", shipment_mr_url)
        else:
            self._logger.warning("No changes to commit when updating shipment MR URL")

    async def _verify_assembly_shipment_url(self) -> None:
        """Verify that the assembly still points at the MR selected for reuse.

        Raises:
            RuntimeError: If another release changed the pointer concurrently.
        """
        push_url = self.runtime.config["build_config"]["ocp_build_data_repo_push_url"]
        build_data = GitRepository(self._working_dir / "ocp-build-data-verify", dry_run=self.dry_run)
        await build_data.setup(push_url)
        await verify_shipment_mr_url(build_data, self.group, self.assembly, self._configured_shipment_mr_url)

    async def _preflight_combined_fbcs(self, operator_nvrs: List[str]) -> None:
        """Resolve the single-assembly combination contract before source FBC builds."""
        if self.unified_fbc or len(operator_nvrs) < 2 or len({parse_nvr(nvr)['name'] for nvr in operator_nvrs}) < 2:
            return
        self._unified_release_plans = await resolve_fbc_release_plans(
            self.runtime, self.shipment_data_repo, self.shipment_data_repo_pull_url, self.create_mr, self.product
        )
        self._fbc_merge_context = self._configuration_context or await resolve_fbc_merge_context(
            self.runtime, self.group, self.assembly, self.build_data_repo_url
        )
        targets = self._fbc_merge_context.config.get('OCP_TARGET_VERSIONS', [])
        if not targets:
            raise ValueError('Combining operator FBCs requires assembly OCP_TARGET_VERSIONS')
        validate_fbc_merge_context(self._fbc_merge_context, self.group, self.product, targets)

    def _prepare_catalog_assembly(self, snapshots: dict, sources: list, operand_nvrs: List[str]) -> None:
        """Update only final catalog references and source provenance on the existing assembly."""
        definition = deepcopy(self._releases_config['releases'][self.assembly]['assembly'])
        catalogs = {}
        for nvr, snapshot in snapshots.items():
            target = extract_ocp_version_from_nvr(nvr)
            if not target or len(snapshot.spec.components) != 1:
                raise ValueError(f'Cannot record complete FBC provenance for {nvr}')
            catalogs.setdefault(target, []).append(snapshot.spec.components[0].containerImage)
        basis = definition.setdefault('basis', {})
        inherited = bool(basis.get('assembly'))
        replace_assembly_mapping(
            basis,
            'fbc_pullspecs',
            {target: specs[0] if len(specs) == 1 else specs for target, specs in sorted(catalogs.items())},
            inherited=inherited,
        )
        group = definition.setdefault('group', {})
        group.setdefault('shipment', {})
        records = source_fbc_records(self.assembly, sources, operand_nvrs, auto_version=self._auto_build_version)
        replace_assembly_mapping(group, 'fbc_builds', records, inherited=inherited)
        self._combined_assembly_definition = definition
        yaml.dump({'releases': {self.assembly: {'assembly': definition}}}, self._working_dir / 'assembly.yml')

    async def run(self) -> None:
        """Build release artifacts and create or reconcile their shipment MR."""
        self._logger.info(
            "Starting prepare-release-lp for group=%s assembly=%s",
            self.group,
            self.assembly,
        )

        validate_layered_product_group_assembly(self.group, self.assembly)

        self._check_env_vars()
        self._setup_working_dir()

        if not self.unified_fbc:
            assembly_config = await self._load_assembly()
        self.product = await self._load_product_from_group_config()
        self._logger.info("Product: %s", self.product)

        if self.create_mr:
            await self._setup_shipment_repo()

        if self.unified_fbc:
            assembly_config = await self._load_assembly()
        existing_mr = None
        force_previous_mr = None
        if self.create_mr and self._configured_shipment_mr_url:
            try:
                candidate_mr, ci_state = await validate_shipment_mr_for_operation(
                    self._gitlab,
                    self.shipment_data_repo,
                    self._configured_shipment_mr_url,
                    self.shipment_data_repo_pull_url,
                    self.shipment_data_repo_push_url,
                    self.product,
                    self.group,
                    self.assembly,
                    allowed_states=('opened', 'closed') if self.force else ('opened',),
                    allow_active_stage=self.force,
                )
                if self.force:
                    force_previous_mr = candidate_mr
                    if ci_state.active_stage:
                        self._logger.warning(
                            "Previous shipment MR has active stage work that may continue during replacement: %s",
                            "; ".join(ci_state.active_stage),
                        )
                else:
                    existing_mr = candidate_mr
                    self._logger.info("Will reuse shipment MR: %s", self._configured_shipment_mr_url)
            except ShipmentMRValidationError as exc:
                if not self.force:
                    raise
                self._logger.warning(
                    "Configured shipment MR cannot be associated safely with this release and will be left "
                    "unchanged while --force creates a replacement: %s",
                    exc,
                )
        operand_nvrs = self._extract_operand_nvrs(assembly_config)
        self._logger.info("Assembly contains %d pinned operand NVRs", len(operand_nvrs))

        bundle_nvrs, assembly_operator_nvrs = await self._trigger_bundle_build(operand_nvrs)
        self._logger.info("Bundle builds: %d NVRs", len(bundle_nvrs))

        if self.refresh_fbcs and existing_mr:
            await validate_fbc_refresh_provenance(
                self.shipment_data_repo,
                existing_mr,
                self.product,
                self.group,
                self.assembly,
                assembly_operator_nvrs,
                image_build_ordering=self._image_build_ordering,
            )

        await self._preflight_combined_fbcs(assembly_operator_nvrs)
        fbc_nvrs, fbc_pullspecs = await self._trigger_fbc_build(assembly_operator_nvrs)
        self._logger.info("FBC builds: %d NVRs", len(fbc_nvrs))
        if fbc_pullspecs and len(fbc_nvrs) != len(fbc_pullspecs):
            raise ValueError(
                f"Cannot match {len(fbc_pullspecs)} generated FBC pullspecs to {len(fbc_nvrs)} FBC NVRs. "
                "Refusing to create shipment data."
            )
        if not self._auto_build_version:
            validate_layered_product_fbc_nvrs(self.assembly, fbc_nvrs)
        await self._validate_fbc_pins(fbc_nvrs, bundle_nvrs, operand_nvrs)

        if fbc_pullspecs:
            self._logger.info("Validating FBC related-image consistency...")
            await validate_fbc_related_images(
                fbc_pullspecs, self.product, assembly=self.assembly, ignore_patch_version=self._auto_build_version
            )
        elif len(fbc_nvrs) > 1 and not fbc_pullspecs:
            self._logger.warning("FBC pullspecs not available; skipping FBC consistency validation")

        if self.unified_fbc:
            await self._record_assembly_fbcs(fbc_nvrs, fbc_pullspecs, operand_nvrs)

        combined_snapshots = {}
        merge_targets = {}
        if self._fbc_merge_context is not None:
            if self.dry_run:
                self._logger.info(
                    '[DRY-RUN] Would combine operator FBCs per OCP target after source builds; '
                    'final assembly and shipment files require built catalog digests'
                )
                return
            merge_targets = fbc_merge_targets(fbc_nvrs, fbc_pullspecs)
            validate_fbc_merge_context(self._fbc_merge_context, self.group, self.product, merge_targets)
            for nvr, pullspec in zip(fbc_nvrs, fbc_pullspecs):
                await validated_fbc_record(nvr, pullspec, self.group, os.getenv('QUAY_AUTH_FILE'))
            combined_snapshots = await merge_fbc_catalogs(
                self.runtime,
                self.group,
                self.assembly,
                self.product,
                merge_targets,
                self.build_data_repo_url,
                self._fbc_merge_context.gitref,
            )

        release_notes = resolve_layered_product_release_notes(self.assembly, self._generate_release_notes())

        errata_type = release_notes.type if release_notes is not None else "RHBA"
        template = self._load_release_notes_template(errata_type=errata_type)
        if template:
            if release_notes is None:
                release_notes = ReleaseNotes(type=errata_type)
            release_notes.synopsis = template["synopsis"]
            release_notes.topic = template["topic"]
            release_notes.description = template["description"]
            release_notes.solution = template["solution"]

        shipments_by_kind: Dict[str, ShipmentConfig] = {}

        image_nvrs = list(dict.fromkeys(operand_nvrs + bundle_nvrs))
        if image_nvrs:
            image_snapshots = await self._create_snapshot(image_nvrs)
            for i, snapshot in enumerate(image_snapshots, start=1):
                key = 'image' if len(image_snapshots) == 1 else f'image{i:02d}'
                shipments_by_kind[key] = self._create_shipment_config(
                    'image',
                    snapshot,
                    release_notes=release_notes,
                )

        fbc_counter = 1
        final_fbc_snapshots = dict(combined_snapshots)
        combined_source_nvrs = {nvr for sources in merge_targets.values() for nvr, _ in sources}
        for fbc_nvr in [] if self.unified_fbc else fbc_nvrs:
            if fbc_nvr in combined_source_nvrs:
                continue
            fbc_snapshots = await self._create_snapshot([fbc_nvr])
            for snapshot in fbc_snapshots:
                shipments_by_kind[f'fbc{fbc_counter:02d}'] = self._create_shipment_config(
                    'fbc',
                    snapshot,
                )
                fbc_counter += 1
                final_fbc_snapshots[fbc_nvr] = snapshot
        for snapshot in combined_snapshots.values():
            shipments_by_kind[f'fbc{fbc_counter:02d}'] = self._create_shipment_config('fbc', snapshot)
            fbc_counter += 1

        if (
            final_fbc_snapshots
            and fbc_pullspecs
            and not self.unified_fbc
            and not self.dry_run
            and all(extract_ocp_version_from_nvr(nvr) for nvr in fbc_nvrs)
        ):
            self._prepare_catalog_assembly(final_fbc_snapshots, list(zip(fbc_nvrs, fbc_pullspecs)), operand_nvrs)

        if shipments_by_kind:
            if self.create_mr:
                for config in shipments_by_kind.values():
                    shipment = config.shipment
                    kind = "fbc" if shipment.metadata.fbc else "image"
                    await validate_snapshot_against_rpa(shipment, "prod", kind)

                if existing_mr:
                    # Revalidate before updating the MR because CI or MR state may have changed
                    # since the initial check performed before the expensive build work.
                    existing_mr, _ = await validate_shipment_mr_for_operation(
                        self._gitlab,
                        self.shipment_data_repo,
                        self._configured_shipment_mr_url,
                        self.shipment_data_repo_pull_url,
                        self.shipment_data_repo_push_url,
                        self.product,
                        self.group,
                        self.assembly,
                        allowed_states=('opened',),
                        allow_active_stage=False,
                    )
                    await self._verify_assembly_shipment_url()
                    if self._combined_assembly_definition is not None:
                        set_shipment_mr_draft(existing_mr, self.dry_run)
                    # Check CI again immediately before reconciling the shipment files.
                    await validate_shipment_mr_for_operation(
                        self._gitlab,
                        self.shipment_data_repo,
                        self._configured_shipment_mr_url,
                        self.shipment_data_repo_pull_url,
                        self.shipment_data_repo_push_url,
                        self.product,
                        self.group,
                        self.assembly,
                        allowed_states=('opened',),
                        allow_active_stage=False,
                    )
                    await reconcile_shipment_mr(
                        self.shipment_data_repo,
                        existing_mr,
                        shipments_by_kind,
                        include_fbc_ocp_version=False,
                        dry_run=self.dry_run,
                    )
                    mr_url = self._configured_shipment_mr_url
                    self.shipment_mr_url = mr_url
                else:
                    if force_previous_mr:
                        await self._verify_assembly_shipment_url()
                        force_previous_mr, force_ci_state = await validate_shipment_mr_for_operation(
                            self._gitlab,
                            self.shipment_data_repo,
                            self._configured_shipment_mr_url,
                            self.shipment_data_repo_pull_url,
                            self.shipment_data_repo_push_url,
                            self.product,
                            self.group,
                            self.assembly,
                            allowed_states=('opened', 'closed'),
                            allow_active_stage=True,
                        )
                        if force_ci_state.active_stage:
                            self._logger.warning(
                                "Replacing a shipment MR while its stage work is active; the old staging operation "
                                "may continue after the old MR is closed, but cannot proceed through that MR: %s",
                                "; ".join(force_ci_state.active_stage),
                            )
                        close_superseded_shipment_mr(force_previous_mr, self.dry_run)
                        force_previous_mr, _ = await validate_shipment_mr_for_operation(
                            self._gitlab,
                            self.shipment_data_repo,
                            self._configured_shipment_mr_url,
                            self.shipment_data_repo_pull_url,
                            self.shipment_data_repo_push_url,
                            self.product,
                            self.group,
                            self.assembly,
                            allowed_states=('opened', 'closed') if self.dry_run else ('closed',),
                            allow_active_stage=True,
                        )
                    mr_url = await self._create_shipment_mr(shipments_by_kind)
                if mr_url:
                    self._logger.info("Shipment MR: %s", mr_url)
                    if not existing_mr or self._combined_assembly_definition is not None:
                        await self._update_assembly_with_shipment_url(mr_url)
                        if force_previous_mr:
                            add_superseded_mr_comment(
                                self._gitlab,
                                self._configured_shipment_mr_url,
                                mr_url,
                                operation="prepare-release-lp",
                                run_url=self.job_url,
                            )
                    if self.refresh_fbcs:
                        add_fbc_refresh_comment(
                            self._gitlab,
                            mr_url,
                            self.assembly,
                            self._fbc_refresh_records,
                            operation="prepare-release-lp",
                            run_url=self.job_url,
                            dry_run=self.dry_run,
                        )
                    if not existing_mr or self._combined_assembly_definition is not None:
                        await self._set_shipment_mr_ready()
            else:
                timestamp = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
                for kind, config in shipments_by_kind.items():
                    filepath = await self._write_shipment_file(kind, config, "prod", timestamp)
                    self._logger.info("Wrote local shipment file: %s", filepath)

        self._logger.info(
            "prepare-release-lp completed for %s %s. %d shipment configs created.",
            self.product,
            self.assembly,
            len(shipments_by_kind),
        )


@cli.command("prepare-release-lp")
@click.option(
    "-g",
    "--group",
    metavar='NAME',
    required=True,
    help="The group to operate on (e.g. acm-2.17, mce-2.17)",
)
@click.option(
    "--assembly",
    metavar="ASSEMBLY_NAME",
    required=True,
    help="The named assembly to prepare (e.g. 2.17.3). Must exist in releases.yml.",
)
@click.option(
    "--build-data-repo-url",
    metavar="URL",
    default=None,
    help="ocp-build-data pull URL. Defaults to openshift-eng/ocp-build-data.",
)
@click.option(
    "--shipment-data-repo-url",
    metavar="URL",
    default=None,
    help="GitLab shipment data repo URL override.",
)
@click.option(
    "--create-mr",
    is_flag=True,
    help="Create a merge request in the shipment data repository (requires GITLAB_TOKEN).",
)
@click.option(
    "--force",
    is_flag=True,
    help=(
        "Create a replacement shipment MR and update releases.yml. An open previous MR is closed; replacement "
        "is refused if it was merged or production was attempted."
    ),
)
@click.option(
    "--refresh-fbcs",
    is_flag=True,
    help="Force FBC rebuilds from the latest production catalogs before creating shipment data.",
)
@click.option(
    "--unified-fbc",
    is_flag=True,
    help="Record FBCs in the assembly for unified catalogs and omit individual FBC shipments.",
)
@click.option(
    "--jira-bugs",
    default=None,
    help="Comma-separated JIRA issue IDs for release notes.",
)
@click.option(
    "--target-release-date",
    default=None,
    help="Target ship date (e.g. 2026-Mar-31 or 2026-03-31).",
)
@pass_runtime
@click_coroutine
async def prepare_release_lp(
    runtime: Runtime,
    group: str,
    assembly: str,
    build_data_repo_url: Optional[str],
    shipment_data_repo_url: Optional[str],
    create_mr: bool,
    force: bool,
    refresh_fbcs: bool,
    unified_fbc: bool,
    jira_bugs: Optional[str],
    target_release_date: Optional[str],
):
    """
    Prepare a Layered Product release from a named assembly.

    Reads the assembly from releases.yml, triggers OLM bundle and FBC builds
    using the pinned operand NVRs, then creates shipment configurations and
    optionally a GitLab MR.

    \b
    # Prepare release from assembly:
    $ artcd prepare-release-lp -g acm-2.17 --assembly 2.17.3 --create-mr

    \b
    # With JIRA bugs for release notes:
    $ artcd prepare-release-lp -g acm-2.17 --assembly 2.17.3 \\
        --create-mr --jira-bugs ACM-1234,ACM-5678
    """
    if force and not create_mr:
        raise click.ClickException("--force requires --create-mr")

    jira_bugs_list = None
    if jira_bugs:
        jira_bugs_list = [j.strip() for j in jira_bugs.split(',') if j.strip()]
        if not jira_bugs_list:
            raise click.ClickException("--jira-bugs was provided but contains no valid JIRA IDs")

    normalized_date = None
    if target_release_date:
        normalized_date = _normalize_release_date(target_release_date)

    pipeline = PrepareReleaseLPPipeline(
        runtime=runtime,
        group=group,
        assembly=assembly,
        build_data_repo_url=build_data_repo_url,
        shipment_data_repo_url=shipment_data_repo_url,
        create_mr=create_mr,
        force=force,
        refresh_fbcs=refresh_fbcs,
        unified_fbc=unified_fbc,
        jira_bugs=jira_bugs_list,
        target_release_date=normalized_date,
    )

    if (create_mr or unified_fbc) and not runtime.dry_run:
        lock_name = locks.Lock.LAYERED_PRODUCT_SHIPMENT.value.format(group=group, assembly=assembly)
        await locks.run_with_lock(
            coro=pipeline.run(),
            lock=locks.Lock.LAYERED_PRODUCT_SHIPMENT,
            lock_name=lock_name,
        )
    else:
        await pipeline.run()
