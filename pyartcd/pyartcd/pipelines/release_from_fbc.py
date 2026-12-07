import asyncio
import json
import logging
import os
import re
import shutil
import tempfile
from datetime import datetime, timezone
from functools import cached_property
from io import StringIO
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import urlparse

import click
import yaml as stdlib_yaml
from artcommonlib import exectools
from artcommonlib.assembly import assembly_image_pins
from artcommonlib.build_visibility import is_nvr_embargoed
from artcommonlib.constants import SHIPMENT_DATA_URL_TEMPLATE
from artcommonlib.gitdata import SafeFormatter
from artcommonlib.github_auth import build_git_auth_env, get_github_client_for_org
from artcommonlib.gitlab import GitLabClient
from artcommonlib.image_version import get_image_build_ordering
from artcommonlib.model import Model
from artcommonlib.rpm_utils import parse_nvr
from artcommonlib.util import convert_remote_git_to_https, new_roundtrip_yaml_handler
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
from tenacity import retry, stop_after_attempt

from pyartcd import constants, locks
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.fbc_build import build_fbc_catalogs
from pyartcd.fbc_util import extract_fbc_labels as _extract_fbc_labels
from pyartcd.fbc_util import (
    extract_ocp_version_from_nvr,
    validate_layered_product_fbc_nvrs,
    validate_layered_product_group_assembly,
)
from pyartcd.fbc_util import validate_fbc_related_images as _validate_fbc_related_images
from pyartcd.git import GitRepository
from pyartcd.lp_assembly import direct_release_assembly, persist_direct_assembly, replace_assembly_mapping
from pyartcd.lp_fbc import assembly_fbc_records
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
    validate_fbc_refresh_provenance,
    validate_shipment_mr_for_operation,
    verify_shipment_mr_url,
)
from pyartcd.release_fbc import (
    FbcMergeContext,
    fbc_merge_targets,
    merge_fbc_catalogs,
    original_fbc_inputs,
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

_TEST_MR_TITLE_PREFIX = "Test: "
_TEST_MR_DESCRIPTION_MARKER = "<!-- release-from-fbc-test-mode -->"
_TEST_MR_DESCRIPTION_WARNING = (
    f"{_TEST_MR_DESCRIPTION_MARKER}\n"
    "**TEST/DEBUG MR - DO NOT RELEASE.** This merge request is being used to inspect "
    "release-from-fbc output. An ART operator must review it and mark it ready manually."
)


def _validate_fbc_digest_pullspecs(pullspecs: List[str]) -> None:
    """Require immutable, untagged SHA-256 references for direct LP catalog inputs.

    Args:
        pullspecs: Supplied or refreshed FBC image references.

    Raises:
        ValueError: If any reference is not ``repository@sha256:<64 lowercase hex characters>``.
    """
    invalid = [spec for spec in pullspecs if not re.fullmatch(r'(?:[^@\s]+/)?[^@:/\s]+@sha256:[0-9a-f]{64}', spec)]
    if invalid:
        raise ValueError(
            'Layered-product FBC inputs must use repository@sha256:<64 lowercase hex characters>. '
            'Tags and tag@digest references are not accepted. Supply the immutable FBC digest instead. '
            f'Invalid inputs: {", ".join(invalid)}'
        )


def _is_test_shipment_mr(mr) -> bool:
    """Return whether a shipment MR carries the release-from-fbc test marker.

    Args:
        mr: GitLab merge request object to inspect.

    Returns:
        ``True`` when the title or description identifies a test shipment MR.
    """
    title = (getattr(mr, "title", "") or "").removeprefix("Draft: ")
    description = getattr(mr, "description", "") or ""
    return title.startswith(_TEST_MR_TITLE_PREFIX) or _TEST_MR_DESCRIPTION_MARKER in description


def _normalize_release_date(date_str: str) -> str:
    """Normalize a release date string to YYYY-Mon-DD format (e.g. 2026-Mar-31).

    Accepts both abbreviated month names (2026-Mar-31) and numeric months (2026-03-31).
    """
    for fmt in ("%Y-%b-%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(date_str.strip(), fmt).strftime("%Y-%b-%d")
        except ValueError:
            continue
    raise click.ClickException(
        f"Invalid date format '{date_str}'. Use YYYY-Mon-DD (e.g. 2026-Mar-31) or YYYY-MM-DD (e.g. 2026-03-31)"
    )


class ReleaseFromFbcPipeline:
    """
    Pipeline for creating simplified shipment files from FBC images.

    This pipeline is designed for non-OpenShift products (e.g., OADP, MTA, MTC, logging)
    that need to create shipment files from FBC images. For OpenShift releases,
    use the PrepareReleaseKonfluxPipeline instead.

    When --ocp-optional is set, the pipeline operates in OCP optional-operator mode:
    it categorizes NVRs into extras/fbc kinds (matching the OCP shipment
    structure) instead of the default image/fbc split. All FBC related images are
    included by default, supporting the use case of shipping OCP optional operators
    that were excluded from the main release due to dependency version conflicts.
    """

    _JIRA_KEY_RE = re.compile(r"^[A-Z][A-Z0-9]+-\d+$")
    _JIRA_HOSTS = {"redhat.atlassian.net"}
    _JIRA_BROWSE_URL = "https://redhat.atlassian.net/browse"

    def __init__(
        self,
        runtime: Runtime,
        group: str,
        assembly: str,
        fbc_pullspecs: List[str],
        create_mr: bool = False,
        shipment_data_repo_url: Optional[str] = None,
        shipment_path: Optional[str] = None,
        jira_bugs: Optional[List[str]] = None,
        target_release_date: Optional[str] = None,
        extra_image_nvrs: Optional[List[str]] = None,
        ocp_optional: bool = False,
        exclude_nvr_components: Optional[List[str]] = None,
        release_jira: Optional[str] = None,
        force: bool = False,
        test_mode: bool = False,
        refresh_fbcs: bool = False,
        unified_fbc: bool = False,
    ) -> None:
        """Initialize an FBC-based release pipeline.

        Args:
            runtime: pyartcd runtime and configuration.
            group: ocp-build-data group branch.
            assembly: Release assembly name.
            fbc_pullspecs: FBC images supplying release content.
            create_mr: Create or reuse a shipment merge request.
            shipment_data_repo_url: Optional shipment-data repository override.
            shipment_path: Optional local output directory.
            jira_bugs: Jira issues to include in release notes.
            target_release_date: Optional normalized target ship date.
            extra_image_nvrs: Additional image NVRs to ship.
            ocp_optional: Use the independent OCP optional-operator workflow.
            exclude_nvr_components: Components excluded from OCP optional mode.
            release_jira: Jira release-request issue to link to the shipment MR.
            force: Replace the configured layered-product shipment MR.
            test_mode: Keep the shipment MR draft and mark it as test-only.
            refresh_fbcs: Rebuild supplied FBCs from the latest production catalogs.
            unified_fbc: Record FBCs in the assembly instead of shipping them individually.
        """
        self.logger = logging.getLogger(__name__)
        self.runtime = runtime
        self.group = group
        self.assembly = assembly
        self.fbc_pullspecs = fbc_pullspecs
        self.extra_image_nvrs = extra_image_nvrs or []
        self.create_mr = create_mr
        self.force = force
        self.test_mode = test_mode
        self.refresh_fbcs = refresh_fbcs
        self.unified_fbc = unified_fbc
        if unified_fbc and ocp_optional:
            raise ValueError('--unified-fbc is only supported for layered-product releases')
        self._releases_config: dict | None = None
        self._assembly_definition: dict | None = None
        self.dry_run = self.runtime.dry_run
        self.ocp_optional = ocp_optional
        self._auto_build_version = False
        self._image_build_ordering = 'nvr'
        self._ignore_patch_version = False
        self._component_doozer_keys: Optional[dict[str, str]] = None
        self._group_components: Optional[set[str]] = None
        self.excluded_components = set(exclude_nvr_components) if exclude_nvr_components else set()

        # Setup working directories
        self.working_dir = self.runtime.working_dir.absolute()
        self.elliott_working_dir = self.working_dir / "elliott-working"
        self.doozer_working_dir = self.working_dir / "doozer-working"
        self._shipment_data_repo_dir = self.working_dir / "shipment-data-push"

        # Shipment repository configuration
        self.gitlab_url = self.runtime.config.get("gitlab_url", "https://gitlab.cee.redhat.com")
        self.gitlab_token = None
        self.shipment_mr_url = None
        self._configured_shipment_mr_url: Optional[str] = None
        self.job_url = None

        # Product configuration - initialized to None, will be loaded from group config in run()
        self.product = None

        # FBC operator doozer keys - populated during validate_fbc_related_images()
        self._fbc_operator_keys: list[str] = []
        self._fbc_operator_by_pullspec: dict[str, str] = {}
        self._fbc_related_nvrs_by_pullspec: dict[str, list[str]] = {}
        self._fbc_refresh_records: list[FbcRefreshRecord] = []
        self._fbc_merge_targets: dict[str, list[tuple[str, str]]] = {}
        self._source_fbc_inputs: list[tuple[str, str]] = []
        self._unified_release_plans: tuple[str, str] | None = None
        self._fbc_merge_context: FbcMergeContext | None = None
        self._configuration_context: FbcMergeContext | None = None

        # OCP version per advisory kind (e.g. 'fbc01' -> '4.19') for LP FBC shipment file naming
        self._fbc_ocp_versions: Dict[str, str] = {}

        # Set default shipment_path if not provided, using same logic as elliott
        self.shipment_path_was_defaulted = not shipment_path
        if not shipment_path:
            # For non-OpenShift products, use default shipment data repository
            shipment_path = SHIPMENT_DATA_URL_TEMPLATE

        # Setup shipment repo configuration
        self.shipment_data_repo_pull_url, self.shipment_data_repo_push_url = self._shipment_data_repo_vars(
            shipment_data_repo_url
        )
        # GitRepository expects a local filesystem path, not a URL
        self.shipment_data_repo = GitRepository(self._shipment_data_repo_dir, self.dry_run)

        self.jira_bugs = jira_bugs
        self.target_release_date = target_release_date
        self.release_jira = release_jira

        # Base elliott command template
        self._elliott_base_command = [
            'elliott',
            f'--group={group}',
            f'--assembly={assembly}',
            '--build-system=konflux',
            f'--working-dir={self.elliott_working_dir}',
        ]

    def _shipment_data_repo_vars(self, shipment_data_repo_url: Optional[str]):
        """
        Determine shipment data repository URLs for pull and push operations.
        """
        shipment_data_repo_pull_url = (
            shipment_data_repo_url
            or self.runtime.config.get("shipment_config", {}).get("shipment_data_url")
            or SHIPMENT_DATA_URL_TEMPLATE
        )
        shipment_data_repo_push_url = (
            shipment_data_repo_url
            or self.runtime.config.get("shipment_config", {}).get("shipment_data_push_url")
            or SHIPMENT_DATA_URL_TEMPLATE
        )
        return shipment_data_repo_pull_url, shipment_data_repo_push_url

    def get_file_from_branch(self, branch: str, filename: str, data_path: str | None = None) -> bytes:
        """
        Fetch a file from ocp-build-data using PyGithub.
        Matches the interface expected by get_advisory_boilerplate().
        """
        if data_path is None:
            data_path = constants.OCP_BUILD_DATA_URL
        try:
            data_path = data_path.rstrip(".git")
            parts = data_path.rstrip("/").split("/")
            if len(parts) < 2:
                raise ValueError(f"Invalid git repo URL: {data_path}")
            user, repo_name = parts[-2], parts[-1]
            github_client = get_github_client_for_org(user)
            repo = github_client.get_repo(f"{user}/{repo_name}")
            file_content = repo.get_contents(filename, ref=branch)
            return file_content.decoded_content
        except GithubException as e:
            raise ValueError(f"Failed to fetch {filename} from {data_path} branch {branch}: {e}")

    def _load_layered_product_shipment_mr(self) -> Optional[str]:
        """Load the assembly's layered-product shipment MR pointer.

        Returns:
            The configured MR URL, or ``None`` when the assembly or pointer is
            absent.
        """
        data_path, data_gitref = self._selected_build_data_source()
        parsed = urlparse(data_path)
        if parsed.scheme == 'file' or (not parsed.scheme and ':' not in parsed.path):
            content = (Path(parsed.path) / 'releases.yml').read_bytes()
        elif data_path == constants.OCP_BUILD_DATA_URL and not data_gitref:
            content = self.get_file_from_branch(self.group, "releases.yml")
        else:
            content = self.get_file_from_branch(
                data_gitref or self.group, 'releases.yml', data_path=convert_remote_git_to_https(data_path)
            )
        releases_config = yaml.load(content.decode()) or {}
        self._releases_config = releases_config
        self._configured_shipment_mr_url = get_shipment_mr_url(releases_config, self.assembly)
        return self._configured_shipment_mr_url

    async def _update_layered_product_shipment_mr(self, mr_url: str) -> None:
        """Persist the complete assembly and its new or reused shipment MR pointer.

        Args:
            mr_url: Shipment MR URL to store in ``releases.yml``.

        Raises:
            RuntimeError: If release inputs or the pointer changed concurrently.
        """
        if self.dry_run:
            self.logger.info("[DRY-RUN] Would store the complete assembly and shipment MR in releases.yml: %s", mr_url)
            return
        push_url = self.runtime.config.get("build_config", {}).get(
            "ocp_build_data_repo_push_url", constants.OCP_BUILD_DATA_URL
        )
        build_data_repo = GitRepository(self.working_dir / "ocp-build-data-push", dry_run=self.dry_run)
        await build_data_repo.setup(push_url)
        await persist_direct_assembly(
            build_data_repo,
            self.group,
            self.assembly,
            self._assembly_definition,
            self._releases_config,
            mr_url,
            repo_url=push_url,
        )

    async def _prepare_assembly(
        self, image_nvrs: List[str], fbc_snapshots: dict, *, write_output: bool = True
    ) -> List[str]:
        """Generate local assembly YAML from the same validated inputs as the shipment.

        Args:
            image_nvrs: Product images and bundles selected for the image shipment.
            fbc_snapshots: Final FBC NVRs mapped to their immutable snapshots.
            write_output: Write assembly.yml only after every merged catalog succeeds.

        Returns:
            Effective pinned images plus selected bundles and external extras.

        Raises:
            ValueError: If inputs contain conflicting pins or incomplete FBC identities.
        """
        if self._releases_config is None:
            self._load_layered_product_shipment_mr()
        await self._load_component_doozer_keys()
        pins = {}
        for nvr in image_nvrs:
            key = self._component_doozer_keys.get(parse_nvr(nvr)['name'])
            # Generated bundles and genuine external dependencies have no image key.
            if key is None:
                continue
            if key in pins and pins[key] != nvr:
                raise ValueError(f'Conflicting assembly builds for {key}: {pins[key]} and {nvr}')
            pins[key] = nvr
        fbcs = {}
        nvrs, pullspecs = [], []
        for nvr, snapshot in fbc_snapshots.items():
            target = extract_ocp_version_from_nvr(nvr)
            if not target or snapshot is None or len(snapshot.spec.components) != 1:
                raise ValueError(f'Cannot record complete FBC provenance for {nvr}')
            pullspec = snapshot.spec.components[0].containerImage
            fbcs.setdefault(target, []).append(pullspec)
            nvrs.append(nvr)
            pullspecs.append(pullspec)
        source_fbcs = {
            target: sorted(set(specs)) if len(set(specs)) > 1 else specs[0] for target, specs in sorted(fbcs.items())
        }
        self._assembly_definition = direct_release_assembly(
            self._releases_config, self.assembly, pins, source_fbcs, replace_catalogs=not self.unified_fbc
        )
        releases = {
            'releases': {
                **self._releases_config.get('releases', {}),
                self.assembly: {'assembly': self._assembly_definition},
            }
        }
        effective_pins = list(assembly_image_pins(Model(releases), self.assembly).values())
        if self.unified_fbc:
            self._assembly_definition['group']['fbc_builds'] = assembly_fbc_records(
                self.assembly,
                nvrs,
                pullspecs,
                effective_pins,
                ignore_patch_version=self._ignore_patch_version,
                skip_nvr_version_check=self._auto_build_version,
            )
        elif self._source_fbc_inputs or nvrs:
            records = source_fbc_records(
                self.assembly,
                self._source_fbc_inputs or list(zip(nvrs, pullspecs)),
                effective_pins,
                ignore_patch_version=self._ignore_patch_version,
                auto_version=self._auto_build_version,
            )
            replace_assembly_mapping(
                self._assembly_definition['group'],
                'fbc_builds',
                records,
                inherited=bool(self._assembly_definition['basis'].get('assembly')),
            )
        else:
            # Records from a previous unified run no longer describe this preparation.
            for suffix in ('', '!', '?', '-'):
                self._assembly_definition['group'].pop('fbc_builds' + suffix, None)
        if write_output:
            output = self.working_dir / 'assembly.yml'
            yaml.dump({'releases': {self.assembly: {'assembly': self._assembly_definition}}}, output)
            self.logger.info('Generated assembly YAML: %s', output)
            if self.test_mode or self.dry_run:
                self.logger.info('Generated assembly YAML (not published to ocp-build-data):\n%s', output.read_text())
        return list(
            dict.fromkeys(
                [
                    *effective_pins,
                    *(nvr for nvr in image_nvrs if parse_nvr(nvr)['name'] not in self._component_doozer_keys),
                ]
            )
        )

    async def _verify_layered_product_shipment_mr(self) -> None:
        """Verify that the assembly still points at the selected reusable MR.

        Raises:
            RuntimeError: If another release changed the pointer concurrently.
        """
        push_url = self.runtime.config.get("build_config", {}).get(
            "ocp_build_data_repo_push_url", constants.OCP_BUILD_DATA_URL
        )
        build_data_repo = GitRepository(self.working_dir / "ocp-build-data-verify", dry_run=self.dry_run)
        await build_data_repo.setup(push_url)
        await verify_shipment_mr_url(build_data_repo, self.group, self.assembly, self._configured_shipment_mr_url)

    def _load_release_notes_template(self, kind: str | None = None, errata_type: str = "RHBA") -> dict | None:
        """
        Load and populate release notes template from ocp-build-data advisory_templates.yml.

        Two modes:
        - OCP optional (kind provided): Uses kind (e.g., 'extras') as template key,
          makes group.yml vars available and populates {PATCH} from the assembly.
        - Layered product (kind=None): Uses self.product as template key,
          makes group.yml vars available and populates {PRODUCT_MAJOR}/{PRODUCT_MINOR}/{PRODUCT_PATCH}
          from the assembly. OCP release-notes placeholders are populated when configured.

        Args:
            kind: When provided, used as the boilerplate lookup key (OCP optional mode).
                  When None, self.product is used (layered product mode).
            errata_type: Advisory type used to select its matching boilerplate.

        Returns:
            dict | None: Template dict with synopsis, topic, description, solution, or None if not found.
        """
        art_advisory_key = kind if kind else self.product

        try:
            boilerplate = get_advisory_boilerplate(
                runtime=self,
                et_data={},
                art_advisory_key=art_advisory_key,
                errata_type=errata_type,
            )
        except (ValueError, KeyError):
            self.logger.debug("No release notes template found for key '%s'", art_advisory_key)
            return None
        except Exception as e:
            self.logger.warning("Failed to load release notes template: %s", e)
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

            if kind:
                # OCP optional mode uses {MAJOR}, {MINOR}, and {PATCH}.
                major = replace_vars.get("MAJOR", "")
                minor = replace_vars.get("MINOR", "")
                assembly_parts = self.assembly.split(".")
                patch = assembly_parts[2] if len(assembly_parts) > 2 else "0"
                if not major or not minor:
                    self.logger.warning("MAJOR/MINOR not found in group.yml vars for group '%s'", self.group)
                    return None
                replace_vars["PATCH"] = patch
            else:
                # Layered product mode: assembly values take precedence for {PRODUCT_*}.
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
                self.logger.warning(
                    "Skipping release notes template for key '%s'; group '%s' is missing %s",
                    art_advisory_key,
                    self.group,
                    ", ".join(missing_ocp_vars),
                )
                return None

            result = {}
            for field in template_fields:
                value = boilerplate.get(field, "")
                result[field] = formatter.format(value, **replace_vars)

            self.logger.info("Loaded release notes template for key '%s'", art_advisory_key)
            return result

        except Exception as e:
            self.logger.warning("Failed to process release notes template: %s", e)
            return None

    @cached_property
    def _gitlab(self) -> GitLabClient:
        """
        Get authenticated GitLab instance.
        """
        return GitLabClient(self.gitlab_url, self.gitlab_token, self.dry_run)

    def _get_gitlab_project(self, url: str):
        """
        Get GitLab project from URL.
        """
        parsed_url = urlparse(url)
        project_path = parsed_url.path.strip('/').removesuffix('.git')
        return self._gitlab.get_project(project_path)

    def _get_main_ocp_shipment_url(self) -> str | None:
        """Read releases.yml from ocp-build-data and return the main OCP shipment MR URL
        for the current assembly.

        Path: releases.<assembly>.assembly.group.shipment.url
              (key may also be 'shipment!' or other merge-operator variant)
        """
        try:
            content = self.get_file_from_branch(self.group, "releases.yml")
            releases_config = stdlib_yaml.safe_load(content)
            assembly_def = releases_config.get("releases", {}).get(self.assembly, {})
            group = assembly_def.get("assembly", {}).get("group", {})
            shipment = group.get("shipment")
            if shipment is None:
                # Handle assembly merge-operator suffixes (e.g. 'shipment!' override marker
                # written by prepare-release-konflux for child assemblies with basis.assembly)
                for key in group:
                    if isinstance(key, str) and key.startswith("shipment") and len(key) == len("shipment") + 1:
                        shipment = group[key]
                        break
            if not isinstance(shipment, dict):
                shipment = {}
            url = shipment.get("url")
            if url:
                self.logger.info("Found main OCP shipment MR: %s", url)
            else:
                self.logger.warning("No shipment URL in releases.yml for assembly '%s'", self.assembly)
            return url
        except Exception as e:
            self.logger.warning("Failed to read main OCP shipment URL from releases.yml: %s", e)
            return None

    def check_env_vars(self):
        """
        Check required environment variables for MR creation.
        """
        if not self.create_mr:
            return

        gitlab_token = os.getenv("GITLAB_TOKEN")
        if not gitlab_token:
            raise ValueError("GITLAB_TOKEN environment variable is required to create a merge request")
        self.gitlab_token = gitlab_token

        self.job_url = os.getenv('BUILD_URL')

    def setup_working_dir(self):
        """
        Setup working directories, cleaning up any existing ones.
        """
        self.working_dir.mkdir(parents=True, exist_ok=True)
        if self.elliott_working_dir.exists():
            shutil.rmtree(self.elliott_working_dir, ignore_errors=True)
        if self.doozer_working_dir.exists():
            shutil.rmtree(self.doozer_working_dir, ignore_errors=True)
        if self.create_mr and self._shipment_data_repo_dir.exists():
            shutil.rmtree(self._shipment_data_repo_dir, ignore_errors=True)

    async def setup_shipment_repo(self):
        """
        Setup shipment data repository for MR creation.
        """
        if not self.create_mr:
            return

        # Keep the remote URL clean; GitLab credentials are supplied through GIT_ASKPASS.
        await self.shipment_data_repo.setup(
            remote_url=self.shipment_data_repo_push_url,
            upstream_remote_url=self.shipment_data_repo_pull_url,
            remote_auth_envs={"origin": build_git_auth_env(self.gitlab_token, username="oauth2")},
        )
        await self.shipment_data_repo.fetch_switch_branch("main")

    @staticmethod
    def _build_data_source() -> tuple[str, str]:
        """Reject local checkout/ref pairs that Doozer would silently read at the wrong revision."""
        data_path = os.getenv('DOOZER_DATA_PATH', constants.OCP_BUILD_DATA_URL)
        data_gitref = os.getenv('DOOZER_DATA_GITREF') or ''
        data_url = urlparse(data_path)
        is_local = data_url.scheme == 'file' or (not data_url.scheme and ':' not in data_url.path)
        if is_local and data_gitref:
            raise ValueError(
                'DOOZER_DATA_GITREF cannot be used with a local DOOZER_DATA_PATH: '
                'Doozer reads the working tree without checking out the requested ref. '
                'Check out the desired revision yourself and unset DOOZER_DATA_GITREF, or use a remote Git URL.'
            )
        return data_path, data_gitref

    def _selected_build_data_source(self) -> tuple[str, str]:
        """Use the selected configuration revision for all subsequent release reads."""
        data_path, data_gitref = self._build_data_source()
        if self._configuration_context is not None:
            data_gitref = self._configuration_context.gitref or ''
        return data_path, data_gitref

    async def _load_product_from_group_config(self) -> str:
        """Load the product and FBC version policy from the effective assembly group config."""
        data_path, data_gitref = self._build_data_source()
        if not self.ocp_optional and not self.unified_fbc:
            self._configuration_context = await resolve_fbc_merge_context(
                self.runtime, self.group, self.assembly, data_path, data_gitref or None
            )
        group_config = (
            self._configuration_context.config
            if self._configuration_context
            else await load_group_config(
                group=self.group,
                assembly=self.assembly,
                doozer_data_path=data_path,
                doozer_data_gitref=data_gitref,
            )
        )
        self._image_build_ordering = get_image_build_ordering(self.group, group_config)
        self._auto_build_version = not self.ocp_optional and group_config.get('version') == 'auto'
        if group_config.get('product'):
            return group_config['product']
        # Fallback: extract product from group name (e.g., "oadp-1.3" -> "oadp")
        product = self.group.split('-')[0]
        # Special case: openshift groups do not define product in group config,
        # use 'ocp' as the product name when openshift is detected
        if product == 'openshift':
            product = 'ocp'
        self.logger.info(f"Using product extracted from group name: {product}")
        return product

    async def _load_ignore_patch_version_from_group_config(self) -> bool:
        """Load the optional ignore_patch_version boolean from group.yml.

        The setting defaults to false so existing groups continue to require
        FBC and assembly patch versions to match exactly. When true, catalog
        extraction uses the FBC's recorded bundle on the same major/minor train.
        """
        if self._configuration_context is not None:
            value = self._configuration_context.config.get('ignore_patch_version', False)
            if not isinstance(value, bool):
                raise ValueError(
                    f'group.yml ignore_patch_version must be a boolean for group {self.group}; got {value!r}'
                )
            return value
        cmd = [
            'doozer',
            f'--group={self.group}',
            f'--working-dir={self.doozer_working_dir}',
            'config:read-group',
            '--default',
            'false',
            '--yaml',
            'ignore_patch_version',
        ]
        try:
            returncode, output, stderr = await exectools.cmd_gather_async(cmd)
        except Exception as e:
            self.logger.warning(
                "Failed to load ignore_patch_version for group %s because the Doozer command failed: %s; "
                "defaulting to false",
                self.group,
                e,
            )
            return False
        if returncode != 0:
            error_output = (stderr or "").strip() or (output or "").strip() or "<no command output>"
            self.logger.warning(
                "Failed to load ignore_patch_version for group %s: Doozer exited with code %s: %s; defaulting to false",
                self.group,
                returncode,
                error_output[-500:],
            )
            return False

        output_lines = [line.strip() for line in (output or "").splitlines() if line.strip()]
        # Doozer's YAML scalar output can end with a document-end marker.
        while output_lines and output_lines[-1] == "...":
            output_lines.pop()
        value_output = output_lines[-1] if output_lines else ""
        output_excerpt = (output or "")[-500:]
        try:
            value = stdlib_yaml.safe_load(value_output)
        except stdlib_yaml.YAMLError as e:
            message = f"Failed to parse ignore_patch_version for group {self.group} from Doozer output: {e}"
            self.logger.error("%s; Doozer output tail: %r", message, output_excerpt)
            raise ValueError(message) from e

        if not isinstance(value, bool):
            message = f"group.yml ignore_patch_version must be a boolean for group {self.group}; got {value!r}"
            self.logger.error("%s; Doozer output tail: %r", message, output_excerpt)
            raise ValueError(message)
        return value

    async def _load_mr_approvers_from_group_config(self) -> dict[str, list[str]]:
        """
        Load the mr_approvers field from group configuration using doozer command.
        Returns a dict mapping approval group names to lists of GitLab usernames,
        e.g. {"QE": ["user1", "user2"]}. Returns empty dict if not configured.
        """
        try:
            cmd = [
                'doozer',
                f'--group={self.group}',
                f'--working-dir={self.doozer_working_dir}',
                'config:read-group',
                'mr_approvers',
            ]
            _, output, _ = await exectools.cmd_gather_async(cmd)
            output = output.strip()
            if output and output not in ('None', 'null'):
                parsed = stdlib_yaml.safe_load(output)
                if not isinstance(parsed, dict):
                    self.logger.warning("mr_approvers is not a dict (got %s), ignoring", type(parsed).__name__)
                    return {}
                return parsed
        except Exception as e:
            self.logger.warning(f"Failed to load mr_approvers from group config: {e}")
        return {}

    async def _resolve_doozer_key_from_component(self, component: str) -> Optional[str]:
        """Resolve a Brew/Konflux component name to its doozer image key.

        Uses `doozer images:print` with --short to query the authoritative
        component-to-key mapping from ocp-build-data.
        """
        try:
            return (await self._load_component_doozer_keys()).get(component)
        except Exception as e:
            self.logger.warning("Failed to resolve doozer key for component '%s': %s", component, e)
        return None

    async def _resolve_single_image_key(self) -> Optional[str]:
        """
        Determine the single unambiguous image config doozer key to query for mr_approvers.

        Returns the doozer key if exactly one image/operator can be identified, or None
        if the situation is ambiguous. Ambiguous cases are logged as warnings but do not
        block the pipeline.
        """
        has_fbc = bool(self._fbc_operator_keys)
        has_extras = bool(self.extra_image_nvrs)

        if has_fbc and has_extras:
            self.logger.warning(
                "Cannot resolve single image config for approvers: both FBC_PULLSPECS and "
                "EXTRA_IMAGE_NVRS are provided. Falling back to group config."
            )
            return None

        if has_fbc:
            # Filter out UNKNOWN-* keys (fallback-generated when __doozer_key label was missing)
            valid_keys = [k for k in self._fbc_operator_keys if not k.startswith("UNKNOWN-")]
            if len(valid_keys) == 1:
                return valid_keys[0]
            elif len(valid_keys) == 0:
                self.logger.warning(
                    "Cannot resolve single image config for approvers: no valid operator doozer keys "
                    "found from FBC images. Falling back to group config."
                )
            else:
                self.logger.warning(
                    "Cannot resolve single image config for approvers: multiple FBC operators found "
                    f"({valid_keys}). Falling back to group config."
                )
            return None

        if has_extras:
            if len(self.extra_image_nvrs) == 1:
                component = parse_nvr(self.extra_image_nvrs[0])['name']
                key = await self._resolve_doozer_key_from_component(component)
                if key:
                    self.logger.info("Resolved doozer key '%s' from component '%s'", key, component)
                    return key
                self.logger.warning(
                    "Could not resolve doozer key for component '%s', falling back to group config.", component
                )
                return None
            else:
                self.logger.warning(
                    "Cannot resolve single image config for approvers: multiple EXTRA_IMAGE_NVRS "
                    f"provided ({len(self.extra_image_nvrs)}). Falling back to group config."
                )
                return None

        return None

    async def _load_mr_approvers_from_image_config(self, doozer_key: str) -> dict[str, list[str]]:
        """
        Load the mr_approvers field from a specific image configuration using doozer.
        Returns a dict mapping approval group names to lists of GitLab usernames,
        e.g. {"QE": ["user1", "user2"]}. Returns empty dict if not configured.
        """
        try:
            cmd = [
                'doozer',
                f'--group={self.group}',
                f'--working-dir={self.doozer_working_dir}',
                '-i',
                doozer_key,
                'config:print',
                '--key',
                'mr_approvers',
                '--yaml',
            ]
            _, output, _ = await exectools.cmd_gather_async(cmd)
            output = output.strip()
            if not output:
                return {}
            parsed = stdlib_yaml.safe_load(output)
            if not isinstance(parsed, dict):
                return {}
            images = parsed.get('images')
            if not isinstance(images, dict):
                self.logger.debug(
                    "Unexpected doozer config:print --yaml structure for '%s': missing 'images' key in envelope",
                    doozer_key,
                )
                return {}
            mr_approvers = images.get(doozer_key)
            if not isinstance(mr_approvers, dict) or not mr_approvers:
                return {}
            self.logger.info(f"Loaded mr_approvers from image config '{doozer_key}': {mr_approvers}")
            return mr_approvers
        except Exception as e:
            self.logger.warning(f"Failed to load mr_approvers from image config '{doozer_key}': {e}")
        return {}

    async def extract_fbc_labels(self, fbc_pullspec: str) -> Dict[str, Optional[str]]:
        """Delegates to the shared fbc_util.extract_fbc_labels()."""
        return await _extract_fbc_labels(fbc_pullspec)

    def extract_fbc_nvr(self, fbc_pullspec: str) -> Optional[str]:
        """
        Extract the NVR from the FBC image itself using oc image info and com.redhat.art.nvr label.
        """
        self.logger.info(f"Extracting FBC NVR from FBC pullspec: {fbc_pullspec}")

        @retry(reraise=True, stop=stop_after_attempt(3))
        def _get_image_info():
            oc_cmd = ['oc', 'image', 'info', fbc_pullspec, '--filter-by-os', 'amd64', '-o', 'json']

            # Add registry config for authentication if available
            quay_auth_file = os.getenv("QUAY_AUTH_FILE")
            if quay_auth_file:
                oc_cmd.extend(['--registry-config', quay_auth_file])

            rc, stdout, stderr = exectools.cmd_gather(oc_cmd)
            if rc != 0:
                raise RuntimeError(f"Failed to get image info for FBC {fbc_pullspec}: {stderr}")
            return stdout

        try:
            image_info_output = _get_image_info()
            image_info = json.loads(image_info_output)

            # Extract labels
            labels = image_info.get('config', {}).get('config', {}).get('Labels', {})
            nvr = labels.get('com.redhat.art.nvr')

            if nvr:
                self.logger.info(f"✓ Extracted FBC NVR: {nvr}")
                return nvr
            else:
                self.logger.warning(f"✗ Missing com.redhat.art.nvr label for FBC image {fbc_pullspec}")
                return None

        except Exception as e:
            self.logger.exception(f"✗ Failed to get image info for FBC {fbc_pullspec}: {e}")
            return None

    def is_nvr_from_current_group(self, nvr: str) -> bool:
        """Check whether the NVR's component is configured in the group branch."""
        if self._group_components is None:
            raise RuntimeError(f"Component mappings have not been loaded for group '{self.group}'")
        return parse_nvr(nvr)['name'] in self._group_components

    def categorize_nvrs(self, nvrs: List[str]) -> Dict[str, List[str]]:
        """
        Categorize NVRs into build kinds.

        In default mode: image / fbc / external (based on group component membership).
        In OCP optional mode (--ocp-optional): extras / fbc / external.
        All non-FBC images (including bundles) go into extras by default;
        only explicitly listed --exclude-nvr-components are filtered out.
        """
        self.logger.info(f"Categorizing {len(nvrs)} extracted NVRs...")

        non_fbc_key = "extras" if self.ocp_optional else "image"
        categorized: Dict[str, List[str]] = {non_fbc_key: [], "fbc": [], "external": []}

        for nvr in nvrs:
            component_name = parse_nvr(nvr)['name']

            if component_name.endswith('-fbc'):
                categorized["fbc"].append(nvr)
            elif self.ocp_optional:
                if self.excluded_components and component_name in self.excluded_components:
                    categorized["external"].append(nvr)
                else:
                    categorized[non_fbc_key].append(nvr)
            elif self.is_nvr_from_current_group(nvr):
                categorized[non_fbc_key].append(nvr)
            else:
                categorized["external"].append(nvr)

        self.logger.info(f"Categorization results{' (OCP optional mode)' if self.ocp_optional else ''}:")
        self.logger.info(f"  • {non_fbc_key.title()} builds: {len(categorized[non_fbc_key])}")
        self.logger.info(f"  • FBC builds: {len(categorized['fbc'])}")
        if categorized['external']:
            label = "Excluded" if self.ocp_optional else "External dependencies (filtered)"
            self.logger.info(f"  • {label}: {len(categorized['external'])}")
            for ext_nvr in categorized['external']:
                self.logger.info(f"    - {ext_nvr}")

        return categorized

    async def create_snapshot(self, builds: List[str]) -> Optional[Snapshot]:
        """
        Create a snapshot from a list of build NVRs using elliott.
        """
        if not builds:
            self.logger.debug("No builds provided, skipping snapshot creation")
            return None

        self.logger.info(f"Creating Konflux snapshot for {len(builds)} builds...")

        # store builds in a temporary file, each nvr string in a new line
        with tempfile.NamedTemporaryFile(delete=False, mode='w') as temp_file:
            for nvr in builds:
                temp_file.write(nvr + '\n')
            temp_file.flush()
            temp_file_path = temp_file.name

        # now call elliott snapshot new -f <temp_file_path>
        snapshot_cmd = self._elliott_base_command + [
            "snapshot",
            "new",
            f"--builds-file={temp_file_path}",
        ]

        quay_auth_file = os.getenv("QUAY_AUTH_FILE")
        if quay_auth_file:
            snapshot_cmd.append(f"--pull-secret={quay_auth_file}")

        try:
            self.logger.info(f"Running elliott snapshot command: {' '.join(snapshot_cmd)}")
            stdout, _ = exectools.cmd_assert(snapshot_cmd)
        except Exception as e:
            self.logger.exception(f"Failed to create snapshot: {e}")
            raise
        finally:
            # remove the temporary file
            os.unlink(temp_file_path)

        # parse the output of the snapshot new command, it should be valid yaml
        try:
            new_snapshot_obj = yaml.load(stdout)
            self.logger.info("✓ Successfully created Konflux snapshot")
            return Snapshot(spec=SnapshotSpec(**new_snapshot_obj.get("spec")), nvrs=sorted(builds))
        except Exception as e:
            self.logger.exception(f"Failed to parse elliott snapshot output: {e}")
            self.logger.debug(f"Raw output was: {stdout}")
            raise

    def generate_release_notes(self) -> Optional[ReleaseNotes]:
        """
        Call elliott process-release-from-fbc-bugs to process JIRAs and return ReleaseNotes.
        """
        if not self.jira_bugs:
            return None

        jira_bugs_str = ",".join(self.jira_bugs)
        self.logger.info("Processing JIRA bugs for release notes: %s", jira_bugs_str)

        cmd = self._elliott_base_command + [
            "process-release-from-fbc-bugs",
            f"--jira-bugs={jira_bugs_str}",
        ]

        self.logger.info("Running: %s", " ".join(cmd))
        stdout, stderr = exectools.cmd_assert(cmd)
        if stderr:
            for line in stderr.strip().splitlines():
                self.logger.info("  elliott: %s", line)

        release_notes_data = stdlib_yaml.safe_load(stdout)
        release_notes = ReleaseNotes(**release_notes_data)
        self.logger.info(
            "Generated release notes: type=%s, issues=%d, cves=%d",
            release_notes.type,
            len(release_notes.issues.fixed) if release_notes.issues and release_notes.issues.fixed else 0,
            len(release_notes.cves) if release_notes.cves else 0,
        )
        return release_notes

    def create_shipment_config(
        self, kind: str, snapshot: Optional[Snapshot], release_notes: Optional[ReleaseNotes] = None
    ) -> ShipmentConfig:
        """
        Create a shipment configuration for the given kind and snapshot.
        """
        # Guard: ensure product is initialized
        if self.product is None:
            raise RuntimeError(
                "Product is not initialized. Please call run() first to load the product from group configuration, "
                "or ensure self.product is set before calling create_shipment_config()."
            )

        self.logger.info(f"Creating shipment config for {kind}...")

        metadata = Metadata(
            product=self.product,
            application=snapshot.spec.application if snapshot else "default-app",
            group=self.group,
            assembly=self.assembly,
            fbc=kind == 'fbc',
        )

        # Create environments - read from shipment repo config if available.
        stage_rpa = "n/a"
        prod_rpa = "n/a"

        if self._unified_release_plans and metadata.application == unified_fbc_application(self.product):
            stage_rpa, prod_rpa = self._unified_release_plans
        elif self.create_mr and not self.ocp_optional:
            stage_rpa, prod_rpa = resolve_shipment_release_plans(
                self.shipment_data_repo,
                snapshot.spec.application if snapshot else "default-app",
            )
        elif hasattr(self, 'shipment_data_repo') and self.shipment_data_repo:
            try:
                config_path = self.shipment_data_repo._directory / "config.yaml"
                if config_path.exists():
                    with open(config_path, 'r') as f:
                        # Use yaml.safe_load from stdlib for reading config
                        shipment_config = stdlib_yaml.safe_load(f) or {}

                    application = snapshot.spec.application if snapshot else "default-app"
                    app_env_config = (
                        shipment_config.get("applications", {}).get(application, {}).get("environments", {})
                    )
                    stage_rpa = app_env_config.get("stage", {}).get("releasePlan", "n/a")
                    prod_rpa = app_env_config.get("prod", {}).get("releasePlan", "n/a")
            except Exception as e:
                self.logger.warning(f"Failed to read shipment config, using defaults: {e}")

        environments = Environments(stage=ShipmentEnv(releasePlan=stage_rpa), prod=ShipmentEnv(releasePlan=prod_rpa))

        # Determine which kinds carry release notes.
        # - 'fbc' shipments never carry release notes.
        # - For openshift-* groups, ALL non-FBC shipments (image, extras)
        #   require data.releaseNotes per shipment model validation.
        # - For non-openshift groups, release notes are included only if provided.
        if kind != 'fbc' and release_notes:
            self.logger.info("Using provided release notes (type=%s) for %s shipment", release_notes.type, kind)
        elif kind != 'fbc' and self.group.startswith('openshift-'):
            self.logger.info(
                f"Group '{self.group}' starts with 'openshift-' - generating minimal release notes "
                f"for {kind} shipment to satisfy shipment validation requirements."
            )
            release_notes = ReleaseNotes(
                type='RHBA', synopsis=f'FBC-derived {kind} shipment for {self.product} {self.assembly}'
            )

        data = None
        if kind != 'fbc':
            mapping = None
            if not self.ocp_optional:
                tags = ['v{{ assembly }}', 'v{{ assembly }}-{{ incrementer }}']
                if kind == 'image':
                    tags.extend(['{{ assembly }}', '{{ assembly }}-{{ incrementer }}'])
                mapping = Mapping(defaults=MappingDefaults(tags=tags))
            if release_notes or mapping:
                data = Data(releaseNotes=release_notes, mapping=mapping)

        # Create shipment
        shipment = Shipment(metadata=metadata, environments=environments, snapshot=snapshot, data=data)

        return ShipmentConfig(shipment=shipment)

    async def create_shipment_mr(self, shipments_by_kind: Dict[str, ShipmentConfig], env: str = "prod") -> str:
        """
        Create a new shipment MR with the given shipment config files.
        """
        if not self.create_mr:
            return ""

        self.logger.info("Creating shipment MR...")

        # Create branch name
        timestamp = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
        source_branch = f"prepare-shipment-{self.assembly}-{timestamp}"
        target_branch = "main"

        # Fetch main again immediately before cutting a forced replacement so
        # concurrent shipment-data changes are included in the new branch.
        if self.force:
            await self.shipment_data_repo.fetch_switch_branch(target_branch)

        # Create and checkout branch
        await self.shipment_data_repo.create_branch(source_branch)

        # Update shipment data repo with shipment configs
        commit_message = f"Add shipment configurations for {self.product} {self.assembly}"
        updated = await self.update_shipment_data(shipments_by_kind, env, commit_message, source_branch)
        if not updated:
            raise ValueError("Failed to update shipment data repo. Please investigate.")

        source_project = self._get_gitlab_project(self.shipment_data_repo_push_url)
        target_project = self._get_gitlab_project(self.shipment_data_repo_pull_url)

        # Create MR title and description
        purpose_prefix = _TEST_MR_TITLE_PREFIX if self.test_mode else ""
        if self.target_release_date:
            mr_title = (
                f"Draft: {purpose_prefix}Shipment for {self.product} {self.assembly} "
                f"(ship date: {self.target_release_date})"
            )
        else:
            mr_title = f"Draft: {purpose_prefix}Shipment for {self.product} {self.assembly}"
        mr_description = f"Created by job: {self.job_url}\n\n" if self.job_url else ""
        mr_description += f"Shipment files created for {self.assembly} using release-from-fbc command"
        if self.release_jira:
            issue_key = self._parse_jira_key(self.release_jira)
            jira_url = f"{self._JIRA_BROWSE_URL}/{issue_key}" if issue_key else self.release_jira
            mr_description += f"\n\nRelease JIRA: {jira_url}"
        if self.test_mode:
            mr_description = f"{_TEST_MR_DESCRIPTION_WARNING}\n\n{mr_description}"

        if self.dry_run:
            self.logger.info("[DRY-RUN] Would have created MR with title: %s", mr_title)
            mr_url = f"{self.gitlab_url}/placeholder/placeholder/-/merge_requests/placeholder"
        else:
            mr = await create_shipment_mr_with_retry(
                source_project,
                {
                    'source_branch': source_branch,
                    'target_project_id': target_project.id,
                    'target_branch': target_branch,
                    'title': mr_title,
                    'description': mr_description,
                    'remove_source_branch': True,
                },
                self.logger,
            )
            mr_url = mr.web_url
            self.logger.info("Created Merge Request: %s", mr_url)

        # Configure approval rules: try image config first, fall back to group.yml
        approvers_config: dict[str, list[str]] = {}
        image_key = await self._resolve_single_image_key()
        if image_key:
            approvers_config = await self._load_mr_approvers_from_image_config(image_key)
        if not approvers_config:
            approvers_config = await self._load_mr_approvers_from_group_config()

        if approvers_config:
            if self.dry_run:
                self.logger.info("[DRY-RUN] Would set MR approval rules: %s", approvers_config)
            else:
                try:
                    await self._gitlab.set_mr_approval_rules(mr_url, approvers_config)
                except Exception as e:
                    self.logger.warning(f"Failed to set MR approval rules: {e}")

        # Store the MR URL for later use
        self.shipment_mr_url = mr_url
        return mr_url

    async def set_shipment_mr_ready(self):
        """
        Mark the shipment MR as ready by removing the Draft prefix from the title.
        This should be called at the end of the pipeline when all work is complete.
        """
        if self.test_mode:
            self.logger.warning("Test mode enabled; leaving shipment MR draft and skipping the CI pipeline trigger")
            return
        if self.dry_run:
            self.logger.info("[DRY-RUN] Would set shipment MR ready: %s", self.shipment_mr_url)
            return

        mr = await self._gitlab.set_mr_ready(self.shipment_mr_url)

        if mr and not self.dry_run:
            self.logger.info("Waiting for 30 seconds to ensure MR is updated...")
            await asyncio.sleep(30)

            try:
                pipeline_url = await self._gitlab.trigger_ci_pipeline(mr)
                if pipeline_url:
                    self.logger.info(f"CI pipeline triggered: {pipeline_url}")
                else:
                    self.logger.warning(f"Failed to trigger CI pipeline for MR branch {mr.source_branch}")
            except Exception as e:
                self.logger.warning(f"Failed to trigger CI MR pipeline for branch {mr.source_branch}: {e}")

    async def _set_shipment_mr_dependency(self, blocking_mr_url: str):
        """Set a native GitLab MR dependency so the shipment MR cannot merge
        before *blocking_mr_url* is merged.

        Failures are logged as warnings and do not block the pipeline.
        """
        if not self.shipment_mr_url or not blocking_mr_url:
            return
        try:
            self._gitlab.add_mr_dependency(self.shipment_mr_url, blocking_mr_url)
        except Exception as e:
            self.logger.warning(
                "Failed to set MR dependency (%s depends on %s): %s",
                self.shipment_mr_url,
                blocking_mr_url,
                e,
            )

    @staticmethod
    def _parse_jira_key(jira_ref: str) -> str:
        """Extract and validate a JIRA issue key from a URL or bare key.

        Accepts:
          - "OADP-1234" (bare key)
          - "https://redhat.atlassian.net/browse/OADP-1234" (full URL)
        Returns the issue key or empty string if invalid.
        """
        value = jira_ref.strip()
        if ReleaseFromFbcPipeline._JIRA_KEY_RE.match(value):
            return value
        parsed = urlparse(value)
        if parsed.hostname not in ReleaseFromFbcPipeline._JIRA_HOSTS:
            return ""
        key = parsed.path.rstrip("/").split("/")[-1]
        if not ReleaseFromFbcPipeline._JIRA_KEY_RE.match(key):
            return ""
        return key

    def _update_jira_with_mr_link(self, mr_url: str):
        """Add a remote web link on the release JIRA ticket pointing to the shipment MR.

        This is best-effort; failures are logged but do not raise.
        """
        if self.test_mode:
            self.logger.info("Test mode enabled; leaving the release JIRA unchanged")
            return
        if not self.release_jira:
            return

        issue_key = self._parse_jira_key(self.release_jira)
        if not issue_key:
            self.logger.warning("Could not extract a valid JIRA issue key from the provided --release-jira value")
            return

        if self.dry_run:
            self.logger.info("[DRY-RUN] Would add remote link on %s pointing to the shipment MR", issue_key)
            return

        try:
            jira_client = self.runtime.new_jira_client()
            jira_client._client.add_remote_link(issue_key, {"title": "Shipment MR", "url": mr_url})
            self.logger.info("Added shipment MR link to JIRA ticket %s", issue_key)
        except Exception as e:  # noqa: BLE001 — best-effort; JIRA failures must not block the release
            self.logger.warning("Failed to update JIRA ticket %s with MR link: %s", issue_key, e)

    async def update_shipment_data(
        self, shipments_by_kind: Dict[str, ShipmentConfig], env: str, commit_message: str, branch: str
    ) -> bool:
        """
        Update shipment data repo with the given shipment config files.
        """
        if not self.create_mr:
            return False

        # Get the timestamp from the branch name
        timestamp = branch.split("-")[-1]

        for advisory_kind, shipment_config in shipments_by_kind.items():
            filepath = await self._write_shipment_file(advisory_kind, shipment_config, env, timestamp)
            self.logger.info("Updating shipment file: %s", filepath)

        await self.shipment_data_repo.add_all()
        await self.shipment_data_repo.log_diff()
        return await self.shipment_data_repo.commit_push(commit_message, safe=True)

    async def _write_shipment_file(
        self, advisory_kind: str, shipment_config: ShipmentConfig, env: str, timestamp: str
    ) -> str:
        """
        Common logic for writing a single shipment file.
        Returns the filepath where the file was written.
        """
        # Use improved naming: for FBC shipments use counter format, for image use simple format
        if advisory_kind.startswith('fbc'):
            # Extract counter from advisory_kind (e.g., 'fbc01' -> '01')
            counter = advisory_kind[3:]  # Remove 'fbc' prefix
            ocp_ver = self._fbc_ocp_versions.get(advisory_kind)
            if ocp_ver:
                filename = f"{self.assembly}.fbc.ocp{ocp_ver}.{timestamp}{counter}.yaml"
            else:
                filename = f"{self.assembly}.fbc.{timestamp}{counter}.yaml"
        else:
            filename = f"{self.assembly}.{advisory_kind}.{timestamp}.yaml"

        product = shipment_config.shipment.metadata.product
        group = shipment_config.shipment.metadata.group
        application = shipment_config.shipment.metadata.application
        relative_target_dir = Path("shipment") / product / group / application / env
        target_dir = self.shipment_data_repo._directory / relative_target_dir
        target_dir.mkdir(parents=True, exist_ok=True)
        filepath = relative_target_dir / filename

        shipment_dump = shipment_config.model_dump(exclude_unset=True, exclude_none=True)
        out = StringIO()
        yaml.dump(shipment_dump, out)
        await self.shipment_data_repo.write_file(filepath, out.getvalue())

        return str(filepath)

    async def write_shipment_files_locally(
        self, shipments_by_kind: Dict[str, ShipmentConfig], env: str, timestamp: str
    ):
        """
        Write shipment files to the local repository without creating MR.
        """
        self.logger.info(f"Writing {len(shipments_by_kind)} shipment files to local repository...")

        for advisory_kind, shipment_config in shipments_by_kind.items():
            filepath = await self._write_shipment_file(advisory_kind, shipment_config, env, timestamp)
            self.logger.info(f"Created shipment file: {filepath}")

    async def validate_fbc_related_images(self, fbc_pullspecs: List[str]) -> List[str]:
        """Validate related images and retain the inspected FBC provenance.

        Args:
            fbc_pullspecs: FBC images to inspect.

        Returns:
            The combined unique related NVRs.
        """
        operator_groups: Dict[str, List[str]] = {}
        operator_by_fbc: dict[str, str] = {}
        related_nvrs_by_fbc: dict[str, list[str]] = {}
        # OCP optional bundles often use build-suffixed names (*.v4.y.z-<timestamp>)
        # that do not endswith(.v{assembly}); keep the unscoped extractor there.
        version_scoped = not self.ocp_optional
        if version_scoped:
            await self._load_component_doozer_keys()
        result = await _validate_fbc_related_images(
            fbc_pullspecs,
            self.product,
            operator_groups_out=operator_groups,
            operator_by_fbc_out=operator_by_fbc,
            related_nvrs_by_fbc_out=related_nvrs_by_fbc,
            assembly=self.assembly if version_scoped else None,
            version_scoped=version_scoped,
            ignore_patch_version=version_scoped and (self._auto_build_version or self._ignore_patch_version),
            image_components=self._group_components if version_scoped else None,
        )
        self._fbc_operator_keys = sorted(operator_groups.keys())
        self._fbc_operator_by_pullspec = operator_by_fbc
        self._fbc_related_nvrs_by_pullspec = related_nvrs_by_fbc
        return result

    async def _load_component_doozer_keys(self) -> dict[str, str]:
        """Load and cache group image and generated OLM bundle components.

        Returns:
            A mapping from image component names to Doozer image keys.
            Generated bundle components are retained separately for membership
            checks so FBC refresh still resolves only operator image NVRs.

        Raises:
            RuntimeError: If Doozer does not return any component mappings.
        """
        if self._component_doozer_keys is not None:
            return self._component_doozer_keys
        data_path, data_gitref = self._selected_build_data_source()
        group = f'{self.group}@{data_gitref}' if data_gitref else self.group
        cmd = [
            'doozer',
            f'--data-path={data_path}',
            f'--group={group}',
            f'--assembly={self.assembly}',
            f'--working-dir={self.doozer_working_dir}',
            '--load-disabled',
            '--load-wip',
            'images:print',
            '--show-non-release',
            '--show-base',
            '--short',
            '{component}: {name}: {olm_bundle_component}',
        ]
        rc, output, stderr = await exectools.cmd_gather_async(cmd)
        if rc:
            raise RuntimeError(f"Failed to load component mappings for group '{self.group}': {stderr}")
        mappings = {}
        components = set()
        for line in output.splitlines():
            if not line.strip():
                continue
            parts = [part.strip() for part in line.split(': ', 2)]
            if len(parts) != 3 or not parts[0] or not parts[1]:
                raise RuntimeError(f"Invalid component mapping for group '{self.group}': {line!r}")
            component, key, bundle_component = parts
            mappings[component] = key
            components.add(component)
            if bundle_component:
                components.add(bundle_component)
        if not mappings:
            raise RuntimeError(f"Doozer returned no component mappings for group '{self.group}'")
        self._component_doozer_keys = mappings
        self._group_components = components
        return mappings

    async def _refresh_fbc_pullspecs(self, source_fbc_nvrs: List[str], existing_mr=None) -> List[str]:
        """Rebuild supplied FBCs from their exact operator provenance.

        Args:
            source_fbc_nvrs: NVRs corresponding positionally to
                ``self.fbc_pullspecs``.
            existing_mr: Reusable shipment MR whose operator builds must not
                be downgraded by this refresh.

        Returns:
            Replacement FBC pullspecs after every target build succeeds,
                ordered by their source operator identities.

        Raises:
            ValueError: If a local build-data path is combined with an explicit ref.
            RuntimeError: If an FBC cannot be mapped unambiguously to one
                operator NVR and target version, or if two source FBCs resolve
                to the same operator NVR and target, or if refreshed catalogs
                cannot be associated one-to-one with their sources.
        """
        data_path, data_gitref = self._selected_build_data_source()
        if self._fbc_merge_context is not None:
            data_gitref = self._fbc_merge_context.gitref
        component_keys = await self._load_component_doozer_keys()
        operator_nvrs_by_target: dict[str, list[str]] = {}
        source_fbcs_by_target: dict[str, list[tuple[str, str]]] = {}
        source_by_identity: dict[tuple[str, str], str] = {}

        for pullspec, fbc_nvr in zip(self.fbc_pullspecs, source_fbc_nvrs):
            operator_key = self._fbc_operator_by_pullspec.get(pullspec)
            related_nvrs = self._fbc_related_nvrs_by_pullspec.get(pullspec, [])
            candidates = []
            for related_nvr in related_nvrs:
                try:
                    component = parse_nvr(related_nvr)['name']
                except ValueError:
                    continue
                if component_keys.get(component) == operator_key:
                    candidates.append(related_nvr)

            if len(candidates) != 1:
                raise RuntimeError(
                    f"Cannot refresh FBC '{fbc_nvr}': expected exactly one operator NVR for Doozer key "
                    f"'{operator_key}', found {candidates}"
                )
            target_version = extract_ocp_version_from_nvr(fbc_nvr)
            if not target_version:
                raise RuntimeError(f"Cannot refresh FBC '{fbc_nvr}': target OCP version is missing from the NVR")
            identity = (target_version, candidates[0])
            duplicate_source = source_by_identity.get(identity)
            if duplicate_source:
                raise RuntimeError(
                    f"Cannot refresh FBC '{fbc_nvr}': it duplicates source FBC '{duplicate_source}' for "
                    f"operator NVR '{candidates[0]}' and OCP {target_version}"
                )
            source_by_identity[identity] = fbc_nvr
            operator_nvrs_by_target.setdefault(target_version, []).append(candidates[0])
            source_operator, separator, _ = fbc_nvr.partition("-fbc-")
            if not separator:
                raise RuntimeError(f"Cannot refresh FBC '{fbc_nvr}': operator identity is missing from the NVR")
            source_fbcs_by_target.setdefault(target_version, []).append((source_operator, pullspec))

        if existing_mr:
            await validate_fbc_refresh_provenance(
                self.shipment_data_repo,
                existing_mr,
                self.product,
                self.group,
                self.assembly,
                [nvr for nvrs in operator_nvrs_by_target.values() for nvr in nvrs],
                image_build_ordering=self._image_build_ordering,
            )

        results = await build_fbc_catalogs(
            runtime=self.runtime,
            group=self.group,
            assembly=self.assembly,
            version=self.assembly,
            product=self.product,
            operator_nvrs_by_target=operator_nvrs_by_target,
            data_path=data_path,
            data_gitref=data_gitref or None,
            force=True,
            reset_to_prod=True,
        )
        if self.dry_run:
            return list(self.fbc_pullspecs)

        replacement_pullspecs = []
        refresh_records = []
        for result in results:
            target = result.target_version or "default"
            source_fbcs = source_fbcs_by_target.get(target, [])
            refreshed_by_operator: dict[str, str] = {}
            for refreshed_nvr, refreshed_pullspec in zip(result.nvrs, result.pullspecs):
                refreshed_operator, separator, _ = refreshed_nvr.partition("-fbc-")
                if not separator:
                    raise RuntimeError(
                        f"Cannot associate refreshed FBC '{refreshed_nvr}' with a source: "
                        "operator identity is missing from the NVR"
                    )
                if refreshed_operator in refreshed_by_operator:
                    raise RuntimeError(
                        f"FBC refresh for OCP {target} returned multiple catalogs for operator '{refreshed_operator}'"
                    )
                refreshed_by_operator[refreshed_operator] = refreshed_pullspec

            sources: list[str] = []
            refreshed_pullspecs: list[str] = []
            for source_operator, source_pullspec in source_fbcs:
                refreshed_pullspec = refreshed_by_operator.pop(source_operator, None)
                if not refreshed_pullspec:
                    raise RuntimeError(
                        f"FBC refresh for OCP {target} did not return a catalog for operator '{source_operator}'"
                    )
                sources.append(source_pullspec)
                refreshed_pullspecs.append(refreshed_pullspec)
            if refreshed_by_operator:
                raise RuntimeError(
                    f"FBC refresh for OCP {target} returned catalogs for unexpected operators: "
                    f"{sorted(refreshed_by_operator)}"
                )

            self.logger.info(
                "Refreshed FBCs for OCP %s: %s -> %s",
                target,
                sources,
                refreshed_pullspecs,
            )
            refresh_records.append(FbcRefreshRecord(result.target_version, tuple(sources), tuple(refreshed_pullspecs)))
            replacement_pullspecs.extend(refreshed_pullspecs)
        self._fbc_refresh_records = refresh_records
        return replacement_pullspecs

    async def _preflight_fbc_merges(self, nvrs: List[str]) -> None:
        """Check all selected operator inputs and unified RP mappings before any build."""
        if self.ocp_optional or self.unified_fbc:
            return
        self._fbc_merge_targets = fbc_merge_targets(nvrs, self.fbc_pullspecs)
        if not self._fbc_merge_targets:
            self._source_fbc_inputs = []
            self._unified_release_plans = None
            return

        self._unified_release_plans = await resolve_fbc_release_plans(
            self.runtime, self.shipment_data_repo, self.shipment_data_repo_pull_url, self.create_mr, self.product
        )
        data_path, data_gitref = self._build_data_source()
        if self._fbc_merge_context is None:
            self._fbc_merge_context = self._configuration_context or await resolve_fbc_merge_context(
                self.runtime, self.group, self.assembly, data_path, data_gitref or None
            )
        validate_fbc_merge_context(self._fbc_merge_context, self.group, self.product, self._fbc_merge_targets)
        registry_auth = os.getenv('QUAY_AUTH_FILE')
        for nvr, pullspec in zip(nvrs, self.fbc_pullspecs):
            await validated_fbc_record(nvr, pullspec, self.group, registry_auth)
        self._source_fbc_inputs = list(zip(nvrs, self.fbc_pullspecs))

    async def _merge_fbc_snapshots(self, snapshots: dict) -> dict:
        """Replace operator snapshots with one built catalog per combined target."""
        data_path, _ = self._build_data_source()
        outputs = await merge_fbc_catalogs(
            self.runtime,
            self.group,
            self.assembly,
            self.product,
            self._fbc_merge_targets,
            data_path,
            self._fbc_merge_context.gitref,
        )
        combined_nvrs = {nvr for sources in self._fbc_merge_targets.values() for nvr, _ in sources}
        return {**{nvr: snapshot for nvr, snapshot in snapshots.items() if nvr not in combined_nvrs}, **outputs}

    async def run(self) -> None:
        """
        Execute the FBC release workflow.

        In default mode, produces image + fbc shipments for layered products.
        In OCP optional mode (--ocp-optional), produces extras + fbc
        shipments for OCP optional operators that were excluded from the main release.
        """
        self.logger.info(f"Starting FBC-based release workflow for {self.assembly}")
        if self.ocp_optional:
            self.logger.info("OCP optional-operator mode enabled (extras/fbc)")
            if self.excluded_components:
                self.logger.info(f"Excluding NVR components: {sorted(self.excluded_components)}")
            if not self.group.startswith('openshift-'):
                raise ValueError(
                    f"--ocp-optional requires an openshift-* group, but got '{self.group}'. "
                    "This flag is only for OCP optional operators excluded from the main OCP release. "
                    "Layered products (OADP, MTA, MTC, Logging) should use the default mode."
                )
        else:
            if self.group.startswith('openshift-'):
                raise ValueError(
                    f"Group '{self.group}' is an openshift-* group but --ocp-optional was not set. "
                    "OCP FBCs must use --ocp-optional to produce extras/fbc shipments. "
                    "Without it, cross-group filtering may discard images and produce only FBC yaml."
                )
            validate_layered_product_group_assembly(self.group, self.assembly)
            _validate_fbc_digest_pullspecs(self.fbc_pullspecs)
        self.logger.info(f"Processing {len(self.fbc_pullspecs)} FBC pullspecs")
        if self.extra_image_nvrs:
            self.logger.info(f"Including {len(self.extra_image_nvrs)} extra image NVRs")

        # Initialize environment and repositories
        self.check_env_vars()
        self.setup_working_dir()
        if self.create_mr:
            await self.setup_shipment_repo()

        # Load product before validating a reusable MR so an unrelated product's
        # shipment cannot be modified through an incorrect releases.yml pointer.
        self.product = await self._load_product_from_group_config()
        self.logger.info(f"Loaded product '{self.product}' - continuing workflow for {self.product} {self.assembly}")

        existing_mr = None
        force_previous_mr = None
        if self.create_mr and not self.ocp_optional and not self.test_mode:
            configured_mr_url = self._load_layered_product_shipment_mr()
            if configured_mr_url:
                try:
                    candidate_mr, ci_state = await validate_shipment_mr_for_operation(
                        self._gitlab,
                        self.shipment_data_repo,
                        configured_mr_url,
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
                            self.logger.warning(
                                "Previous shipment MR has active stage work that may continue during replacement: %s",
                                "; ".join(ci_state.active_stage),
                            )
                    else:
                        if _is_test_shipment_mr(candidate_mr):
                            raise ShipmentMRValidationError(
                                f"Shipment MR {configured_mr_url} is marked for testing and will not be promoted "
                                "automatically. Use --force to create a replacement release MR, or deliberately "
                                "remove the test title and warning before release."
                            )
                        existing_mr = candidate_mr
                        self.logger.info("Will reuse shipment MR: %s", configured_mr_url)
                except ShipmentMRValidationError as exc:
                    if not self.force:
                        raise
                    self.logger.warning(
                        "Configured shipment MR cannot be associated safely with this release and will be left "
                        "unchanged while --force creates a replacement: %s",
                        exc,
                    )

        related_nvrs = []
        fbc_nvrs = []

        if self.fbc_pullspecs:
            # Resolve and validate the FBC identities before the more expensive
            # related-image extraction or any shipment MR mutation.
            for fbc_pullspec in self.fbc_pullspecs:
                nvr = self.extract_fbc_nvr(fbc_pullspec)
                if not nvr:
                    if not self.ocp_optional:
                        raise ValueError(
                            f"Cannot determine the FBC NVR for '{fbc_pullspec}'. Refusing to create shipment data."
                        )
                    continue
                fbc_nvrs.append(nvr)

            if not self.ocp_optional:
                fbc_nvrs, self.fbc_pullspecs = await original_fbc_inputs(
                    fbc_nvrs, self.fbc_pullspecs, self.group, self.product, os.getenv('QUAY_AUTH_FILE')
                )
                _validate_fbc_digest_pullspecs(self.fbc_pullspecs)

            if self._auto_build_version:
                self.logger.info("Using recorded FBC bundles for %s because version is automatic", self.assembly)
            elif not self.ocp_optional:
                self._ignore_patch_version = await self._load_ignore_patch_version_from_group_config()
                # This group.yml flag permits patch-version differences while still checking major and minor.
                validate_layered_product_fbc_nvrs(
                    self.assembly, fbc_nvrs, ignore_patch_version=self._ignore_patch_version
                )
            if fbc_nvrs:
                self.logger.info(f"Extracted {len(fbc_nvrs)} FBC NVRs: {fbc_nvrs}")
            else:
                self.logger.warning("Could not extract any FBC NVRs - FBC shipments will not be created")

            # Validate that all FBC builds have the same related images.
            related_nvrs = await self.validate_fbc_related_images(self.fbc_pullspecs)

            await self._preflight_fbc_merges(fbc_nvrs)

            if self.refresh_fbcs:
                source_fbc_nvrs = list(fbc_nvrs)
                self.fbc_pullspecs = await self._refresh_fbc_pullspecs(source_fbc_nvrs, existing_mr)
                if not self.ocp_optional:
                    _validate_fbc_digest_pullspecs(self.fbc_pullspecs)
                if not self.dry_run:
                    self.logger.info("Using %d refreshed FBC pullspecs for shipment creation", len(self.fbc_pullspecs))
                    self._fbc_operator_keys = []
                    self._fbc_operator_by_pullspec = {}
                    self._fbc_related_nvrs_by_pullspec = {}
                    fbc_nvrs = []
                    for fbc_pullspec in self.fbc_pullspecs:
                        nvr = self.extract_fbc_nvr(fbc_pullspec)
                        if not nvr:
                            raise RuntimeError(
                                f"Cannot determine the refreshed FBC NVR for '{fbc_pullspec}'. "
                                "No shipment data was changed."
                            )
                        fbc_nvrs.append(nvr)
                    if not self._auto_build_version:
                        validate_layered_product_fbc_nvrs(
                            self.assembly,
                            fbc_nvrs,
                            ignore_patch_version=self._ignore_patch_version,
                        )
                    related_nvrs = await self.validate_fbc_related_images(self.fbc_pullspecs)
                    await self._preflight_fbc_merges(fbc_nvrs)

        # Combine related images with FBC NVRs
        all_nvrs = related_nvrs[:] + fbc_nvrs

        if not all_nvrs and not self.extra_image_nvrs:
            raise RuntimeError("No NVRs extracted from FBC images and no extra image NVRs provided")

        # Categorize NVRs first to separate external image references before the embargo check.
        # External images (from the prod registry, e.g. postgresql) don't carry p-flags and
        # would be incorrectly flagged as embargoed by is_nvr_embargoed() which defaults to True.
        empty_categorized: Dict[str, List[str]]
        if self.ocp_optional:
            empty_categorized = {"extras": [], "fbc": [], "external": []}
        else:
            empty_categorized = {"image": [], "fbc": [], "external": []}
        if not self.ocp_optional and all_nvrs:
            await self._load_component_doozer_keys()
        categorized_nvrs = self.categorize_nvrs(all_nvrs) if all_nvrs else empty_categorized

        # The key for the primary non-FBC image shipment depends on mode
        image_key = "extras" if self.ocp_optional else "image"

        # Defensive check: bundle rebases (and the operator-level filter in
        # build_layered_products.py) should already guarantee that the bundle/operand images
        # referenced by an FBC are never embargoed. If an embargoed NVR reaches this point
        # anyway - whether from the FBC's related images or from a manual --extra-image-nvrs
        # override - that signals a serious upstream bug (or misuse of --extra-image-nvrs), so
        # fail the release rather than silently dropping it.
        #
        # Note: this only checks non-external NVRs from the current group. External images
        # (from the prod registry) and FBC catalog NVRs don't carry p-flags and are excluded.
        try:
            embargoed_nvrs = [
                nvr for nvr in categorized_nvrs.get(image_key, []) + self.extra_image_nvrs if is_nvr_embargoed(nvr)
            ]
        except ValueError as e:
            # is_nvr_embargoed() raises when an NVR's embargo status is ambiguous (e.g. it
            # matches more than one visibility suffix). Treat that the same as finding an
            # embargoed NVR: refuse to guess and fail the release.
            raise RuntimeError(f"Refusing to create a release: unable to determine embargo status: {e}") from e
        if embargoed_nvrs:
            raise RuntimeError(
                f"Refusing to create a release referencing embargoed (private-fix) NVR(s): "
                f"{embargoed_nvrs}. This should never happen for FBC-derived NVRs and likely "
                f"indicates an upstream bug, or an embargoed NVR was passed via --extra-image-nvrs."
            )

        # Merge extra image NVRs into the primary image category
        if self.extra_image_nvrs:
            fbc_extras = [nvr for nvr in self.extra_image_nvrs if parse_nvr(nvr)['name'].endswith('-fbc')]
            if fbc_extras:
                raise RuntimeError(
                    f"--extra-image-nvrs contains FBC builds which belong in --fbc-pullspecs instead: {fbc_extras}"
                )
            self.logger.info(f"Adding {len(self.extra_image_nvrs)} extra image NVRs to {image_key} shipment")
            categorized_nvrs[image_key] = list(dict.fromkeys([*categorized_nvrs[image_key], *self.extra_image_nvrs]))

        image_snapshot = None
        if categorized_nvrs.get(image_key):
            image_snapshot = await self.create_snapshot(categorized_nvrs[image_key])

        # Create separate FBC snapshots for each FBC build
        fbc_snapshots = {}
        for fbc_nvr in fbc_nvrs:
            fbc_snapshots[fbc_nvr] = await self.create_snapshot([fbc_nvr])

        if not self.ocp_optional:
            if self._fbc_merge_targets:
                effective_images = await self._prepare_assembly(
                    categorized_nvrs.get(image_key, []), fbc_snapshots, write_output=False
                )
            else:
                effective_images = await self._prepare_assembly(categorized_nvrs.get(image_key, []), fbc_snapshots)
            original_images = categorized_nvrs.get(image_key, [])
            categorized_nvrs[image_key] = effective_images
            if any(is_nvr_embargoed(nvr) for nvr in set(effective_images) - set(original_images)):
                raise RuntimeError('Refusing to create a release referencing embargoed inherited assembly images')
            if set(effective_images) != set(original_images):
                image_snapshot = await self.create_snapshot(effective_images) if effective_images else None

        if self._fbc_merge_targets:
            fbc_snapshots = await self._merge_fbc_snapshots(fbc_snapshots)
            if self.dry_run:
                self.logger.info(
                    '[DRY-RUN] Unified catalogs validated. Final assembly and shipment files require built digests.'
                )
                return
            await self._prepare_assembly(categorized_nvrs.get(image_key, []), fbc_snapshots)

        # Generate release notes from JIRA bugs if provided
        release_notes = None
        if self.jira_bugs:
            release_notes = self.generate_release_notes()
        if not self.ocp_optional:
            release_notes = resolve_layered_product_release_notes(self.assembly, release_notes)

        # Load the matching release notes template from ocp-build-data.
        errata_type = release_notes.type if release_notes is not None else "RHBA"
        template = self._load_release_notes_template(
            kind=image_key if self.ocp_optional else None,
            errata_type=errata_type,
        )

        if template:
            if release_notes is None:
                release_notes = ReleaseNotes(type=errata_type)
            release_notes.synopsis = template["synopsis"]
            release_notes.topic = template["topic"]
            release_notes.description = template["description"]
            release_notes.solution = template["solution"]

        # Create shipment configurations
        timestamp = datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
        shipments_by_kind: Dict[str, ShipmentConfig] = {}

        # Create the primary image/extras shipment
        if image_snapshot:
            shipment_config = self.create_shipment_config(image_key, image_snapshot, release_notes=release_notes)
            shipments_by_kind[image_key] = shipment_config

        # Create separate FBC shipment for each FBC build
        fbc_counter = 1
        for fbc_nvr, fbc_snapshot in [] if self.unified_fbc else fbc_snapshots.items():
            if fbc_snapshot:
                shipment_config = self.create_shipment_config('fbc', fbc_snapshot)
                shipment_kind = f"fbc{fbc_counter:02d}"
                ocp_ver = extract_ocp_version_from_nvr(fbc_nvr)
                if ocp_ver:
                    self._fbc_ocp_versions[shipment_kind] = ocp_ver
                shipments_by_kind[shipment_kind] = shipment_config
                fbc_counter += 1

        # Write shipment files to local repository (only when not creating MR)
        if shipments_by_kind and not self.create_mr:
            await self.write_shipment_files_locally(shipments_by_kind, "prod", timestamp)

        # Create MR if requested
        if self.create_mr and shipments_by_kind:
            for config in shipments_by_kind.values():
                shipment = config.shipment
                kind = "fbc" if shipment.metadata.fbc else image_key
                await validate_snapshot_against_rpa(shipment, "prod", kind)

            if self.ocp_optional:
                try:
                    mr_url = await self.create_shipment_mr(shipments_by_kind, env="prod")
                    self.logger.info("Shipment MR: %s", mr_url)
                    main_ocp_mr_url = self._get_main_ocp_shipment_url()
                    if main_ocp_mr_url:
                        await self._set_shipment_mr_dependency(main_ocp_mr_url)
                    self._update_jira_with_mr_link(mr_url)
                    await self.set_shipment_mr_ready()
                except Exception as e:
                    self.logger.exception("Failed to create MR: %s", e)
                    if not self.dry_run:
                        self.logger.info("Continuing with local files only")
            else:
                if existing_mr:
                    # Revalidate around the draft transition because CI or MR state may have changed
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
                    await self._verify_layered_product_shipment_mr()
                    set_shipment_mr_draft(existing_mr, self.dry_run)
                    # Drafting mutates the MR; check again before replacing its shipment files.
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
                        include_fbc_ocp_version=True,
                        dry_run=self.dry_run,
                    )
                    mr_url = self._configured_shipment_mr_url
                    self.shipment_mr_url = mr_url
                    await self._update_layered_product_shipment_mr(mr_url)
                else:
                    if force_previous_mr:
                        await self._verify_layered_product_shipment_mr()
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
                            self.logger.warning(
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
                    mr_url = await self.create_shipment_mr(shipments_by_kind, env="prod")
                    if self.test_mode:
                        self.logger.info("Test mode enabled; leaving the releases.yml shipment MR pointer unchanged")
                    else:
                        await self._update_layered_product_shipment_mr(mr_url)
                    if force_previous_mr:
                        add_superseded_mr_comment(
                            self._gitlab,
                            self._configured_shipment_mr_url,
                            mr_url,
                            operation="release-from-fbc",
                            run_url=self.job_url,
                        )
                self.logger.info("Shipment MR: %s", mr_url)
                if self.refresh_fbcs:
                    add_fbc_refresh_comment(
                        self._gitlab,
                        mr_url,
                        self.assembly,
                        self._fbc_refresh_records,
                        operation="release-from-fbc",
                        run_url=self.job_url,
                        dry_run=self.dry_run,
                    )
                self._update_jira_with_mr_link(mr_url)
                await self.set_shipment_mr_ready()

        # Generate completion message
        completion_msg = (
            f"FBC-based release workflow completed for {self.product} {self.assembly}. "
            f"Created {len(shipments_by_kind)} shipment file(s) "
            f"({', '.join(shipments_by_kind.keys())}) "
            f"in repository: {self.shipment_data_repo._directory}"
        )

        if self.shipment_mr_url:
            completion_msg += f". MR: {self.shipment_mr_url}"
        self.logger.info(completion_msg)


@cli.command("release-from-fbc")
@click.option(
    "-g",
    "--group",
    metavar='NAME',
    required=True,
    help="The group to operate on e.g. oadp-1.5, mta-7.0, mtc-1.8, logging-5.9, or openshift-4.22 (with --ocp-optional)",
)
@click.option(
    "--assembly",
    metavar="ASSEMBLY_NAME",
    required=True,
    help="The assembly to operate on e.g. 1.5.3, 4.18.x",
)
@click.option(
    "--fbc-pullspecs",
    metavar="FBC_PULLSPECS",
    required=False,
    default="",
    help="Comma-separated FBC pullspecs. Layered products require repository@sha256:<64 hex characters>; tags are rejected. "
    "OCP optional inputs are unchanged. At least one of --fbc-pullspecs or --extra-image-nvrs must be provided.",
)
@click.option(
    "--extra-image-nvrs",
    metavar="EXTRA_IMAGE_NVRS",
    required=False,
    default="",
    help="Comma-separated list of extra image NVRs to include in the image shipment (not part of the FBC). At least one of --fbc-pullspecs or --extra-image-nvrs must be provided.",
)
@click.option(
    "--create-mr",
    is_flag=True,
    help="Create a merge request in the shipment data repository (requires GITLAB_TOKEN environment variable)",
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
    "--test",
    "test_mode",
    is_flag=True,
    help=(
        "Create an isolated test/debug MR, keep it draft, and skip the explicit CI pipeline trigger. Test mode "
        "does not read or update the releases.yml shipment pointer, replace a release MR, or update the release "
        "JIRA. An ART operator must review and mark it ready manually."
    ),
)
@click.option(
    "--refresh-fbcs",
    is_flag=True,
    help="Rebuild supplied FBCs from the latest production catalogs before creating shipment data.",
)
@click.option(
    '--shipment-data-repo-url',
    help='Shipment data repository URL for MR creation. If not provided, will use default based on configuration.',
)
@click.option(
    '--shipment-path',
    help='Path to shipment data repository for elliott commands. If not provided, defaults to the OCP shipment data repository URL.',
)
@click.option(
    '--jira-bugs',
    default=None,
    help='Comma-separated list of JIRA issue IDs to include in the advisory (e.g., OADP-7223,OADP-7222). '
    'When provided, release notes with bug/CVE information are generated for the image shipment.',
)
@click.option(
    '--target-release-date',
    default=None,
    help='Target ship date for the release (e.g., 2026-Mar-31 or 2026-03-31). '
    'When provided, the date is included in the shipment MR title.',
)
@click.option(
    '--ocp-optional',
    is_flag=True,
    default=False,
    help='Enable OCP optional-operator mode. Categorizes NVRs into extras/fbc '
    'kinds (matching the OCP shipment structure) instead of the default image/fbc split. '
    'All FBC related images are included by default. Use with --group openshift-4.x.',
)
@click.option(
    '--exclude-nvr-components',
    default=None,
    help='Comma-separated NVR component names to explicitly exclude from the shipment '
    '(e.g., kube-rbac-proxy-container). Only needed in edge cases with --ocp-optional.',
)
@click.option(
    '--release-jira',
    default=None,
    help='Optional JIRA ticket key or URL for the release request '
    '(e.g. OADP-1234 or https://redhat.atlassian.net/browse/OADP-1234). '
    'When provided, the ticket is referenced in the shipment MR description, and a web link '
    'to the MR is added back to the JIRA ticket.',
)
@click.option(
    '--unified-fbc',
    is_flag=True,
    default=False,
    help='Record validated LP FBCs in the assembly for unified catalogs; omit individual FBC shipments.',
)
@pass_runtime
@click_coroutine
async def release_from_fbc(
    runtime: Runtime,
    group: str,
    assembly: str,
    fbc_pullspecs: str,
    extra_image_nvrs: str,
    create_mr: bool,
    force: bool,
    test_mode: bool,
    refresh_fbcs: bool,
    unified_fbc: bool,
    shipment_data_repo_url: Optional[str],
    shipment_path: Optional[str],
    jira_bugs: Optional[str],
    target_release_date: Optional[str],
    ocp_optional: bool,
    exclude_nvr_components: Optional[str],
    release_jira: Optional[str],
):
    """
    Create shipment files from an FBC image.

    This command extracts NVRs from an FBC image and creates separate shipment files.
    It supports two modes:

    \b
    DEFAULT MODE (layered products):
      For non-OpenShift products (OADP, MTA, MTC, logging). Creates image + fbc
      shipment files. External dependencies from other groups are filtered out.

    \b
    OCP OPTIONAL MODE (--ocp-optional):
      For OCP optional operators that were excluded from the main OCP release
      (e.g., due to a dependency version conflict like kube-rbac-proxy). Creates
      extras + fbc shipment files. ALL related images from the FBC are
      included by default.

    At least one of --fbc-pullspecs or --extra-image-nvrs must be provided.

    \b
    # Layered product (default mode):
    $ artcd release-from-fbc \\
        --group oadp-1.5 \\
        --assembly 1.5.3 \\
        --fbc-pullspecs quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc@sha256:<64-character-digest>

    \b
    # OCP optional operator (all related images included):
    $ artcd release-from-fbc \\
        --group openshift-4.22 \\
        --assembly 4.22.0 \\
        --fbc-pullspecs quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc:ose-metallb-operator-fbc-4.22.0-20260528170921 \\
        --ocp-optional \\
        --create-mr

    \b
    # OCP optional operator with explicit exclusion (edge case):
    $ artcd release-from-fbc \\
        --group openshift-4.22 \\
        --assembly 4.22.0 \\
        --fbc-pullspecs quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc:ose-metallb-operator-fbc-4.22.0-20260528170921 \\
        --ocp-optional \\
        --exclude-nvr-components kube-rbac-proxy-container \\
        --create-mr
    """
    if force and not create_mr:
        raise click.ClickException("--force requires --create-mr")
    if unified_fbc and ocp_optional:
        raise click.ClickException('--unified-fbc is only supported for layered-product releases')
    if test_mode and not create_mr:
        raise click.ClickException("--test requires --create-mr")
    if test_mode and force:
        raise click.ClickException("--test cannot be combined with --force because test MRs never replace release MRs")
    if force and ocp_optional:
        raise click.ClickException("--force is only supported for layered-product releases, not --ocp-optional")
    if refresh_fbcs and ocp_optional:
        raise click.ClickException("--refresh-fbcs is only supported for layered-product releases, not --ocp-optional")

    fbc_pullspecs_list = [spec.strip() for spec in fbc_pullspecs.split(',') if spec.strip()]
    extra_image_nvrs_list = [nvr.strip() for nvr in extra_image_nvrs.split(',') if nvr.strip()]

    if not fbc_pullspecs_list and not extra_image_nvrs_list:
        raise click.ClickException("At least one of --fbc-pullspecs or --extra-image-nvrs must be provided")
    if refresh_fbcs and not fbc_pullspecs_list:
        raise click.ClickException("--refresh-fbcs requires --fbc-pullspecs")

    # Parse comma-separated JIRA bugs
    jira_bugs_list = None
    if jira_bugs:
        jira_bugs_list = [j.strip() for j in jira_bugs.split(',') if j.strip()]
        if not jira_bugs_list:
            raise click.ClickException("--jira-bugs was provided but contains no valid JIRA IDs")

    # Normalize target release date if provided
    normalized_date = None
    if target_release_date:
        normalized_date = _normalize_release_date(target_release_date)

    # Parse comma-separated exclude NVR components
    exclude_nvr_components_list = None
    if exclude_nvr_components:
        if not ocp_optional:
            raise click.ClickException("--exclude-nvr-components requires --ocp-optional to be set")
        exclude_nvr_components_list = [c.strip() for c in exclude_nvr_components.split(',') if c.strip()]

    pipeline = ReleaseFromFbcPipeline(
        runtime=runtime,
        group=group,
        assembly=assembly,
        fbc_pullspecs=fbc_pullspecs_list,
        create_mr=create_mr,
        shipment_data_repo_url=shipment_data_repo_url,
        shipment_path=shipment_path,
        jira_bugs=jira_bugs_list,
        target_release_date=normalized_date,
        extra_image_nvrs=extra_image_nvrs_list,
        ocp_optional=ocp_optional,
        exclude_nvr_components=exclude_nvr_components_list,
        release_jira=release_jira,
        force=force,
        test_mode=test_mode,
        refresh_fbcs=refresh_fbcs,
        unified_fbc=unified_fbc,
    )

    if create_mr and not ocp_optional and not runtime.dry_run:
        lock_name = locks.Lock.LAYERED_PRODUCT_SHIPMENT.value.format(group=group, assembly=assembly)
        await locks.run_with_lock(
            coro=pipeline.run(),
            lock=locks.Lock.LAYERED_PRODUCT_SHIPMENT,
            lock_name=lock_name,
        )
    else:
        await pipeline.run()
