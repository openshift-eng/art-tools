import asyncio
import itertools
import json
import logging
import os
import re
import shutil
import ssl
from collections import defaultdict
from datetime import datetime, timezone
from io import StringIO
from os import PathLike
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Collection, Dict, Iterable, List, NamedTuple, Optional, Sequence, Set, Tuple
from uuid import uuid4

import httpx
import truststore
from artcommonlib import exectools, git_helper
from artcommonlib import util as artlib_util
from artcommonlib.assembly import AssemblyTypes, assembly_config_struct, assembly_type
from artcommonlib.build_visibility import is_private_fix_pullspec
from artcommonlib.conforma import resolve_stage_policy
from artcommonlib.constants import KONFLUX_BACKGROUND_BUILD_PRIORITY, KONFLUX_PRIVATE_FBC_REPO
from artcommonlib.konflux.konflux_build_record import (
    Engine,
    KonfluxBuildOutcome,
    KonfluxBuildRecord,
    KonfluxBundleBuildRecord,
    KonfluxFbcBuildRecord,
)
from artcommonlib.konflux.konflux_db import KonfluxDb
from artcommonlib.pipeline_report import get_reporter
from artcommonlib.registry_config import RegistryConfig
from async_lru import alru_cache
from dockerfile_parse import DockerfileParser
from doozerlib import constants, opm, util
from doozerlib.backend.build_repo import BuildRepo
from doozerlib.backend.konflux_client import ECVerificationResult, ImageBuildParams, KonfluxClient
from doozerlib.backend.konflux_taskruns import record_its_taskruns
from doozerlib.backend.pipelinerun_utils import PipelineRunInfo
from doozerlib.image import ImageMetadata
from doozerlib.record_logger import RecordLogger
from elliottlib.shipment_utils import get_shipment_config_from_mr
from semver import VersionInfo
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_fixed


class AssemblyBundleCsvInfo(NamedTuple):
    """Catalog info extracted from an assembly's FBC component."""

    csv_name: str
    skip_range: Optional[str]
    bundle_blob: Optional[Dict]  # The olm.bundle blob to add to the catalog


async def get_referenced_images(
    konflux_db: "KonfluxDb", bundle_build: "KonfluxBundleBuildRecord"
) -> "List[KonfluxBuildRecord]":
    """Get operator + operand build records referenced by a bundle build.

    Filters out "external" NVRs (images we consume but don't build, e.g. postgresql).
    """
    assert bundle_build.operator_nvr, "operator_nvr is empty; doozer bug?"
    nvrs = {bundle_build.operator_nvr}
    if bundle_build.operand_nvrs:
        nvrs |= set(bundle_build.operand_nvrs)
    nvrs = {nvr for nvr in nvrs if nvr != "external"}
    assert konflux_db.record_cls is KonfluxBuildRecord, "konflux_db is not bound to KonfluxBuildRecord. Doozer bug?"
    return await konflux_db.get_build_records_by_nvrs(list(nvrs), exclude_large_columns=True, group=bundle_build.group)


LOGGER = logging.getLogger(__name__)
yaml = opm.yaml


async def load_csv_from_bundle(bundle_build: KonfluxBundleBuildRecord, manifests_dir: str) -> dict:
    """Load the ClusterServiceVersion from the given bundle image's manifests directory."""
    with TemporaryDirectory(prefix="doozer-") as tmpdir:
        await util.oc_image_extract_async(
            bundle_build.image_pullspec,
            path_specs=[f"{manifests_dir}:{tmpdir}"],
            registry_config=os.environ.get("QUAY_AUTH_FILE"),
        )
        csv_file = next(Path(tmpdir).glob("*.clusterserviceversion.yaml"), None)
        if not csv_file:
            raise IOError(f"CSV file not found in bundle {bundle_build.nvr} manifests directory {manifests_dir}")
        with csv_file.open() as stream:
            return yaml.load(stream)


PRODUCTION_INDEX_PULLSPEC_FORMAT = "registry.redhat.io/redhat/redhat-operator-index:v{major}.{minor}"
BASE_IMAGE_RHEL9_PULLSPEC_FORMAT = "registry.redhat.io/openshift{major}/ose-operator-registry-rhel9:v{major}.{minor}"
BASE_IMAGE_RHEL8_PULLSPEC_FORMAT = "registry.redhat.io/openshift{major}/ose-operator-registry:v{major}.{minor}"
FBC_BUILD_PRIORITY = str(KONFLUX_BACKGROUND_BUILD_PRIORITY)
LIFECYCLE_SCHEMA = "io.openshift.operators.lifecycles.v1alpha1"


async def get_target_fbc_arches(data_path: str, ocp_version: tuple[int, int], logger: logging.Logger) -> list[str]:
    """Read the target OpenShift group's Konflux architectures."""
    major, minor = ocp_version
    override_group = f"openshift-{major}.{minor}"
    if not data_path:
        raise ValueError(f"Cannot read konflux.arches from group {override_group}: no data path configured")

    logger.info("Using major_minor_override %s.%s, getting arches from group %s", major, minor, override_group)
    doozer_cmd = [
        'doozer',
        f'--data-path={data_path}',
        f'--group={override_group}',
        'config:read-group',
        'konflux.arches',
        '--yaml',
    ]
    try:
        _, out, _ = await exectools.cmd_gather_async(doozer_cmd)
        arches = yaml.load(out.strip()) if out.strip() else None
    except Exception as exc:
        raise RuntimeError(f"Failed to read konflux.arches from group {override_group}") from exc

    if not isinstance(arches, list) or not arches or not all(isinstance(arch, str) and arch for arch in arches):
        raise ValueError(f"Invalid konflux.arches from group {override_group}: expected a nonempty list of arches")
    logger.info("Retrieved arches from group %s: %s", override_group, arches)
    return arches


def _generate_fbc_branch_name(
    group: str, assembly: str, distgit_key: str, ocp_version: Optional[Tuple[int, int]] = None
) -> str:
    """Generate FBC branch name with optional OCP version for non-OpenShift products.

    Args:
        group: The doozer group name (e.g., "openshift-4.17", "oadp-1.4")
        assembly: Assembly name (e.g., "stream", "4.17.1")
        distgit_key: Operator distgit key (e.g., "cluster-nfd-operator")
        ocp_version: Target OCP version tuple (major, minor) for non-OpenShift products

    Returns:
        Branch name following the pattern:
        - For OpenShift: "art-{group}-assembly-{assembly}-fbc-{distgit_key}"
        - For non-OpenShift: "art-{group}-ocp-{ocp_major}.{ocp_minor}-assembly-{assembly}-fbc-{distgit_key}"
    """
    if group.startswith('openshift-'):
        # For OpenShift products, use the traditional naming
        return f"art-{group}-assembly-{assembly}-fbc-{distgit_key}"
    else:
        # For non-OpenShift products, include the target OCP version
        if ocp_version is None:
            raise ValueError(f"ocp_version is required for non-OpenShift group '{group}'")
        ocp_version_str = f"{ocp_version[0]}.{ocp_version[1]}"
        return f"art-{group}-ocp-{ocp_version_str}-assembly-{assembly}-fbc-{distgit_key}"


async def _fetch_csv_from_git(
    git_url: str,
    revision: str,
    work_dir: Path,
    logger: logging.Logger,
) -> Optional[Dict]:
    """
    Clone a git repo at a specific revision and extract the clusterserviceversion.yaml.

    Args:
        git_url: The git repository URL (e.g., https://github.com/openshift-priv/ptp-operator)
        revision: The git commit SHA to checkout
        work_dir: Working directory for the git clone
        logger: Logger instance

    Returns:
        Parsed CSV content as a dict, or None if not found
    """
    repo_dir = work_dir / "csv_repo"
    if repo_dir.exists():
        shutil.rmtree(repo_dir)

    try:
        clone_url = artlib_util.ensure_github_https_url(git_url)
        logger.info("Cloning %s at revision %s", clone_url, revision)
        await git_helper.run_git_async(
            ["clone", "--no-checkout", "--depth=1", clone_url, str(repo_dir)], check=True, github_url=clone_url
        )

        # Fetch the specific revision
        await git_helper.run_git_async(
            ["-C", str(repo_dir), "fetch", "--depth=1", "origin", revision], check=True, github_url=clone_url
        )

        # Checkout the revision
        await git_helper.run_git_async(["-C", str(repo_dir), "checkout", revision], check=True, github_url=clone_url)

        # Find the clusterserviceversion.yaml file in manifests/
        manifests_dir = repo_dir / "manifests"
        if not manifests_dir.exists():
            logger.warning("manifests/ directory not found in %s", git_url)
            return None

        csv_files = sorted(manifests_dir.rglob("*clusterserviceversion.yaml"))
        if not csv_files:
            logger.warning("No clusterserviceversion.yaml found in manifests/")
            return None
        if len(csv_files) > 1:
            raise IOError(f"Multiple clusterserviceversion.yaml files found under {manifests_dir}")

        csv_file = csv_files[0]
        logger.info("Found CSV file: %s", csv_file.name)

        with csv_file.open() as f:
            return yaml.load(f)

    except Exception as e:
        logger.warning("Failed to fetch CSV from git: %s", e)
        return None
    finally:
        if repo_dir.exists():
            shutil.rmtree(repo_dir)


class KonfluxFbcImporter:
    def __init__(
        self,
        base_dir: Path,
        group: str,
        assembly: str,
        ocp_version: Tuple[int, int],
        upcycle: bool,
        push: bool,
        commit_message: Optional[str] = None,
        fbc_repo: str = constants.ART_FBC_GIT_REPO,
        auth: Optional[opm.OpmRegistryAuth] = None,
        logger: logging.Logger | None = None,
        private_fixes: bool = False,
    ):
        self.base_dir = base_dir
        self.group = group
        self.assembly = assembly
        self.ocp_version = ocp_version
        self.upcycle = upcycle
        self.push = push
        self.commit_message = commit_message
        self.fbc_git_repo = fbc_repo
        self.private_fixes = private_fixes
        self.auth = auth
        self._logger = logger or LOGGER.getChild(self.__class__.__name__)

    async def import_from_index_image(
        self, metadata: ImageMetadata, index_image: str | None = None, strict: bool = True
    ):
        """Create a file based catalog (FBC) by importing from an existing index image.

        :param metadata: The metadata of the operator image.
        :param index_image: The index image to import from. If not provided, a default index image is used.
        :param strict: If True, raises an error if the index image is not found.
        """
        # bundle_short_name = metadata.get_olm_bundle_short_name()
        logger = self._logger.getChild(f"[{metadata.distgit_key}]")
        repo_dir = self.base_dir.joinpath(metadata.distgit_key)
        if not index_image:
            index_image = PRODUCTION_INDEX_PULLSPEC_FORMAT.format(major=self.ocp_version[0], minor=self.ocp_version[1])
            logger.info(
                "Using default index image %s for OCP %s.%s", index_image, self.ocp_version[0], self.ocp_version[1]
            )

        # Get package name of the operator
        package_name = await self._get_package_name(metadata)

        # Render the catalog from the index image
        migrate_level = "none"
        if self.ocp_version >= (4, 17):
            migrate_level = "bundle-object-to-csv-metadata"
        catalog_blobs = await self._get_catalog_blobs_from_index_image(
            index_image, package_name, migrate_level=migrate_level, strict=strict
        )
        if not catalog_blobs:
            if strict:
                raise IOError(f"Package {package_name} not found in index image {index_image}; Is it published?")
            logger.info(
                "No catalog blobs found in index image %s for package %s; will clean up the catalog directory",
                index_image,
                package_name,
            )

        # Clone the FBC repo
        build_branch = _generate_fbc_branch_name(
            group=self.group, assembly=self.assembly, distgit_key=metadata.distgit_key, ocp_version=self.ocp_version
        )
        logger.info("Cloning FBC repo %s branch %s into %s", self.fbc_git_repo, build_branch, repo_dir)
        build_repo = BuildRepo(
            url=self.fbc_git_repo,
            branch=build_branch,
            local_dir=repo_dir,
            logger=logger,
            verify_remote=self.private_fixes,
        )
        await build_repo.ensure_source(upcycle=self.upcycle, strict=False)

        # Update the FBC directory
        await self._update_dir(build_repo, package_name, catalog_blobs, logger)

        # Validate the catalog
        logger.info("Validating the catalog")
        await opm.validate(repo_dir.joinpath("catalog"))

        # Commit and push the changes
        message = self.commit_message or f"Imported catalog from index image {index_image} for {metadata.distgit_key}"
        await build_repo.commit(message, allow_empty=True)
        if self.push:
            await build_repo.push()
            logger.info("Changes pushed to remote repository %s branch %s", self.fbc_git_repo, build_branch)
        else:
            logger.info("Not pushing changes to remote repository")

    async def _update_dir(
        self,
        build_repo: BuildRepo,
        package_name: str,
        catalog_blobs: List[Dict] | None,
        logger: logging.Logger,
    ):
        """Update the FBC directory with the given package name and catalog blobs.

        Lifecycle schema blobs (``LIFECYCLE_SCHEMA``) are filtered out before
        writing because the Konflux pipeline injects fresh lifecycle data via
        its ``fbc-inject-lifecycle-oci-ta`` task.  Keeping stale entries from
        the production index would cause that task to fail.

        :param build_repo: The build repository to update.
        :param package_name: OLM package name (e.g. ``cluster-nfd-operator``).
        :param catalog_blobs: Rendered catalog blobs to write, or ``None``.
        :param logger: Logger instance.
        """
        repo_dir = build_repo.local_dir

        # Filter out lifecycle schema blobs before writing to disk.
        # The Konflux pipeline's fbc-inject-lifecycle-oci-ta task will inject
        # fresh lifecycle data from PLCC; if we include existing lifecycle blobs
        # from the production index, the injection task fails because the data
        # already exists.
        if catalog_blobs:
            filtered_blobs = [b for b in catalog_blobs if b.get("schema") != LIFECYCLE_SCHEMA]
            removed_count = len(catalog_blobs) - len(filtered_blobs)
            if removed_count:
                logger.info(
                    "Filtered out %d lifecycle blob(s) with schema %s for package %s",
                    removed_count,
                    LIFECYCLE_SCHEMA,
                    package_name,
                )
            catalog_blobs = filtered_blobs or None  # Treat empty list as None

        # Write catalog_blobs to catalog/<package>/catalog.yaml
        catalog_base_dir = repo_dir.joinpath("catalog")
        catalog_base_dir.mkdir(parents=True, exist_ok=True)
        catalog_dir = catalog_base_dir.joinpath(package_name)
        if catalog_blobs:
            catalog_dir.mkdir(parents=True, exist_ok=True)
            catalog_file_path = catalog_dir.joinpath("catalog.yaml")
            logger.info("Writing catalog blobs to %s", catalog_file_path)
            with catalog_file_path.open('w') as f:
                yaml.dump_all(catalog_blobs, f)
        elif catalog_dir.exists():
            logger.info("Catalog blobs are empty. Removing existing catalog directory %s", catalog_dir)
            shutil.rmtree(catalog_dir)

        # Generate Dockerfile
        df_path = repo_dir.joinpath("catalog.Dockerfile")
        logger.info("Generating Dockerfile %s", df_path)
        if df_path.exists():
            logger.info("Removing existing Dockerfile %s", df_path)
            df_path.unlink()
        base_image_format = (
            BASE_IMAGE_RHEL9_PULLSPEC_FORMAT if self.ocp_version >= (4, 15) else BASE_IMAGE_RHEL8_PULLSPEC_FORMAT
        )
        base_image = base_image_format.format(major=self.ocp_version[0], minor=self.ocp_version[1])
        await opm.generate_dockerfile(repo_dir, "catalog", base_image=base_image, builder_image=base_image)

        logger.info("FBC directory updated")

    @alru_cache
    async def _render_index_image(
        self, index_image: str, migrate_level: str = "none", strict: bool = True
    ) -> List[Dict] | None:
        blobs = await retry(reraise=True, stop=stop_after_attempt(3), wait=wait_fixed(5))(opm.render)(
            index_image,
            auth=self.auth,
            migrate_level=migrate_level,
            strict=strict,
        )
        return blobs

    def _filter_catalog_blobs(self, blobs: List[Dict], allowed_package_names: Set[str]):
        """Filter catalog blobs by package names.

        :param blobs: List of catalog blobs.
        :param allowed_package_names: Set of allowed package names.
        :return: Dict of filtered catalog blobs.
        """
        filtered: Dict[str, List[Dict[str, Any]]] = {}  # key is package name, value is blobs
        for blob in blobs:
            schema = blob["schema"]
            package_name = None
            match schema:
                case "olm.package":
                    package_name = blob["name"]
                case "olm.channel" | "olm.bundle" | "olm.deprecations":
                    package_name = blob["package"]
                case _:
                    package_name = blob.get("package") or blob.get("name")
                    if not package_name:
                        self._logger.warning("Skipping blob with unknown schema %s (no package/name field)", schema)
                        continue
            if package_name not in allowed_package_names:
                continue  # filtered out; skipping
            if package_name not in filtered:
                filtered[package_name] = []
            filtered[package_name].append(blob)
        return filtered

    async def _get_catalog_blobs_from_index_image(
        self, index_image: str, package_name: str, migrate_level: str = "none", strict: bool = True
    ) -> list[dict[str, Any]] | None:
        blobs = await self._render_index_image(index_image, migrate_level=migrate_level, strict=strict)
        if blobs is None:
            return None
        filtered_blobs = self._filter_catalog_blobs(blobs, {package_name})
        if package_name not in filtered_blobs:
            return None
        return filtered_blobs[package_name]

    async def _get_package_name(self, metadata: ImageMetadata) -> str:
        """Get OLM package name of the given OLM operator
        This function loads OLM package name for the operator image
        by resolving sources and loading package.yaml files.

        :param metadata: operator image metadata.
        :return: OLM package name.
        """
        source_resolver = metadata.runtime.source_resolver
        assert source_resolver, "Source resolver is not initialized; Doozer bug?"
        source = await asyncio.to_thread(source_resolver.resolve_source, metadata)
        source_dir = source_resolver.get_source_dir(source, metadata)
        csv_config = metadata.config.get('update-csv')
        if not csv_config:
            raise ValueError(f"update-csv config not found for {metadata.distgit_key}")
        source_path = source_dir.joinpath(csv_config['manifests-dir'])
        package_yaml_file = next(source_path.glob('**/*package.yaml'))
        with package_yaml_file.open() as f:
            package_yaml = yaml.load(f)
            package_name = package_yaml.get('packageName')
            if not package_name:
                raise IOError(f"Package name not found in {package_yaml_file}")
            return str(package_name)


class KonfluxFbcFragmentMerger:
    def __init__(
        self,
        dry_run: bool,
        working_dir: Path,
        group: str,
        group_config: Dict[str, Any],
        konflux_namespace: str,
        konflux_kubeconfig: str | None,
        konflux_context: str | None = None,
        upcycle: bool = False,
        commit_message: str | None = None,
        fbc_git_repo: str = constants.ART_FBC_GIT_REPO,
        fbc_git_branch: str | None = None,
        fbc_git_username: str | None = None,
        fbc_git_password: str | None = None,
        registry_auth: Optional[str] = None,
        skip_checks: bool = False,
        skip_fips_check: bool = False,
        skip_tasks: Sequence[str] = (),
        plr_template: Optional[str] = None,
        major_minor_override: Optional[Tuple[int, int]] = None,
        logger: logging.Logger | None = None,
        build_priority: str = FBC_BUILD_PRIORITY,
    ):
        """
        Initialize the KonfluxFbcFragmentMerger.
        """
        if bool(fbc_git_username) != bool(fbc_git_password):
            raise ValueError("Both fbc_git_username and fbc_git_password must be provided or neither.")
        self.dry_run = dry_run
        self.working_dir = Path(working_dir)
        self.konflux_kubeconfig = konflux_kubeconfig
        self.konflux_namespace = konflux_namespace
        self.konflux_context = konflux_context
        self.group = group
        self.group_config = group_config
        # Release catalog mergers (including unified LP catalogs) retain priority 2.
        self.build_priority = build_priority
        self.upcycle = upcycle
        self.commit_message = commit_message
        self.fbc_git_repo = fbc_git_repo
        self.fbc_git_branch = fbc_git_branch or f"art-{self.group}-fbc-stage"
        self.fbc_git_username = fbc_git_username
        self.fbc_git_password = fbc_git_password
        self.registry_auth = registry_auth
        self.skip_checks = skip_checks
        self.skip_fips_check = skip_fips_check
        self.skip_tasks = tuple(skip_tasks)
        self.plr_template = plr_template or constants.KONFLUX_DEFAULT_FBC_BUILD_PLR_TEMPLATE_URL
        self.major_minor_override = major_minor_override
        self._logger = logger or LOGGER.getChild(self.__class__.__name__)
        self._konflux_client = KonfluxClient.from_kubeconfig(
            config_file=self.konflux_kubeconfig,
            default_namespace=self.konflux_namespace,
            context=self.konflux_context,
            dry_run=self.dry_run,
            logger=logger,
        )

    async def run(self, fragments: Collection[str], target_index: str, git_auth_secret: Optional[str] = None):
        if not fragments:
            raise ValueError("At least one fragment must be provided.")
        if not target_index:
            raise ValueError("Target index must be provided.")
        if self.major_minor_override:
            major, minor = self.major_minor_override
        else:
            major = int(self.group_config.get("vars", {}).get("MAJOR"))
            minor = int(self.group_config.get("vars", {}).get("MINOR"))
        logger = self._logger

        repo_dir = self.working_dir
        logger.info("Cloning FBC repo %s branch %s into %s", self.fbc_git_repo, self.fbc_git_branch, repo_dir)
        build_repo = BuildRepo(
            url=self.fbc_git_repo,
            branch=self.fbc_git_branch,
            local_dir=repo_dir,
            username=self.fbc_git_username,
            password=self.fbc_git_password,
            logger=logger,
        )
        await build_repo.ensure_source(upcycle=self.upcycle, strict=False)

        # Merge ImageDigestMirrorSets
        idms_path = repo_dir.joinpath(".tekton/images-mirror-set.yaml")
        idms_path.parent.mkdir(parents=True, exist_ok=True)
        logger.info("Generating ImageDigestMirrorSet %s", idms_path)
        target_idms = await self._merge_idms(fragments)
        with idms_path.open('w') as ims_file:
            yaml.dump(target_idms, ims_file)
        logger.info("ImageDigestMirrorSet written to %s", idms_path)

        catalog_blobs = await self._render_catalog(fragments)

        # Write the rendered blobs to a file
        # Write catalog_blobs to catalog/catalog.yaml
        catalog_dir = repo_dir.joinpath("catalog")
        catalog_dir.mkdir(parents=True, exist_ok=True)
        catalog_file_path = catalog_dir.joinpath("catalog.yaml")
        LOGGER.info("Writing catalog blobs to %s", catalog_file_path)
        with catalog_file_path.open('w') as f:
            yaml.dump_all(catalog_blobs, f)

        # Generate Dockerfile
        df_path = repo_dir.joinpath("catalog.Dockerfile")
        LOGGER.info("Generating Dockerfile %s", df_path)
        if df_path.exists():
            LOGGER.info("Removing existing Dockerfile %s", df_path)
            df_path.unlink()
        base_image_format = (
            BASE_IMAGE_RHEL9_PULLSPEC_FORMAT if (major, minor) >= (4, 15) else BASE_IMAGE_RHEL8_PULLSPEC_FORMAT
        )
        base_image = base_image_format.format(major=major, minor=minor)
        await opm.generate_dockerfile(repo_dir, "catalog", base_image=base_image, builder_image=base_image)
        await self._prepare_source(build_repo)

        # Validate the catalog
        logger.info("Validating the catalog")
        await opm.validate(catalog_dir)

        # Commit the changes to the git repository
        if not self.dry_run:
            logger.info("Committing changes to the git repository...")
            message = self.commit_message or f"Merge FBC fragments\n\n{', '.join(fragments)}"
            await build_repo.commit(message, allow_empty=True)
            logger.info("Pushing changes to the remote repository...")
            await build_repo.push()
            logger.info(f"Changes pushed to remote repository {self.fbc_git_repo} branch {self.fbc_git_branch}")
        else:
            logger.info("Dry run enabled, not pushing changes.")

        return await self._build(build_repo, target_index, git_auth_secret)

    async def _render_catalog(self, fragments: Collection[str]) -> list[dict]:
        self._logger.info("Rendering FBC fragments...")
        semaphore = asyncio.BoundedSemaphore(5)

        async def _render_fragment(fragment: str):
            async with semaphore:
                return await opm.render(
                    fragment,
                    output_format="yaml",
                    auth=opm.OpmRegistryAuth(self.registry_auth) if self.registry_auth else None,
                )

        all_blobs = await asyncio.gather(*map(_render_fragment, fragments))
        return list(itertools.chain.from_iterable(all_blobs))

    async def _prepare_source(self, build_repo: BuildRepo):
        """Allow release mergers to add build metadata before committing."""

    async def _verify_build(self, build_repo: BuildRepo, plr_info, report) -> ECVerificationResult | None:
        """Allow release mergers to verify a built image before recording success."""

    async def _record_build(
        self,
        build_repo: BuildRepo,
        plr_info,
        outcome: KonfluxBuildOutcome,
        ec_result: ECVerificationResult | None = None,
    ):
        """Allow release mergers to record each build attempt and its verification."""

    async def _build(self, build_repo: BuildRepo, target_index: str, git_auth_secret: Optional[str], report=None):
        logger = self._logger
        konflux_client = self._konflux_client
        build_attempts = self.group_config.get("konflux", {}).get("build_attempts", 3)
        if build_attempts < 1:
            raise ValueError("konflux.build_attempts must be at least one")
        for attempt in range(build_attempts):
            logger.info(f"Attempt {attempt + 1} of {build_attempts} to start the build...")
            error = None
            created_plr = await self._start_build(
                build_repo=build_repo,
                output_image=target_index,
                git_auth_secret=git_auth_secret,
            )
            plr_name = created_plr.name
            plr_url = konflux_client.resource_url(created_plr.to_dict())
            logger.info(f"Created Pipelinerun {plr_name}: {plr_url}")
            if report:
                await report.observe(created_plr, konflux_client, attempt=attempt + 1)
            await self._record_build(build_repo, created_plr, KonfluxBuildOutcome.PENDING)

            # Wait for the Pipelinerun to complete
            logger.info(f"Waiting for Pipelinerun {plr_name} to complete...")
            plr_info = await konflux_client.wait_for_pipelinerun(plr_name, self.konflux_namespace)
            plr = plr_info.to_dict()
            succeeded_condition = plr_info.find_condition('Succeeded')
            outcome = KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition(succeeded_condition)
            if report:
                await report.observe(plr_info, konflux_client, attempt=attempt + 1)
            ec_result = None
            if outcome is KonfluxBuildOutcome.SUCCESS:
                ec_result = await self._verify_build(build_repo, plr_info, report)
                if ec_result and ec_result.ec_failed:
                    outcome = KonfluxBuildOutcome.ITS_ERROR
            await self._record_build(build_repo, plr_info, outcome, ec_result=ec_result)
            logger.info(
                "Pipelinerun %s completed with outcome: %s",
                plr_name,
                outcome,
            )
            if outcome is not KonfluxBuildOutcome.SUCCESS:
                error = KonfluxFbcBuildError(
                    f"Pipelinerun {plr_name} failed with outcome: {outcome.name} - {succeeded_condition.message or 'No message provided'}",
                    plr_name,
                    plr,
                )
                if outcome is KonfluxBuildOutcome.ITS_ERROR:
                    break
            else:
                error = None
                break
        if error:
            logger.error("Build failed after %d attempts: %s", attempt + 1, error)
            raise error
        return plr_info

    @staticmethod
    def get_application_name(group: str):
        """
        Get the application name for the given group.
        The application name is in the format `fbc-{group}-stage`.
        """
        return f"fbc-openshift-{group}-stage".replace(".", "-").replace("_", "-")

    @staticmethod
    def get_component_name(group: str):
        """
        Get the component name for the given group.
        The component name is currently the same as the application name.
        """
        app_name = KonfluxFbcFragmentMerger.get_application_name(group)
        return app_name

    async def _merge_idms(self, fragments: Collection[str]) -> dict:
        """
        Merge ImageDigestMirrorSets from the given fragments.
        This function fetches the ImageDigestMirrorSet for each fragment,
        combines them, and returns a single ImageDigestMirrorSet.

        :param fragments: List of fragment image pull specs.
        :return: Merged ImageDigestMirrorSet as a dictionary.
        """
        if not fragments:
            raise ValueError("At least one fragment must be provided.")

        async with httpx.AsyncClient(
            verify=truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT),
            timeout=httpx.Timeout(30.0),
        ) as http_client:

            @retry(
                reraise=True,
                stop=stop_after_attempt(3),
                wait=wait_fixed(5),
                retry=retry_if_exception_type(httpx.ConnectTimeout),
            )
            async def _get_fragment_idms(fragment: str) -> list[dict]:
                """
                Fetch the ImageDigestMirrorSet for a given fragment.
                """
                fragment_info = await util.oc_image_info_for_arch_async(
                    fragment,
                    registry_config=self.registry_auth,
                )
                commit = fragment_info["config"]["config"]["Labels"]["vcs-ref"]
                url = (
                    f"https://raw.githubusercontent.com/openshift-priv/art-fbc/{commit}/.tekton/images-mirror-set.yaml"
                )
                response = await http_client.get(url)
                response.raise_for_status()
                idms_data = yaml.load(StringIO(response.text))
                return idms_data

            idms_list = await asyncio.gather(*(_get_fragment_idms(fragment) for fragment in fragments))

        mirrors_by_source = defaultdict(set)
        for idms in idms_list:
            for mirror in idms.get("spec", {}).get("imageDigestMirrors", []):
                source = mirror.get("source")
                mirrors = mirror.get("mirrors", [])
                if source and mirrors:
                    mirrors_by_source[source].update(mirrors)
        target_idms = {
            "apiVersion": "config.openshift.io/v1",
            "kind": "ImageDigestMirrorSet",
            "metadata": {
                "name": "art-stage-mirror-set",
                "namespace": "openshift-marketplace",
            },
            "spec": {
                "imageDigestMirrors": [
                    {
                        "source": source,
                        "mirrors": sorted(mirrors),
                    }
                    for source, mirrors in sorted(mirrors_by_source.items())
                ],
            },
        }
        return target_idms

    def _get_build_arches(self) -> list[str]:
        return self.group_config.get("arches", list(KonfluxClient.SUPPORTED_ARCHES.keys()))

    async def _start_build(self, build_repo: BuildRepo, output_image: str, git_auth_secret: Optional[str] = None):
        logger = self._logger
        konflux_client = self._konflux_client
        commit_sha = build_repo.commit_hash
        assert commit_sha, "Commit SHA should not be empty; Doozer bug?"

        # Create application
        app_name = self.get_application_name(self.group)

        await konflux_client.ensure_application(app_name, app_name)
        logger.info(f"Created application {app_name}")

        # Create component
        comp_name = self.get_component_name(self.group)
        target_index_split = output_image.rsplit(":", maxsplit=1)
        if len(target_index_split) < 2:
            raise ValueError(f"Invalid output_image format: {output_image}. Expected format is 'repo:tag'.")
        output_image_repo = target_index_split[0]
        output_image_tag = target_index_split[1]
        # For FBC builds, multiple OCP target versions share the same Component
        # name but use different revisions (branches). Using ensure_component
        # would try to replace the Component when the revision doesn't match,
        # triggering a 403 RBAC error ("cannot set an ownerRef on a resource
        # you can't delete"). Instead, reuse the existing Component as-is and
        # only create it when it doesn't exist yet.
        existing_component = await konflux_client.get_component(comp_name, strict=False)
        if existing_component:
            logger.info(f"Component {comp_name} already exists in application {app_name}; reusing")
        else:
            await konflux_client.ensure_component(
                application=app_name,
                name=comp_name,
                component_name=comp_name,
                source_url=build_repo.https_url,
                revision=build_repo.branch,
                image_repo=output_image_repo,
            )
            logger.info(f"Created component {comp_name} in application {app_name}")

        arches = self._get_build_arches()

        group_skip_tasks = self.group_config.get("konflux", {}).get("skip_tasks", [])
        merged_skip_tasks = tuple(dict.fromkeys([*self.skip_tasks, *group_skip_tasks]))

        build_kwargs = dict(
            generate_name=f"{comp_name}-",
            namespace=self.konflux_namespace,
            application_name=app_name,
            component_name=comp_name,
            git_url=build_repo.https_url,
            commit_sha=commit_sha,
            target_branch=self.fbc_git_branch or commit_sha,
            output_image=f"{output_image_repo}:{output_image_tag}",
            building_arches=arches,
            pipelinerun_template_url=self.plr_template,
            build_params=ImageBuildParams(
                hermetic=True,
                dockerfile="catalog.Dockerfile",
                fetch_tags=False,
                skip_checks=self.skip_checks,
                skip_fips_check=self.skip_fips_check,
                skip_tasks=merged_skip_tasks,
                build_priority=self.build_priority,
            ),
        )
        if git_auth_secret:
            build_kwargs["git_auth_secret"] = git_auth_secret
        created_plr = await konflux_client.start_pipeline_run_for_image_build(**build_kwargs)
        return created_plr


class KonfluxFbcRebaser:
    def __init__(
        self,
        base_dir: str | PathLike,
        group: str,
        assembly: str,
        version: str,
        release: str,
        commit_message: str,
        push: bool,
        fbc_repo: str,
        upcycle: bool,
        ocp_version_override: Optional[Tuple[int, int]] = None,
        insert_missing_entry: bool = False,
        record_logger: Optional[RecordLogger] = None,
        private_fixes: bool = False,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.base_dir = Path(base_dir)
        self.group = group
        self.assembly = assembly
        self.version = version
        self.release = release
        self.commit_message = commit_message
        self.push = push
        self.fbc_repo = fbc_repo or constants.ART_FBC_GIT_REPO
        self.upcycle = upcycle
        self.ocp_version_override = ocp_version_override
        self._record_logger = record_logger
        self.private_fixes = private_fixes
        self._logger = logger or LOGGER.getChild(self.__class__.__name__)
        self.insert_missing_entry = insert_missing_entry

    @staticmethod
    def get_fbc_name(image_name: str):
        return f"{image_name}-fbc"

    @staticmethod
    def _extract_version_from_bundle_name(bundle_name: str) -> VersionInfo:
        """Extract semantic version from bundle name.

        Bundle names follow format: {operator-name}.v{major}.{minor}.{patch}
        Example: "oadp-operator.v1.3.9" -> VersionInfo(1, 3, 9)

        :param bundle_name: The bundle name
        :return: VersionInfo object
        :raises ValueError: If version cannot be parsed from bundle name
        """
        # Find the version part (starts with .v followed by semantic version)
        # Match the whole marker so names like vault-operator are not parsed as versions.
        parts = bundle_name.split('.')
        for i, part in enumerate(parts):
            if re.fullmatch(r'v\d+', part) and len(parts) > i + 2:
                # Extract vX.Y.Z format
                version_str = '.'.join([part[1:]] + parts[i + 1 : i + 3])  # Remove 'v' prefix
                try:
                    return VersionInfo.parse(version_str)
                except Exception as e:
                    raise ValueError(
                        f"Cannot parse semantic version from bundle name '{bundle_name}'. "
                        f"Expected format: {{operator-name}}.v{{major}}.{{minor}}.{{patch}}"
                    ) from e
        # If we reach here, no version was found
        raise ValueError(
            f"Cannot parse semantic version from bundle name '{bundle_name}'. "
            f"Expected format: {{operator-name}}.v{{major}}.{{minor}}.{{patch}}"
        )

    @staticmethod
    def _rebuild_replaces_chain(entries: list) -> None:
        """Rebuild replaces field for all entries based on their sorted order.

        After sorting entries by version, each entry should replace the previous
        entry in the list, forming a linear upgrade chain.

        :param entries: List of channel entries sorted by version
        """
        for i in range(len(entries)):
            if i == 0:
                # First entry (oldest version) replaces nothing
                entries[i].pop('replaces', None)
            else:
                # Each subsequent entry replaces the previous one
                entries[i]['replaces'] = entries[i - 1]['name']

    @classmethod
    def _insert_mid_stream_entry(cls, entries: list, new_entry: dict) -> None:
        """Insert into a linear replaces chain without changing unrelated edges.

        Existing skips and skipRange edges are left intact. A channel with a
        non-linear or non-monotonic replaces graph needs an explicit repair,
        rather than an automatic mid-stream insertion.

        :param entries: Existing entries in one channel
        :param new_entry: Entry to insert; its name must not already be present
        :raises IOError: If the insertion point or existing graph is ambiguous
        """
        names = [entry['name'] for entry in entries]
        if len(names) != len(set(names)) or new_entry['name'] in names:
            raise IOError("Cannot mid-stream insert into a channel with duplicate bundle names")

        try:
            versions = {name: cls._extract_version_from_bundle_name(name) for name in [*names, new_entry['name']]}
        except ValueError as e:
            raise IOError(f"Cannot mid-stream insert with an unparseable bundle version: {e}") from e
        if len(set(versions.values())) != len(versions):
            raise IOError("Cannot mid-stream insert into a channel with duplicate bundle versions")

        ordered = sorted(entries, key=lambda entry: versions[entry['name']])
        for index, entry in enumerate(ordered):
            if index and entry.get('replaces') != ordered[index - 1]['name']:
                raise IOError("Cannot mid-stream insert into a non-linear replaces graph")
            if not index and entry.get('replaces') in names:
                raise IOError("Cannot mid-stream insert into a cyclic replaces graph")
            if new_entry['name'] in entry.get('skips', []):
                raise IOError("Cannot mid-stream insert a bundle already skipped by this channel")

        successor = next((entry for entry in ordered if versions[entry['name']] > versions[new_entry['name']]), None)
        if successor is None:
            raise IOError("Cannot mid-stream insert a bundle newer than the channel head")
        predecessor_index = ordered.index(successor) - 1
        predecessor = ordered[predecessor_index] if predecessor_index >= 0 else None

        if predecessor:
            new_entry['replaces'] = predecessor['name']
        elif external_tail := successor.get('replaces'):
            try:
                tail_version = cls._extract_version_from_bundle_name(external_tail)
            except ValueError as e:
                raise IOError(f"Cannot safely preserve the channel's external tail edge: {e}") from e
            if tail_version >= versions[new_entry['name']]:
                raise IOError("Cannot mid-stream insert below a non-monotonic external tail edge")
            new_entry['replaces'] = external_tail

        successor['replaces'] = new_entry['name']
        entries.insert(entries.index(successor), new_entry)

    @classmethod
    def _should_skip_shared_channel_update(cls, channel: Dict, bundle_name: str, logger: logging.Logger) -> bool:
        """Keep older-minor patches out of an explicitly opted-in shared channel.

        Only stable-v<major> and stable-<major> are shared channels for this
        policy. Inspect the graph before skip migration or assembly insertion
        can mutate it. Same-minor backfills retain the existing rewire checks.

        :param channel: Channel from the target catalog, before any updates
        :param bundle_name: Incoming bundle CSV name
        :param logger: Logger for the channel skip decision
        :return: Whether to leave this channel unchanged
        :raises IOError: If a shared channel's head or versions are ambiguous
        """
        if not re.fullmatch(r'stable-v?\d+', channel['name']) or not channel['entries']:
            return False
        superseded = {entry['replaces'] for entry in channel['entries'] if entry.get('replaces')}
        superseded.update(name for entry in channel['entries'] for name in entry.get('skips', []))
        heads = [entry['name'] for entry in channel['entries'] if entry['name'] not in superseded]
        if len(heads) != 1:
            raise IOError(f"Cannot apply FBC_SHARED_CHANNEL_LATEST_MINOR_ONLY to {channel['name']}: expected one head")
        head = heads[0]
        try:
            incoming_version = cls._extract_version_from_bundle_name(bundle_name)
            head_version = cls._extract_version_from_bundle_name(head)
        except ValueError as e:
            raise IOError(f"Cannot apply FBC_SHARED_CHANNEL_LATEST_MINOR_ONLY to {channel['name']}: {e}") from e
        if incoming_version.major != head_version.major or incoming_version.minor >= head_version.minor:
            return False
        logger.info(
            "Skipping bundle %s (version %s) in shared channel %s: head %s (version %s) has a newer minor; "
            "FBC_SHARED_CHANNEL_LATEST_MINOR_ONLY is enabled",
            bundle_name,
            incoming_version,
            channel['name'],
            head,
            head_version,
        )
        return True

    _VERSIONED_CHANNEL_RE = re.compile(r'^(.+)-v?(\d+(?:\.\d+)*)$')

    @staticmethod
    def _resolve_default_channel(channel_names: Collection[str], default_channel_name: str) -> str:
        """Preserve rolling defaults and prevent minor-specific defaults moving backward.

        For versioned channels (e.g. stable-6.3, release-v1.8), finds all channels in the catalog
        that share the same prefix and returns the one with the highest semver version.
        Non-versioned channels (e.g. stable, candidate) and stable-[v]<major> rolling
        channels are returned unchanged. The latter select an update policy, not a
        lower version of stable-[v]<major>.<minor>. Other versioned families retain
        their existing highest-version policy, including major-only release-N names.
        The caller must validate that the result exists in the resulting catalog.

        :param channel_names: All channel names present in the catalog for the package.
        :param default_channel_name: The default channel name from the bundle label.
        :return: The channel name with the highest version among same-prefix channels,
                 or the unchanged default for rolling channels.
        """
        match = KonfluxFbcRebaser._VERSIONED_CHANNEL_RE.match(default_channel_name)
        if not match or re.fullmatch(r'stable-v?\d+', default_channel_name):
            return default_channel_name

        prefix = match.group(1)
        best_channel = default_channel_name
        best_version: Optional[VersionInfo] = None

        for name in channel_names:
            # A rolling major channel is a different policy, including when
            # its normalized version ties a pinned .0 channel.
            if re.fullmatch(r'stable-v?\d+', name):
                continue
            ch_match = KonfluxFbcRebaser._VERSIONED_CHANNEL_RE.match(name)
            if not ch_match or ch_match.group(1) != prefix:
                continue
            parts = ch_match.group(2).split('.')
            while len(parts) < 3:
                parts.append('0')
            try:
                version = VersionInfo.parse('.'.join(parts[:3]))
            except ValueError:
                continue
            if best_version is None or version > best_version:
                best_version = version
                best_channel = name

        return best_channel

    def _find_future_release_assembly(
        self,
        releases_config,
    ) -> Optional[str]:
        """
        Find the first standard assembly with a future release_date.

        Only considers assemblies of type STANDARD to avoid picking up
        non-standard assemblies (e.g., custom, preview, candidate).

        Args:
            releases_config: The releases configuration from releases.yml

        Returns:
            The assembly name if found, None otherwise
        """
        release_names = list(releases_config.releases.keys())
        if not release_names:
            self._logger.info("No releases found in releases.yml")
            return None

        for release_name in release_names:
            self._logger.info(f"checking assembly for {release_name}")

            # Only consider standard assemblies
            assem_type = assembly_type(releases_config, release_name)
            if assem_type != AssemblyTypes.STANDARD:
                self._logger.info("Skipping assembly %s (type=%s, expected standard)", release_name, assem_type.value)
                continue

            resolved_group = assembly_config_struct(releases_config, release_name, "group", {})
            release_date = resolved_group.get("release_date")
            self._logger.info(f"Got release date {release_date}")
            if release_date and artlib_util.is_future_release_date(release_date):
                self._logger.info(
                    "Stream build: using future release assembly %s (release_date: %s)", release_name, release_date
                )
                return release_name

        self._logger.info("No future standard release found in releases.yml")
        return None

    def _get_shipment_url_for_assembly(
        self,
        releases_config,
        assembly: str,
    ) -> Optional[str]:
        """
        Get the shipment URL for a given assembly from releases.yml.

        Args:
            releases_config: The releases configuration from releases.yml
            assembly: The assembly name to look up

        Returns:
            The shipment URL if found, None otherwise
        """
        assembly_config = releases_config.releases.get(assembly, {})
        if not assembly_config:
            self._logger.debug("Assembly %s not found in releases.yml", assembly)
            return None

        shipment_info = assembly_config.get("assembly", {}).get("group", {}).get("shipment", {})
        shipment_url = shipment_info.get("url")

        if not shipment_url:
            self._logger.debug("No shipment URL found for assembly %s", assembly)
            return None

        return shipment_url

    def _find_component_in_shipment(
        self,
        shipment,
        operator_name: str,
        bundle_name_override: Optional[str] = None,
    ):
        """
        Find a component matching the operator name in a shipment snapshot.

        Args:
            shipment: The shipment config object
            operator_name: The operator distgit key to search for
            bundle_name_override: If the operator's bundle short name was overridden
                (config.bundle_name_override), this is that overridden name. Tried
                before the default "{operator_name}-bundle" pattern.

        Returns:
            The matching component if found, None otherwise
        """
        if not shipment or not shipment.shipment.snapshot:
            return None

        # Bundle components typically follow pattern: {operator_name}-bundle
        expected_names = tuple(
            name
            for name in (
                bundle_name_override,
                f"{operator_name}-bundle",
                operator_name,
            )
            if name
        )
        for expected_name in expected_names:
            component = next(
                (c for c in shipment.shipment.snapshot.spec.components if c.name == expected_name),
                None,
            )
            if component:
                return component

        return None

    async def _extract_csv_info_from_bundle(
        self,
        bundle_component,
    ) -> Optional[Tuple[str, Optional[str]]]:
        """
        Extract CSV name and skipRange from a bundle component's source.

        Args:
            bundle_component: The bundle component from shipment snapshot

        Returns:
            Tuple of (csv_name, skip_range) if found, None otherwise
        """
        git_url = bundle_component.source.git.url
        revision = bundle_component.source.git.revision
        self._logger.info("Found bundle component %s at %s@%s", bundle_component.name, git_url, revision)

        with TemporaryDirectory(prefix=f"assembly_csv_{bundle_component.name}_") as tmpdir:
            csv_data = await _fetch_csv_from_git(git_url, revision, Path(tmpdir), self._logger)
        if not csv_data:
            self._logger.warning("Could not fetch CSV from bundle source")
            return None

        csv_name = csv_data.get("metadata", {}).get("name")
        skip_range = csv_data.get("metadata", {}).get("annotations", {}).get("olm.skipRange")

        if not csv_name:
            self._logger.warning("Could not extract CSV name from bundle source")
            return None

        self._logger.info("Found assembly bundle CSV: name=%s, skipRange=%s", csv_name, skip_range)
        return csv_name, skip_range

    async def _get_bundle_blob_from_fbc(
        self,
        fbc_component,
        csv_name: str,
    ) -> Optional[Dict]:
        """
        Render an FBC image and extract the olm.bundle blob matching the csv_name.

        Args:
            fbc_component: The FBC component from shipment snapshot
            csv_name: The CSV name to match

        Returns:
            The matching olm.bundle blob if found, None otherwise
        """
        fbc_pullspec = fbc_component.containerImage
        self._logger.info("Rendering FBC image %s to get bundle blob", fbc_pullspec)

        registry_auth = opm.OpmRegistryAuth(
            path=os.environ.get("QUAY_AUTH_FILE"),
        )
        blobs = await opm.render(fbc_pullspec, auth=registry_auth)
        if not blobs:
            self._logger.warning("No catalog blobs found in FBC image %s", fbc_pullspec)
            return None

        for blob in blobs:
            if blob.get("schema") == "olm.bundle" and blob.get("name") == csv_name:
                self._logger.info("Found olm.bundle blob for %s", csv_name)
                return blob

        self._logger.warning("Could not find olm.bundle blob for %s in FBC image", csv_name)
        return None

    async def _get_assembly_bundle_csv_info(
        self,
        metadata: ImageMetadata,
    ) -> Optional[AssemblyBundleCsvInfo]:
        """
        Get bundle CSV info (name and skipRange) from a named assembly's shipment.

        This method:
        1. Looks up the shipment MR for the latest named assembly (with future release_date)
        2. Gets the "metadata" shipment to find the bundle component
        3. Clones the bundle source at the specified revision and extracts CSV metadata
        4. Gets the "fbc" shipment to find the FBC component
        5. Renders the FBC image with opm to get the olm.bundle blob

        For stream builds, it finds a future release from releases.yml.
        For named assembly builds, it uses the current assembly.

        Args:
            metadata: The operator image metadata

        Returns:
            AssemblyBundleCsvInfo with csv_name, skip_range, and bundle_blob, or None if not found
        """
        try:
            # 1. Determine which assembly to look up
            releases_config = metadata.runtime.get_releases_config()
            if self.assembly == 'stream':
                assembly = self._find_future_release_assembly(releases_config)
                if not assembly:
                    return None
            else:
                assembly = self.assembly

            # 2. Get shipment URL from releases.yml
            shipment_url = self._get_shipment_url_for_assembly(releases_config, assembly)
            if not shipment_url:
                return None

            # 3. Get "metadata" shipment config and find bundle component
            self._logger.info("Fetching metadata shipment config from %s", shipment_url)
            metadata_shipment = get_shipment_config_from_mr(shipment_url, "metadata")
            operator_name = metadata.distgit_key
            bundle_name_override = metadata.config.bundle_name_override
            bundle_component = self._find_component_in_shipment(
                metadata_shipment,
                operator_name,
                bundle_name_override=str(bundle_name_override) if bundle_name_override else None,
            )
            if not bundle_component:
                self._logger.info("Bundle component for %s not found in assembly %s", operator_name, assembly)
                return None

            # 4. Extract CSV name and skipRange from bundle source
            csv_info = await self._extract_csv_info_from_bundle(bundle_component)
            if not csv_info:
                return None
            csv_name, skip_range = csv_info

            # 5. Get "fbc" shipment config and find FBC component for bundle blob
            self._logger.info("Fetching FBC shipment config from %s", shipment_url)
            fbc_shipment = get_shipment_config_from_mr(shipment_url, "fbc")
            fbc_component = self._find_component_in_shipment(fbc_shipment, operator_name)
            if not fbc_component:
                self._logger.info("FBC component for %s not found in assembly %s", operator_name, assembly)
                return AssemblyBundleCsvInfo(csv_name=csv_name, skip_range=skip_range, bundle_blob=None)

            # 6. Render the FBC image and get the olm.bundle blob
            bundle_blob = await self._get_bundle_blob_from_fbc(fbc_component, csv_name)
            return AssemblyBundleCsvInfo(csv_name=csv_name, skip_range=skip_range, bundle_blob=bundle_blob)

        except Exception as e:
            self._logger.warning("Failed to get assembly bundle CSV info: %s", e)
            return None

    async def rebase(
        self, metadata: ImageMetadata, bundle_build: KonfluxBundleBuildRecord, version: str, release: str
    ) -> str:
        bundle_short_name = metadata.get_olm_bundle_short_name()
        logger = self._logger.getChild(f"[{bundle_short_name}]")
        repo_dir = self.base_dir.joinpath(metadata.distgit_key)

        # Determine OCP version early -- needed for both branch naming and NVR uniqueness
        if self.ocp_version_override is not None:
            ocp_version = self.ocp_version_override
        else:
            group_config = metadata.runtime.group_config
            ocp_version = int(group_config.vars.MAJOR), int(group_config.vars.MINOR)

        # For non-OpenShift groups (layered operators), the same operator is built for multiple
        # OCP versions. Include the target OCP version in the release to ensure unique NVRs.
        if not self.group.startswith('openshift-'):
            release = f"{release}.ocp{ocp_version[0]}.{ocp_version[1]}"

        name = self.get_fbc_name(metadata.distgit_key)
        nvr = f"{name}-{version}-{release}"
        record = {
            # Status defaults to failure until explicitly set by success. This handles raised exceptions.
            'status': -1,
            "name": name,
            "message": "Unknown failure",
            "fbc_nvr": nvr,
            "bundle_nvrs": ','.join(
                [str(bundle_build.nvr)]
            ),  # Currently we only support rebasing for one bundle at a time
        }

        try:
            # Clone the FBC repo
            fbc_build_branch = _generate_fbc_branch_name(
                group=self.group, assembly=self.assembly, distgit_key=metadata.distgit_key, ocp_version=ocp_version
            )
            logger.info("Cloning FBC repo %s branch %s into %s", self.fbc_repo, fbc_build_branch, repo_dir)
            build_repo = BuildRepo(
                url=self.fbc_repo,
                branch=fbc_build_branch,
                local_dir=repo_dir,
                logger=logger,
                verify_remote=self.private_fixes,
            )
            await build_repo.ensure_source(
                upcycle=self.upcycle,
                strict=False,
            )

            # Update the FBC repo
            rebase_nvr = await self._rebase_dir(metadata, build_repo, bundle_build, version, release, logger)
            assert rebase_nvr == nvr, f"rebase_nvr != nvr; doozer bug? {rebase_nvr} != {nvr}"

            # Validate the updated catalog
            logger.info("Validating the updated catalog")
            await opm.validate(build_repo.local_dir.joinpath("catalog"))

            # Commit and push the changes
            addtional_message = (
                f"\n\n---\noperator: {bundle_build.operator_nvr}\noperands: {','.join(bundle_build.operand_nvrs)}"
            )
            await build_repo.commit(self.commit_message + addtional_message, allow_empty=True)
            if self.push:
                await build_repo.push()
            else:
                logger.info("Not pushing changes to remote repository")

            record["message"] = "Success"
            record["status"] = 0
            logger.info("rebase complete")
        except Exception as error:
            record['message'] = str(error)
            raise
        finally:
            if self._record_logger:
                self._record_logger.add_record("rebase_fbc_konflux", **record)
        return nvr

    async def _get_referenced_images(self, konflux_db: KonfluxDb, bundle_build: KonfluxBundleBuildRecord):
        return await get_referenced_images(konflux_db, bundle_build)

    async def _rebase_dir(
        self,
        metadata: ImageMetadata,
        build_repo: BuildRepo,
        bundle_build: KonfluxBundleBuildRecord,
        version: str,
        release: str,
        logger: logging.Logger,
    ) -> str:
        logger.info("Rebasing dir %s", build_repo.local_dir)

        group_config = metadata.runtime.group_config
        if self.ocp_version_override:
            ocp_version = self.ocp_version_override
        else:
            ocp_version = int(group_config.vars.MAJOR), int(group_config.vars.MINOR)
        # OCP 4.17+ requires bundle object to CSV metadata migration.
        migrate_level = "none"
        if ocp_version >= (4, 17):
            migrate_level = "bundle-object-to-csv-metadata"

        # This will raise an ValueError if the bundle delivery repo name is not set in the metadata config.
        delivery_repo_name = metadata.get_olm_bundle_delivery_repo_name()

        # Fetch bundle image info and blob
        logger.info("Fetching OLM bundle image %s from %s", bundle_build.nvr, bundle_build.image_pullspec)
        olm_bundle_image_info = await self._fetch_olm_bundle_image_info(bundle_build)
        labels = olm_bundle_image_info["config"]["config"]["Labels"]
        image_name = labels.get("name")
        if not image_name:
            raise IOError("Image name not found in bundle image")
        channel_names = labels.get("operators.operatorframework.io.bundle.channels.v1")
        if not channel_names:
            raise IOError("Channel name not found in bundle image")
        channel_names = channel_names.split(",")
        default_channel_name = labels.get("operators.operatorframework.io.bundle.channel.default.v1")

        olm_bundle_name, olm_package, olm_bundle_blob = await self._fetch_olm_bundle_blob(
            bundle_build, migrate_level=migrate_level
        )
        if olm_package != labels.get("operators.operatorframework.io.bundle.package.v1"):
            raise IOError(
                f"Package name mismatch: {olm_package} != {labels.get('operators.operatorframework.io.bundle.package.v1')}"
            )

        manifests_dir = labels.get("operators.operatorframework.io.bundle.manifests.v1")
        if not manifests_dir:
            raise IOError("Manifests directory not found in bundle image labels")
        csv = await load_csv_from_bundle(bundle_build, manifests_dir)
        olm_skip_range = csv.get("metadata", {}).get("annotations", {}).get("olm.skipRange", None)

        # Load referenced images
        konflux_db: KonfluxDb = metadata.runtime.konflux_db
        konflux_db.bind(KonfluxBuildRecord)
        ref_builds = await self._get_referenced_images(konflux_db, bundle_build)
        ref_builds.append(bundle_build)  # Include the bundle build itself (for IDMS only)
        ref_pullspecs = {
            b.image_pullspec.replace(constants.REGISTRY_PROXY_BASE_URL, constants.BREW_REGISTRY_BASE_URL)
            for b in ref_builds
        }

        # Load current catalog
        catalog_dir = build_repo.local_dir.joinpath("catalog", olm_package)
        catalog_file_path = catalog_dir.joinpath("catalog.yaml")
        if catalog_file_path.is_file():
            logger.info("Catalog file %s already exists, loading it", catalog_file_path)
            with catalog_file_path.open() as f:
                catalog_blobs = list(yaml.load_all(f))
        else:
            logger.info("Catalog file %s does not exist, bootstrap a new one", catalog_file_path)
            icon = next(iter(csv.get("spec", {}).get("icon", [])), None)
            catalog_blobs = KonfluxFbcRebaser._bootstrap_catalog(olm_package, default_channel_name, icon)

        categorized_catalog_blobs = self._catagorize_catalog_blobs(catalog_blobs)
        if olm_package not in categorized_catalog_blobs:
            raise IOError(f"Package {olm_package} not found in catalog. The FBC repo is not properly initialized.")
        if len(categorized_catalog_blobs) > 1:
            logger.warning(
                f"The catalog file {catalog_file_path} has multiple packages: {','.join(categorized_catalog_blobs.keys())}"
            )

        # Get assembly bundle info from the latest named assembly's shipment
        assembly_csv_info = None if self.private_fixes else await self._get_assembly_bundle_csv_info(metadata)
        logger.info(f"Get assembly csv info: {assembly_csv_info}")

        # Update the catalog
        skipped_channels = []

        def _update_channel(channel: Dict):
            if (
                not self.group.startswith('openshift-')
                and getattr(group_config.vars, 'FBC_SHARED_CHANNEL_LATEST_MINOR_ONLY', False) is True
                and self._should_skip_shared_channel_update(channel, olm_bundle_name, logger)
            ):
                skipped_channels.append(channel['name'])
                return
            # Update "skips" in the channel
            # FIXME: We try to mimic how `skips` field is updated by the old ET centric process.
            # We should verify if this is correct.
            skips = None

            # Detect whether existing entries form a replaces-based update graph
            # (e.g. ACM). These graphs are deliberately managed — preserve them
            # as-is and do NOT migrate skips onto the new head entry.
            has_replaces_graph = any(e.get('replaces') for e in channel['entries'])
            # Detect skips-only channels (e.g. kueue) before skip migration mutates entries.
            # LP invents/rebuilds replaces unless the channel is already skips-only.
            disable_channel_skips = bool(getattr(group_config.vars, "FBC_DISABLE_CHANNEL_SKIPS", False))
            has_skips_graph = any(e.get('skips') for e in channel['entries'])
            use_replaces = (not self.group.startswith("openshift-")) and (
                has_replaces_graph or disable_channel_skips or not has_skips_graph
            )

            if has_replaces_graph:
                logger.info("Channel has replaces-based update graph; preserving existing entries")
            elif (bundle_with_skips := next((it for it in channel['entries'] if it.get('skips')), None)) is not None:
                # the channel already has skips like
                # ------------
                # entries:
                # - name: clusterresourceoverride-operator.v4.21.0-202601292040
                #   skipRange: '>=4.3.0 <4.21.0-202601292040'
                # - name: clusterresourceoverride-operator.v4.21.0-202602091142
                #   skipRange: '>=4.3.0 <4.21.0-202602091142'
                #   skips:
                #   - clusterresourceoverride-operator.v4.21.0-202601292040
                # name: stable
                # package: clusterresourceoverride
                # schema: olm.channel
                # ------------
                # Then we move the skips field to the new bundle
                # and add the bundle name of bundle_with_skips to the skips field
                skips = set(bundle_with_skips.pop('skips'))
                skips = (skips | {bundle_with_skips['name']}) - {olm_bundle_name}
                # Also collect skips from any remaining entries (handles branching
                # upgrade graphs where multiple entries independently define skips)
                for other in channel['entries']:
                    if other is not bundle_with_skips and other.get('skips'):
                        skips.update(other.pop('skips'))
                        skips.add(other['name'])
                skips.discard(olm_bundle_name)
            elif len(channel['entries']) == 1:
                # The channel only has one entry like
                # ------------
                # entries:
                # - name: clusterresourceoverride-operator.v4.21.0-202601292040
                #   skipRange: '>=4.3.0 <4.21.0-202601292040'
                # name: stable
                # package: clusterresourceoverride
                # schema: olm.channel
                # ------------
                # In case the channel only contain one single entry, that bundle should
                # become the only member of new-entry's `skip`.
                only_entry_name = channel['entries'][0]['name']
                if only_entry_name != olm_bundle_name:
                    # Only if the new bundle build don't have the same name as the only_entry_name one
                    # if the new build have the same name like 202601292040 we should do nothing(no skips)
                    skips = {only_entry_name}

            # Add assembly bundle to skips from the latest named assembly's shipment
            if assembly_csv_info:
                if assembly_csv_info.csv_name == olm_bundle_name:
                    logger.info("Assembly bundle is the same as the current bundle, skipping")
                else:
                    if skips is None:
                        skips = set()
                    skips.add(assembly_csv_info.csv_name)
                    # Also add assembly entry to channel if not exists
                    if not any(e['name'] == assembly_csv_info.csv_name for e in channel['entries']):
                        assembly_entry = {"name": assembly_csv_info.csv_name}
                        if assembly_csv_info.skip_range:
                            assembly_entry["skipRange"] = assembly_csv_info.skip_range
                        channel['entries'].append(assembly_entry)

            # Add the current bundle to the specified channel in the catalog
            mid_stream_rewire = False
            entry = next((entry for entry in channel['entries'] if entry['name'] == olm_bundle_name), None)
            if not entry:
                logger.info("Adding bundle %s to channel %s", olm_bundle_name, channel['name'])
                entry = {"name": olm_bundle_name}

                if self.insert_missing_entry:
                    # Add entry and then sort all entries in ascending version order
                    channel['entries'].append(entry)

                    logger.info("Sorting channel entries by version order")
                    channel['entries'].sort(key=lambda e: self._extract_version_from_bundle_name(e['name']))

                    # Rebuild replaces chain for LP channels that use replaces
                    # (skip for skips-only channels like kueue)
                    if use_replaces:
                        logger.info("Rebuilding replaces chain after version sorting")
                        self._rebuild_replaces_chain(channel['entries'])
                else:
                    # A tip add replaces the current head. A mid-stream add
                    # requires an explicit opt-in and changes only its adjacent
                    # replaces edges; it must never replace a newer head.
                    # --insert-missing-entry is a separate branch above and is unaffected.
                    replaces = None
                    current_head_name = None
                    if use_replaces:
                        # Find the current head - the entry not superseded
                        # (not replaced or skipped) by any other entry
                        all_entries = list(channel['entries'])
                        superseded_names = {it.get('replaces') for it in all_entries if it.get('replaces')}
                        for it in all_entries:
                            superseded_names.update(it.get('skips', []))
                        current_head = next((it for it in all_entries if it['name'] not in superseded_names), None)
                        if current_head:
                            current_head_name = current_head['name']
                            enable_mid_stream_rewire = (
                                getattr(group_config.vars, "FBC_ENABLE_MID_STREAM_REWIRE", False) is True
                            )
                            try:
                                new_ver = self._extract_version_from_bundle_name(olm_bundle_name)
                                head_ver = self._extract_version_from_bundle_name(current_head_name)
                                if new_ver < head_ver:
                                    if not enable_mid_stream_rewire:
                                        raise IOError(
                                            f"Refusing to add {olm_bundle_name} to channel "
                                            f"{channel['name']} with replaces:{current_head_name}: "
                                            f"new CSV version ({new_ver}) is older than the current "
                                            f"channel head ({head_ver}), which would create an "
                                            f"invalid downgrade edge. Set "
                                            f"FBC_ENABLE_MID_STREAM_REWIRE: true in group.yml vars "
                                            f"to insert by semver into a linear replaces chain "
                                            f"for shared OLM channels, or use --insert-missing-entry "
                                            f"to fill a hole in version order."
                                        )
                                    mid_stream_rewire = True
                                else:
                                    replaces = current_head_name
                            except ValueError as e:
                                if enable_mid_stream_rewire:
                                    raise IOError(
                                        f"FBC_ENABLE_MID_STREAM_REWIRE is set but cannot mid-stream "
                                        f"insert {olm_bundle_name} into channel {channel['name']} "
                                        f"(head {current_head_name}): {e}. Refusing replaces:HEAD "
                                        f"to avoid an invalid upgrade graph."
                                    ) from e
                                # Tip path with unparseable names: keep historical HEAD-append
                                replaces = current_head_name

                    if mid_stream_rewire:
                        logger.info(
                            "Mid-stream insert for %s in channel %s "
                            "(new version older than head %s); "
                            "updating adjacent replaces edges",
                            olm_bundle_name,
                            channel['name'],
                            current_head_name,
                        )
                        try:
                            self._insert_mid_stream_entry(channel['entries'], entry)
                        except IOError as e:
                            raise IOError(
                                f"cannot mid-stream insert into channel {channel['name']}: {e}. Refusing replaces:HEAD."
                            ) from e
                    else:
                        channel['entries'].append(entry)
                        if replaces:
                            entry["replaces"] = replaces
            else:
                logger.warning("Bundle %s already exists in channel %s. Replacing...", olm_bundle_name, channel['name'])
                existing_replaces = entry.get("replaces")
                entry.clear()
                entry["name"] = olm_bundle_name
                if existing_replaces:
                    entry["replaces"] = existing_replaces
            if olm_skip_range:
                entry["skipRange"] = olm_skip_range
            if skips and not mid_stream_rewire:
                if self.group.startswith("openshift-") or not disable_channel_skips:
                    entry["skips"] = sorted(skips)

        for channel_name in channel_names:
            logger.info("Updating channel %s", channel_name)
            channel = categorized_catalog_blobs[olm_package]["olm.channel"].get(channel_name, None)
            if not channel:
                logger.info("Channel %s not found in package %s. Bootstrapping...", channel_name, olm_package)
                channel = KonfluxFbcRebaser._bootstrap_channel(olm_package, channel_name)
                categorized_catalog_blobs[olm_package].setdefault("olm.channel", {})[channel_name] = channel
                catalog_blobs.append(channel)
            _update_channel(channel)

        if skipped_channels and not any(
            entry['name'] == olm_bundle_name
            for channel in categorized_catalog_blobs[olm_package]['olm.channel'].values()
            for entry in channel['entries']
        ):
            raise IOError(
                f"FBC_SHARED_CHANNEL_LATEST_MINOR_ONLY skipped {olm_bundle_name} in {skipped_channels}, "
                "leaving no channel entry for the bundle. Advertise a minor-specific channel "
                "to receive this update; refusing to write an unreferenced bundle."
            )

        # Add the assembly bundle blob to the catalog if available
        if assembly_csv_info and assembly_csv_info.bundle_blob:
            assembly_bundle_name = assembly_csv_info.csv_name
            if assembly_bundle_name not in categorized_catalog_blobs[olm_package].setdefault("olm.bundle", {}):
                if skipped_channels and not any(
                    entry['name'] == assembly_bundle_name
                    for channel in categorized_catalog_blobs[olm_package]['olm.channel'].values()
                    for entry in channel['entries']
                ):
                    logger.info(
                        "Not adding assembly bundle %s: no channel references it after shared-channel skipping",
                        assembly_bundle_name,
                    )
                else:
                    logger.info("Adding assembly bundle %s to package %s", assembly_bundle_name, olm_package)
                    categorized_catalog_blobs[olm_package]["olm.bundle"][assembly_bundle_name] = (
                        assembly_csv_info.bundle_blob
                    )
                    catalog_blobs.append(assembly_csv_info.bundle_blob)

        # Set default channel
        if default_channel_name:
            package_blob = categorized_catalog_blobs[olm_package]["olm.package"][olm_package]
            package_channels = categorized_catalog_blobs[olm_package].get("olm.channel", {})
            resolved_default = default_channel_name
            if not self.group.startswith('openshift-'):
                all_channel_names = list(package_channels)
                resolved_default = self._resolve_default_channel(all_channel_names, default_channel_name)
            if resolved_default not in package_channels:
                raise ValueError(f"Default channel {resolved_default!r} not found in catalog for package {olm_package}")
            if not package_channels[resolved_default].get('entries'):
                raise ValueError(
                    f"Default channel {resolved_default!r} has no bundles in catalog for package {olm_package}"
                )
            if package_blob.get("defaultChannel") != resolved_default:
                logger.info("Setting default channel to %s", resolved_default)
                package_blob["defaultChannel"] = resolved_default

        # Standard bundles use their delivery pullspec. Private bundles are pulled directly.
        digest = bundle_build.image_pullspec.split('@', 1)[-1]
        bundle_prod_pullspec = (
            bundle_build.image_pullspec
            if self.private_fixes
            else f"{constants.DELIVERY_IMAGE_REGISTRY}/{delivery_repo_name}@{digest}"
        )
        olm_bundle_blob["image"] = bundle_prod_pullspec
        related_images = olm_bundle_blob.get("relatedImages", [])
        if related_images:
            target_entry = next((it for it in related_images if it['name'] == ""), None)
            if target_entry:
                logger.info("Replacing image reference %s with %s", target_entry['image'], bundle_prod_pullspec)
                target_entry['image'] = bundle_prod_pullspec

        # Add the new bundle blob to the catalog
        if olm_bundle_name not in categorized_catalog_blobs[olm_package].setdefault("olm.bundle", {}):
            logger.info("Adding bundle %s to package %s", olm_bundle_name, olm_package)
            categorized_catalog_blobs[olm_package]["olm.bundle"][olm_bundle_name] = olm_bundle_blob
            catalog_blobs.append(olm_bundle_blob)
        else:  # Update the existing bundle blob
            logger.warning("Bundle %s already exists in package %s. Replacing...", olm_bundle_name, olm_package)
            target_entry = categorized_catalog_blobs[olm_package]["olm.bundle"][olm_bundle_name]
            target_entry.clear()
            target_entry.update(olm_bundle_blob)

        # Write the updated catalog back to the file
        logger.info("Writing updated catalog to %s", catalog_file_path)
        catalog_dir.mkdir(parents=True, exist_ok=True)
        with catalog_file_path.open("w") as f:
            yaml.dump_all(catalog_blobs, f)

        # Add ImageDigestMirrorSet .tekton/images-mirror-set.yaml to the build repo to make Enterprise Contract happy
        image_digest_mirror_set = self._generate_image_digest_mirror_set(
            categorized_catalog_blobs[olm_package]["olm.bundle"].values(),
            ref_pullspecs,
        )
        dot_tekton_dir = build_repo.local_dir.joinpath(".tekton")
        images_mirror_set_file_path = dot_tekton_dir.joinpath("images-mirror-set.yaml")
        if not image_digest_mirror_set:
            logger.info("No related images found, deleting existing images-mirror-set.yaml")
            images_mirror_set_file_path.unlink(missing_ok=True)
        else:
            logger.info("Adding ImageDigestMirrorSet to build repo")
            dot_tekton_dir.mkdir(exist_ok=True)
            with images_mirror_set_file_path.open('w') as f:
                yaml.dump(image_digest_mirror_set, f)

        # Update Dockerfile
        dockerfile_path = build_repo.local_dir.joinpath("catalog.Dockerfile")
        if dockerfile_path.is_file():
            logger.info("Dockerfile %s already exists, removing it", dockerfile_path)
            await asyncio.to_thread(dockerfile_path.unlink)
        base_image_format = (
            BASE_IMAGE_RHEL9_PULLSPEC_FORMAT if ocp_version >= (4, 15) else BASE_IMAGE_RHEL8_PULLSPEC_FORMAT
        )
        base_image = base_image_format.format(major=ocp_version[0], minor=ocp_version[1])
        await opm.generate_dockerfile(build_repo.local_dir, "catalog", base_image=base_image, builder_image=base_image)

        logger.info("Updating Dockerfile %s", dockerfile_path)
        dfp = DockerfileParser(str(dockerfile_path))
        metadata_envs: Dict[str, str] = {
            '__doozer_group': self.group,
            '__doozer_key': metadata.distgit_key,
            '__doozer_version': version,
            '__doozer_release': release,
            '__doozer_bundle_nvrs': ','.join([str(bundle_build.nvr)]),
        }
        for key, value in metadata_envs.items():
            if dfp.envs.get(key) != value:
                logger.info("Setting %s=%s", key, value)
                dfp.envs[key] = value

        dfp.labels['io.openshift.build.source-location'] = bundle_build.source_repo
        dfp.labels['io.openshift.build.commit.id'] = bundle_build.commitish

        # The following label is used internally by ART's shipment pipeline
        name = self.get_fbc_name(metadata.distgit_key)
        dfp.labels['com.redhat.art.name'] = name
        nvr = f'{name}-{version}-{release}'
        dfp.labels['com.redhat.art.nvr'] = nvr
        dfp.labels['com.redhat.art.bundle.pullspec'] = bundle_prod_pullspec
        dfp.labels['com.redhat.art.private-fixes'] = str(self.private_fixes).lower()
        return nvr

    @staticmethod
    def _bootstrap_catalog(
        package_name: str, default_channel: str, icon: Dict[str, str] | None
    ) -> List[Dict[str, Any]]:
        """Bootstrap a new catalog for the given package name.
        :param package_name: The name of the package to bootstrap.
        :param default_channel: The default channel for the package.
        :param icon: Optional icon data to include in the package. e.g. {"base64data": "...", "mediatype": "..."}
        :return: A dictionary representing the catalog.
        """
        # Following https://github.com/konflux-ci/olm-operator-konflux-sample/blob/main/v4.13/catalog-template.json
        if not icon:
            # Default icon if not provided
            icon = {
                "base64data": "PHN2ZyBpZD0iZjc0ZTM5ZDEtODA2Yy00M2E0LTgyZGQtZjM3ZjM1NWQ4YWYzIiBkYXRhLW5hbWU9Ikljb24iIHhtbG5zPSJodHRwOi8vd3d3LnczLm9yZy8yMDAwL3N2ZyIgdmlld0JveD0iMCAwIDM2IDM2Ij4KICA8ZGVmcz4KICAgIDxzdHlsZT4KICAgICAgLmE0MWM1MjM0LWExNGEtNGYzZC05MTYwLTQ0NzJiNzZkMDA0MCB7CiAgICAgICAgZmlsbDogI2UwMDsKICAgICAgfQogICAgPC9zdHlsZT4KICA8L2RlZnM+CiAgPGc+CiAgICA8cGF0aCBjbGFzcz0iYTQxYzUyMzQtYTE0YS00ZjNkLTkxNjAtNDQ3MmI3NmQwMDQwIiBkPSJNMjUsMTcuMzhIMjMuMjNhNS4yNyw1LjI3LDAsMCwwLTEuMDktMi42NGwxLjI1LTEuMjVhLjYyLjYyLDAsMSwwLS44OC0uODhsLTEuMjUsMS4yNWE1LjI3LDUuMjcsMCwwLDAtMi42NC0xLjA5VjExYS42Mi42MiwwLDEsMC0xLjI0LDB2MS43N2E1LjI3LDUuMjcsMCwwLDAtMi42NCwxLjA5bC0xLjI1LTEuMjVhLjYyLjYyLDAsMCwwLS44OC44OGwxLjI1LDEuMjVhNS4yNyw1LjI3LDAsMCwwLTEuMDksMi42NEgxMWEuNjIuNjIsMCwwLDAsMCwxLjI0aDEuNzdhNS4yNyw1LjI3LDAsMCwwLDEuMDksMi42NGwtMS4yNSwxLjI1YS42MS42MSwwLDAsMCwwLC44OC42My42MywwLDAsMCwuODgsMGwxLjI1LTEuMjVhNS4yNyw1LjI3LDAsMCwwLDIuNjQsMS4wOVYyNWEuNjIuNjIsMCwwLDAsMS4yNCwwVjIzLjIzYTUuMjcsNS4yNywwLDAsMCwyLjY0LTEuMDlsMS4yNSwxLjI1YS42My42MywwLDAsMCwuODgsMCwuNjEuNjEsMCwwLDAsMC0uODhsLTEuMjUtMS4yNWE1LjI3LDUuMjcsMCwwLDAsMS4wOS0yLjY0SDI1YS42Mi42MiwwLDAsMCwwLTEuMjRabS03LDQuNjhBNC4wNiw0LjA2LDAsMSwxLDIyLjA2LDE4LDQuMDYsNC4wNiwwLDAsMSwxOCwyMi4wNloiLz4KICAgIDxwYXRoIGNsYXNzPSJhNDFjNTIzNC1hMTRhLTRmM2QtOTE2MC00NDcyYjc2ZDAwNDAiIGQ9Ik0yNy45LDI4LjUyYS42Mi42MiwwLDAsMS0uNDQtLjE4LjYxLjYxLDAsMCwxLDAtLjg4LDEzLjQyLDEzLjQyLDAsMCwwLDIuNjMtMTUuMTkuNjEuNjEsMCwwLDEsLjMtLjgzLjYyLjYyLDAsMCwxLC44My4yOSwxNC42NywxNC42NywwLDAsMS0yLjg4LDE2LjYxQS42Mi42MiwwLDAsMSwyNy45LDI4LjUyWiIvPgogICAgPHBhdGggY2xhc3M9ImE0MWM1MjM0LWExNGEtNGYzZC05MTYwLTQ0NzJiNzZkMDA0MCIgZD0iTTI3LjksOC43M2EuNjMuNjMsMCwwLDEtLjQ0LS4xOUExMy40LDEzLjQsMCwwLDAsMTIuMjcsNS45MWEuNjEuNjEsMCwwLDEtLjgzLS4zLjYyLjYyLDAsMCwxLC4yOS0uODNBMTQuNjcsMTQuNjcsMCwwLDEsMjguMzQsNy42NmEuNjMuNjMsMCwwLDEtLjQ0LDEuMDdaIi8+CiAgICA8cGF0aCBjbGFzcz0iYTQxYzUyMzQtYTE0YS00ZjNkLTkxNjAtNDQ3MmI3NmQwMDQwIiBkPSJNNS4zNSwyNC42MmEuNjMuNjMsMCwwLDEtLjU3LS4zNUExNC42NywxNC42NywwLDAsMSw3LjY2LDcuNjZhLjYyLjYyLDAsMCwxLC44OC44OEExMy40MiwxMy40MiwwLDAsMCw1LjkxLDIzLjczYS42MS42MSwwLDAsMS0uMy44M0EuNDguNDgsMCwwLDEsNS4zNSwyNC42MloiLz4KICAgIDxwYXRoIGNsYXNzPSJhNDFjNTIzNC1hMTRhLTRmM2QtOTE2MC00NDcyYjc2ZDAwNDAiIGQ9Ik0xOCwzMi42MkExNC42NCwxNC42NCwwLDAsMSw3LjY2LDI4LjM0YS42My42MywwLDAsMSwwLS44OC42MS42MSwwLDAsMSwuODgsMCwxMy40MiwxMy40MiwwLDAsMCwxNS4xOSwyLjYzLjYxLjYxLDAsMCwxLC44My4zLjYyLjYyLDAsMCwxLS4yOS44M0ExNC42NywxNC42NywwLDAsMSwxOCwzMi42MloiLz4KICAgIDxwYXRoIGNsYXNzPSJhNDFjNTIzNC1hMTRhLTRmM2QtOTE2MC00NDcyYjc2ZDAwNDAiIGQ9Ik0zMCwyOS42MkgyN2EuNjIuNjIsMCwwLDEtLjYyLS42MlYyNmEuNjIuNjIsMCwwLDEsMS4yNCwwdjIuMzhIMzBhLjYyLjYyLDAsMCwxLDAsMS4yNFoiLz4KICAgIDxwYXRoIGNsYXNzPSJhNDFjNTIzNC1hMTRhLTRmM2QtOTE2MC00NDcyYjc2ZDAwNDAiIGQ9Ik03LDMwLjYyQS42Mi42MiwwLDAsMSw2LjM4LDMwVjI3QS42Mi42MiwwLDAsMSw3LDI2LjM4aDNhLjYyLjYyLDAsMCwxLDAsMS4yNEg3LjYyVjMwQS42Mi42MiwwLDAsMSw3LDMwLjYyWiIvPgogICAgPHBhdGggY2xhc3M9ImE0MWM1MjM0LWExNGEtNGYzZC05MTYwLTQ0NzJiNzZkMDA0MCIgZD0iTTI5LDkuNjJIMjZhLjYyLjYyLDAsMCwxLDAtMS4yNGgyLjM4VjZhLjYyLjYyLDAsMCwxLDEuMjQsMFY5QS42Mi42MiwwLDAsMSwyOSw5LjYyWiIvPgogICAgPHBhdGggY2xhc3M9ImE0MWM1MjM0LWExNGEtNGYzZC05MTYwLTQ0NzJiNzZkMDA0MCIgZD0iTTksMTAuNjJBLjYyLjYyLDAsMCwxLDguMzgsMTBWNy42Mkg2QS42Mi42MiwwLDAsMSw2LDYuMzhIOUEuNjIuNjIsMCwwLDEsOS42Miw3djNBLjYyLjYyLDAsMCwxLDksMTAuNjJaIi8+CiAgPC9nPgo8L3N2Zz4K",
                "mediatype": "image/svg+xml",
            }
        elif "base64data" not in icon or "mediatype" not in icon:
            raise ValueError("Icon must contain 'base64data' and 'mediatype' fields")

        default_channel = default_channel or "stable"
        package_blob = {
            "defaultChannel": default_channel,
            "icon": icon,
            "name": package_name,
            "schema": "olm.package",
        }
        channel_blob = KonfluxFbcRebaser._bootstrap_channel(package_name, default_channel)
        return [
            package_blob,
            channel_blob,
        ]

    @staticmethod
    def _bootstrap_channel(package_name: str, channel_name: str) -> Dict[str, Any]:
        """Bootstrap a new channel for the given package.
        :param package_name: The name of the package.
        :param channel_name: The name of the channel to bootstrap.
        :return: A dictionary representing the channel blob.
        """
        channel_blob = {
            "entries": [],
            "name": channel_name,
            "package": package_name,
            "schema": "olm.channel",
        }
        return channel_blob

    def _generate_image_digest_mirror_set(self, olm_bundle_blobs: Iterable[Dict], ref_pullspecs: Iterable[str]):
        dest_repos = {}
        for bundle_blob in olm_bundle_blobs:
            for related_image in bundle_blob.get("relatedImages", []):
                if '@' in related_image["image"]:
                    repo, digest = related_image["image"].split('@', 1)
                    dest_repos[digest] = repo
                else:
                    continue
        for pullspec in ref_pullspecs:
            p_split = pullspec.split('@', 1)
            if len(p_split) == 1:
                raise ValueError(
                    f"{p_split} invalid, it dosen't contains @, olm_bundle_blobs: {olm_bundle_blobs} \n ref_pullspecs: {ref_pullspecs}"
                )
        source_repos = {p_split[1]: p_split[0] for pullspec in ref_pullspecs if (p_split := pullspec.split('@', 1))}
        if not dest_repos:
            return None
        image_digest_mirror_set = {
            "apiVersion": "config.openshift.io/v1",
            "kind": "ImageDigestMirrorSet",
            "metadata": {
                "name": "art-images-mirror-set",
                "namespace": "openshift-marketplace",
            },
            "spec": {
                "imageDigestMirrors": sorted(
                    [
                        {
                            "source": dest_repos[sha],
                            "mirrors": [
                                source_repo,
                            ],
                        }
                        # If source is same as destination, we don't need to add an IDMS mapping
                        for sha, source_repo in source_repos.items()
                        if sha in dest_repos and source_repo != dest_repos[sha]
                    ],
                    key=lambda x: x["source"],
                ),
            },
        }
        return image_digest_mirror_set

    async def _fetch_olm_bundle_image_info(self, bundle_build: KonfluxBundleBuildRecord):
        return await util.oc_image_info_for_arch_async(
            bundle_build.image_pullspec,
            registry_config=os.environ.get("QUAY_AUTH_FILE"),
        )

    async def _fetch_olm_bundle_blob(self, bundle_build: KonfluxBundleBuildRecord, migrate_level: str):
        """Fetch the olm.bundle blob for the given bundle build.

        :param bundle_build: The bundle build record.
        :param migrate_level: The migration level to use.
        :return: A tuple of (bundle name, package name, bundle blob).
        """
        registry_auth = opm.OpmRegistryAuth(
            path=os.environ.get("QUAY_AUTH_FILE"),
        )
        rendered_blobs = await opm.render(bundle_build.image_pullspec, migrate_level=migrate_level, auth=registry_auth)
        if not isinstance(rendered_blobs, list) or len(rendered_blobs) != 1:
            raise IOError(f"Expected exactly one rendered blob, but got {len(rendered_blobs)}")
        olm_bundle_blob = rendered_blobs[0]
        if olm_bundle_blob.get('schema') != 'olm.bundle':
            raise IOError(f"Bundle blob has invalid schema: {olm_bundle_blob.get('schema')}")
        olm_package = olm_bundle_blob["package"]
        if not olm_package:
            raise IOError("Package not found in bundle blob")
        assert isinstance(olm_package, str), f"Expected package name to be a string, but got {type(olm_package)}"
        olm_bundle_name = olm_bundle_blob["name"]
        if not olm_bundle_name:
            raise IOError("Name not found in bundle blob")
        assert isinstance(olm_bundle_name, str), f"Expected bundle name to be a string, but got {type(olm_bundle_name)}"
        return olm_bundle_name, olm_package, olm_bundle_blob

    def _catagorize_catalog_blobs(self, blobs: List[Dict]):
        """Given a list of catalog blobs, categorize them by schema and package name.

        :param blobs: A list of catalog blobs.
        :return: a dictionary of the form {package_name: {schema: {blob_name: blob}}}
        """
        categorized_blobs = {}
        for blob in blobs:
            schema = blob["schema"]
            package_name = None
            match schema:
                case "olm.package":
                    package_name = blob["name"]
                case "olm.channel" | "olm.bundle" | "olm.deprecations":
                    package_name = blob["package"]
                case _:
                    package_name = blob.get("package") or blob.get("name")
                    if not package_name:
                        self._logger.warning("Skipping blob with unsupported schema %s", schema)
                        continue
            if not package_name:
                raise IOError(f"Couldn't determine package name for unknown schema: {schema}")
            blob_key = package_name if schema == "olm.deprecations" else blob.get("name", f"{schema}:{package_name}")
            categorized_blobs.setdefault(package_name, {}).setdefault(schema, {})[blob_key] = blob
        return categorized_blobs


class KonfluxFbcBuildError(Exception):
    def __init__(self, message: str, pipelinerun_name: str, pipelinerun_dict: Optional[Dict]) -> None:
        super().__init__(message)
        self.pipelinerun_name = pipelinerun_name
        self.pipelinerun_dict = pipelinerun_dict


class KonfluxFbcBuilder:
    def __init__(
        self,
        base_dir: Path,
        group: str,
        assembly: str,
        product: str,
        db: KonfluxDb,
        fbc_repo: str,
        konflux_namespace: str,
        konflux_kubeconfig: Optional[str] = None,
        konflux_context: Optional[str] = None,
        image_repo: str = constants.KONFLUX_DEFAULT_FBC_REPO,
        skip_checks: bool = False,
        skip_tasks: Sequence[str] = (),
        pipelinerun_template_url: str = constants.KONFLUX_DEFAULT_FBC_BUILD_PLR_TEMPLATE_URL,
        dry_run: bool = False,
        major_minor_override: Optional[Tuple[int, int]] = None,
        record_logger: Optional[RecordLogger] = None,
        logger: logging.Logger = LOGGER,
        build_priority: str = FBC_BUILD_PRIORITY,
    ):
        self.base_dir = base_dir
        self.group = group
        self.assembly = assembly
        self.product = product
        self.build_priority = build_priority
        self._db = db
        self.fbc_repo = fbc_repo or constants.ART_FBC_GIT_REPO
        self.konflux_namespace = konflux_namespace
        self.konflux_kubeconfig = konflux_kubeconfig
        self.konflux_context = konflux_context
        self.image_repo = image_repo
        self.skip_checks = skip_checks
        self.skip_tasks = tuple(skip_tasks)
        self.pipelinerun_template_url = pipelinerun_template_url
        self.dry_run = dry_run
        self.major_minor_override = major_minor_override
        self._record_logger = record_logger
        self._logger = logger.getChild(self.__class__.__name__)
        self._konflux_client = KonfluxClient.from_kubeconfig(
            default_namespace=konflux_namespace,
            config_file=konflux_kubeconfig,
            context=konflux_context,
            dry_run=self.dry_run,
        )

    @staticmethod
    def get_application_name(group_name: str) -> str:
        # Note: for now, we use a different application for each image
        # In future, we might change it to one application per group for all images
        return f"fbc-{group_name}".replace(".", "-").replace("_", "-")

    @staticmethod
    def get_component_name(group_name: str, image_name: str) -> str:
        application_name = KonfluxFbcBuilder.get_application_name(group_name)
        # Openshift doesn't allow dots or underscores in any of its fields, so we replace them with dashes
        name = f"{application_name}-{image_name}".replace(".", "-").replace("_", "-")
        # A component resource name must start with a lower case letter and must be no more than 63 characters long.
        # 'fbc-openshift-4-17-openshift-kubernetes-nmstate-operator' -> 'fbc-ose-4-17-openshift-kubernetes-nmstate-operator'
        name = f"fbc-ose-{name[14:]}" if name.startswith("fbc-openshift-") else name
        return name

    def _extract_git_commits_from_nvrs(self, bundle_nvrs: str) -> list[str]:
        """Extract git commit hashes from bundle NVRs, including the 'g' prefix.

        Example: "cluster-nfd-operator-metadata-container-v4.12.0.202509242028.p2.gd5498aa.assembly.stream.el8-1" -> ["gd5498aa"]
        """
        if not bundle_nvrs:
            return []

        import re

        commits = []
        # Split by comma in case there are multiple NVRs
        nvrs = bundle_nvrs.split(',')

        for nvr in nvrs:
            nvr = nvr.strip()
            if nvr:
                # Look for pattern .g<commit> in the NVR and extract including the 'g'
                match = re.search(r'\.(g[a-f0-9]+)\.', nvr)
                if match:
                    commit = match.group(1)  # This includes the 'g' prefix
                    if commit not in commits:  # Avoid duplicates
                        commits.append(commit)

        return commits

    async def _resolve_upstream_commit(self, labels: Dict[str, str], logger: logging.Logger) -> Optional[str]:
        """Resolve the upstream operator source SHA, independently of the build repo SHA.

        The rebaser copies the upstream SHA from the bundle build record into the
        catalog label. If it is absent, inspect the referenced bundle in stage,
        where bundles are published under a tag equal to their source digest.
        """
        bundle_pullspec = labels.get("com.redhat.art.bundle.pullspec")
        catalog_commit = labels.get("io.openshift.build.commit.id")
        if catalog_commit:
            commit = catalog_commit
        elif bundle_pullspec:
            match = re.fullmatch(r"registry\.redhat\.io/(.+)@sha256:([a-f0-9]{64})", bundle_pullspec)
            if not match:
                raise ValueError(f"Invalid FBC bundle pullspec: {bundle_pullspec}")
            stage_pullspec = f"registry.stage.redhat.io/{match[1]}:{match[2]}"
            image_info = await util.oc_image_info_for_arch_async(
                stage_pullspec, registry_config=os.getenv("REGISTRY_AUTH_FILE") or os.getenv("QUAY_AUTH_FILE")
            )
            bundle_labels = image_info.get("config", {}).get("config", {}).get("Labels") or {}
            commit = bundle_labels.get("io.openshift.build.commit.id")
        else:
            commit = catalog_commit
            if not commit:
                logger.warning("No upstream source metadata in catalog.Dockerfile; skipping upstream SHA tags")
                return None
        if not isinstance(commit, str) or not re.fullmatch(r"[a-fA-F0-9]{40}", commit):
            raise ValueError(f"Invalid or missing upstream source commit SHA for FBC: {commit!r}")
        return commit.lower()

    async def _get_build_arches(self, metadata: ImageMetadata, logger: logging.Logger) -> list[str]:
        if not self.major_minor_override:
            return metadata.get_arches()

        return await get_target_fbc_arches(metadata.runtime.data_path, self.major_minor_override, logger)

    async def ensure_source(self, metadata: ImageMetadata, upcycle: bool = False) -> BuildRepo:
        """Ensure the expected FBC source branch is checked out.

        Args:
            metadata: Operator image metadata used to derive the FBC branch.
            upcycle: Delete an existing checkout and clone the remote branch again.

        Returns:
            The prepared FBC build repository.
        """
        if self.major_minor_override:
            ocp_version = self.major_minor_override
        else:
            group_config = metadata.runtime.group_config
            ocp_version = int(group_config.vars.MAJOR), int(group_config.vars.MINOR)

        build_branch = _generate_fbc_branch_name(
            group=self.group, assembly=self.assembly, distgit_key=metadata.distgit_key, ocp_version=ocp_version
        )
        repo_dir = self.base_dir.joinpath(metadata.distgit_key)
        build_repo = BuildRepo(
            url=self.fbc_repo,
            branch=build_branch,
            local_dir=repo_dir,
            logger=self._logger.getChild(f"[{metadata.get_olm_bundle_short_name()}]"),
            verify_remote=self.image_repo == KONFLUX_PRIVATE_FBC_REPO,
        )
        if upcycle:
            await build_repo.ensure_source(upcycle=True, strict=True)
        else:
            await build_repo.ensure_source(strict=True)
        return build_repo

    def _get_resource_names(self, metadata: ImageMetadata, output_image: str) -> tuple[str, str]:
        app_name = self.get_application_name(self.group)
        component_name = self.get_component_name(self.group, metadata.distgit_key)
        if is_private_fix_pullspec(output_image):
            app_name = artlib_util.private_fix_resource_name(app_name)
            component_name = artlib_util.private_fix_resource_name(component_name)
        return app_name, component_name

    async def build(
        self, metadata: ImageMetadata, operator_nvr: Optional[str] = None, git_auth_secret: Optional[str] = None
    ):
        bundle_short_name = metadata.get_olm_bundle_short_name()
        logger = self._logger.getChild(f"[{bundle_short_name}]")
        report = get_reporter().component(
            'fbc', metadata.distgit_key, display_name=metadata.distgit_key, dry_run=self.dry_run
        )
        await report.set_status('Pending')
        logger.info("Building FBC for %s", metadata.distgit_key)

        record = {
            # Status defaults to failure until explicitly set by success. This handles raised exceptions.
            'status': -1,
            "name": metadata.distgit_key,
            "message": "Unknown failure",
            "task_id": "n/a",
            "task_url": "n/a",
            "fbc_nvr": "n/a",
            "bundle_nvrs": "n/a",
        }

        try:
            ec_policy = resolve_stage_policy(self.product, build_type='fbc')
            await report.configure_checks(
                ([{'kind': 'conforma', 'name': 'Conforma', 'blocking': True}] if ec_policy else [])
                + [{'kind': 'release', 'name': 'Publish FBC', 'blocking': True}]
            )
            # Clone or load the FBC repository
            repo_dir = self.base_dir.joinpath(metadata.distgit_key)
            build_repo = None
            if self.image_repo == KONFLUX_PRIVATE_FBC_REPO and repo_dir.exists():
                build_repo = await BuildRepo.from_local_dir(repo_dir, logger, expected_url=self.fbc_repo)
            elif repo_dir.exists():
                logger.info("Loading existing FBC repository...")
                build_repo = await BuildRepo.from_local_dir(repo_dir, logger)
                logger.info("FBC repository loaded from %s", repo_dir)
            else:
                build_repo = await self.ensure_source(metadata)
                logger.info("FBC repository cloned to %s", repo_dir)

            # Parse catalog.Dockerfile
            dfp = DockerfileParser(str(repo_dir.joinpath("catalog.Dockerfile")))
            version = dfp.envs.get("__doozer_version")
            release = dfp.envs.get("__doozer_release")
            if not version or not release:
                raise ValueError("Version and release not found in the catalog.Dockerfile. Did you rebase?")
            logger.info("Version: %s, Release: %s", version, release)
            bundle_nvrs = dfp.envs.get("__doozer_bundle_nvrs")
            if bundle_nvrs:
                record["bundle_nvrs"] = bundle_nvrs

            # Start FBC build
            logger.info("Starting FBC build...")
            build_attempts = metadata.get_konflux_build_attempts()
            name = dfp.labels.get('com.redhat.art.name')
            if not name:
                raise ValueError("FBC name not found in the catalog.Dockerfile. Did you rebase?")
            record["name"] = name
            nvr = dfp.labels.get('com.redhat.art.nvr')
            if not nvr:
                raise ValueError("FBC NVR not found in the catalog.Dockerfile. Did you rebase?")
            record["fbc_nvr"] = nvr
            # Private fixes must never be staged in the shared art-images repository.
            # Use an invocation-specific tag in their existing private repository.
            if self.image_repo == KONFLUX_PRIVATE_FBC_REPO:
                output_image = f"{self.image_repo}:unverified-{uuid4().hex}"
            else:
                output_image = f"{constants.KONFLUX_DEFAULT_IMAGE_REPO}:{nvr}"
            app_name, component_name = self._get_resource_names(metadata, output_image)

            try:
                arches = await self._get_build_arches(metadata, logger)
            except Exception as exc:
                record["message"] = str(exc)
                raise

            upstream_commit = await self._resolve_upstream_commit(dfp.labels, logger)
            additional_tags = self._get_additional_tags(metadata, operator_nvr, upstream_commit, bundle_nvrs)
            for attempt in range(build_attempts):
                logger.info("Build attempt %s/%s", attempt + 1, build_attempts)
                pipelinerun_info, url = await self._start_build(
                    metadata=metadata,
                    build_repo=build_repo,
                    output_image=output_image,
                    arches=arches,
                    logger=logger,
                    git_auth_secret=git_auth_secret,
                )
                pipelinerun_name = pipelinerun_info.name
                await report.observe(pipelinerun_info, self._konflux_client, attempt=attempt + 1)
                record["task_id"] = pipelinerun_name
                record["task_url"] = url
                if not self.dry_run:
                    await self._update_konflux_db(
                        metadata, build_repo, pipelinerun_info, KonfluxBuildOutcome.PENDING, arches, logger=logger
                    )
                else:
                    logger.info("Dry run: Would have inserted build record in Konflux DB")

                logger.info("Waiting for PipelineRun %s to complete...", pipelinerun_name)
                pipelinerun_info = await self._konflux_client.wait_for_pipelinerun(
                    pipelinerun_name, namespace=self.konflux_namespace
                )
                logger.info("PipelineRun %s completed", pipelinerun_name)
                await report.observe(pipelinerun_info, self._konflux_client, attempt=attempt + 1)

                pipelinerun_dict = pipelinerun_info.to_dict()
                succeeded_condition = pipelinerun_info.find_condition('Succeeded')
                outcome = KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition(succeeded_condition)
                ec_pipeline_url = ''
                its_pipeline_runs = []

                if outcome is KonfluxBuildOutcome.SUCCESS and ec_policy:
                    if self.dry_run:
                        logger.info("Dry run: Would have verified FBC with Conforma policy %s", ec_policy)
                    else:
                        results = pipelinerun_dict.get('status', {}).get('results', [])
                        image_url = next((r['value'] for r in results if r['name'] == 'IMAGE_URL'), None)
                        image_digest = next((r['value'] for r in results if r['name'] == 'IMAGE_DIGEST'), None)
                        if not (image_url and image_digest):
                            raise ValueError(
                                f"FBC PipelineRun {pipelinerun_name} has no image URL or digest for Conforma"
                            )

                        ec_result = await self._konflux_client.verify_enterprise_contract(
                            namespace=self.konflux_namespace,
                            application_name=app_name,
                            component_name=component_name,
                            image_pullspec=f"{image_url.rsplit(':', 1)[0]}@{image_digest}",
                            source_url=build_repo.https_url,
                            commit_sha=build_repo.commit_hash,
                            ec_policy=ec_policy,
                            logger=logger,
                            on_check_update=report.check_callback('conforma'),
                        )
                        its_pipeline_runs.extend(ec_result.pipeline_runs)
                        ec_pipeline_url = ec_result.ec_pipeline_url
                        record["ec_pipeline_url"] = ec_pipeline_url
                        if ec_result.ec_failed:
                            outcome = KonfluxBuildOutcome.ITS_ERROR
                            record["outcome"] = str(outcome)
                elif outcome is KonfluxBuildOutcome.SUCCESS:
                    logger.info("Skipping FBC Conforma verification: no FBC policy configured for %s", self.product)

                published_pullspec = None
                if outcome is KonfluxBuildOutcome.SUCCESS:
                    if self.dry_run:
                        logger.info(
                            "Dry run: Would promote FBC to %s with tags %s", self.image_repo, [nvr, *additional_tags]
                        )
                    else:
                        results = pipelinerun_dict.get('status', {}).get('results', [])
                        image_url = next((r['value'] for r in results if r['name'] == 'IMAGE_URL'), None)
                        image_digest = next((r['value'] for r in results if r['name'] == 'IMAGE_DIGEST'), None)
                        if not (image_url and image_digest):
                            raise ValueError(
                                f"FBC PipelineRun {pipelinerun_name} has no image URL or digest for promotion"
                            )
                        source_pullspec = f"{image_url.rsplit(':', 1)[0]}@{image_digest}"
                        report_promotion = report.check_callback('release')
                        await report_promotion('Publish FBC', 'Running')
                        try:
                            await self._promote_image(source_pullspec, [nvr, *additional_tags])
                            published_pullspec = f"{self.image_repo}@{image_digest}"
                            await report_promotion('Publish FBC', 'Succeeded')
                        except Exception as exc:
                            logger.exception("Failed to promote FBC %s", nvr)
                            await report_promotion('Publish FBC', 'Failed', reason=str(exc))
                            outcome = KonfluxBuildOutcome.RELEASE_ERROR
                            record["outcome"] = str(outcome)
                            record["message"] = f"FBC promotion failed: {exc}"

                if self.dry_run:
                    logger.info("Dry run: Would have inserted build record in Konflux DB")
                else:
                    build_record = await self._update_konflux_db(
                        metadata,
                        build_repo,
                        pipelinerun_info,
                        outcome,
                        arches,
                        logger=logger,
                        ec_pipeline_url=ec_pipeline_url,
                        published_pullspec=published_pullspec,
                    )
                    await record_its_taskruns(its_pipeline_runs, build_record, logger)

                if outcome is not KonfluxBuildOutcome.SUCCESS:
                    error = KonfluxFbcBuildError(
                        f"Konflux FBC build for {metadata.distgit_key} failed with {outcome}"
                        + (f": {record['message']}" if outcome is KonfluxBuildOutcome.RELEASE_ERROR else ""),
                        pipelinerun_name,
                        pipelinerun_dict,
                    )
                    if outcome in (KonfluxBuildOutcome.ITS_ERROR, KonfluxBuildOutcome.RELEASE_ERROR):
                        break
                else:
                    error = None
                    metadata.build_status = True
                    record["message"] = "Success"
                    record["status"] = 0

                    break
            if error:
                record['message'] = str(error)
                raise error
        except Exception as exc:
            await report.failed(str(exc))
            raise
        finally:
            await report.finish_checks()
            if self._record_logger:
                self._record_logger.add_record("build_fbc_konflux", **record)
        return pipelinerun_name, pipelinerun_dict

    def _get_additional_tags(
        self,
        metadata: ImageMetadata,
        operator_nvr: Optional[str] = None,
        upstream_commit: Optional[str] = None,
        bundle_nvrs: Optional[str] = None,
    ) -> list[str]:
        """Generate consumer tags for promotion, independently of the build PipelineRun."""
        additional_tags = []
        group_name = metadata.runtime.group
        if metadata.runtime.assembly == "stream":
            delivery_repo_names = metadata.config.delivery.delivery_repo_names
            for delivery_repo in delivery_repo_names:
                delivery_repo_name = delivery_repo.split('/')[-1]
                if group_name.startswith("openshift-"):
                    product_name = "ocp"
                    version = group_name.removeprefix("openshift-")
                    additional_tags.append(f"{product_name}__{version}__{delivery_repo_name}")
                    # Add operator NVR tag for openshift- groups
                    if operator_nvr:
                        additional_tags.append(f"operator_nvr__{operator_nvr}")
                else:
                    # eg: oadp-1.5 / mta-1.2
                    if self.major_minor_override:
                        tag_with_version = (
                            f"{self.group}__v{'.'.join(map(str, self.major_minor_override))}__{delivery_repo_name}"
                        )
                        additional_tags.append(f"{tag_with_version}")
                        for commit in self._extract_git_commits_from_nvrs(bundle_nvrs):
                            additional_tags.append(f"{tag_with_version}__{commit}")
                        # Add operator NVR tag for non-openshift groups
                        if operator_nvr:
                            version_tag = f"v{'.'.join(map(str, self.major_minor_override))}"
                            additional_tags.append(f"{version_tag}__operator_nvr__{operator_nvr}")

        if upstream_commit:
            if self.major_minor_override:
                ocp_version = '.'.join(map(str, self.major_minor_override))
            elif group_name.startswith("openshift-"):
                ocp_version = group_name.removeprefix("openshift-")
            else:
                group_vars = metadata.runtime.group_config.get("vars", {})
                major, minor = group_vars.get("MAJOR"), group_vars.get("MINOR")
                if not str(major).isdigit() or not str(minor).isdigit():
                    raise ValueError("OCP target version is required for upstream SHA tags")
                ocp_version = f"{major}.{minor}"
            tag_prefix = (
                f"ocp__{ocp_version}" if group_name.startswith("openshift-") else f"{self.group}__v{ocp_version}"
            )

            # Both formats float to the latest rebuild of this upstream commit.
            # Generate them for every assembly, independently of stream-only tags.
            sha_tags = [
                f"{tag_prefix}__{repo.rsplit('/', 1)[-1]}__{upstream_commit[:7]}"
                for repo in metadata.config.delivery.delivery_repo_names
            ]
            sha_tags.append(f"sha-{upstream_commit}__v{ocp_version}")
            for tag in sha_tags:
                if len(tag) > 128:
                    raise ValueError(f"FBC upstream SHA tag exceeds the 128-character limit: {tag}")
                if tag not in additional_tags:
                    additional_tags.append(tag)

        return list(dict.fromkeys(additional_tags))

    @staticmethod
    def _registry_auth_scope(image_repo: str, auths: Dict[str, Any]) -> str:
        """Resolve the longest credential scope before creating a host alias."""
        matching_registry = ''
        for key, entry in auths.items():
            registry = key.split('://', 1)[-1].rstrip('/')
            host, separator, path = registry.partition('/')
            registry = f'{host.lower()}{separator}{path}'
            if (
                entry.get('auth')
                and (image_repo == registry or image_repo.startswith(f'{registry}/'))
                and len(registry) > len(matching_registry)
            ):
                matching_registry = registry
        return matching_registry or image_repo

    @retry(
        reraise=True, stop=stop_after_attempt(3), wait=wait_fixed(5), retry=retry_if_exception_type(ChildProcessError)
    )
    async def _promote_image(self, source_pullspec: str, tags: Sequence[str]):
        """Copy the verified image and its artifacts before publishing consumer tags."""
        source_repo, digest = source_pullspec.split('@', 1)
        if source_repo != self.image_repo:
            # ORAS preserves the index, platform manifests, and OCI referrers.
            cmd = [
                'oras',
                'copy',
                '--recursive',
                source_pullspec,
                f"{self.image_repo}:sha256-{digest.split(':', 1)[1]}",
            ]
            auth_file = os.environ.get('QUAY_AUTH_FILE')
            if auth_file:
                with open(auth_file, encoding='utf-8') as stream:
                    auths = json.load(stream).get('auths', {})
                source_registry = self._registry_auth_scope(source_repo, auths)
                destination_registry = self._registry_auth_scope(self.image_repo, auths)
                # ORAS resolves Docker credentials by hostname. Keep separate
                # configs so repositories on one host can use different robots.
                with (
                    RegistryConfig(
                        source_files=[auth_file], registries=[source_registry], collapse_to_host=True
                    ) as source_config,
                    RegistryConfig(
                        source_files=[auth_file], registries=[destination_registry], collapse_to_host=True
                    ) as destination_config,
                ):
                    cmd.extend(['--from-registry-config', source_config, '--to-registry-config', destination_config])
                    await exectools.cmd_assert_async(cmd, log_stdout=True)
            else:
                await exectools.cmd_assert_async(cmd, log_stdout=True)

            # Tekton Chains also publishes legacy cosign signature/attestation tags,
            # which are not OCI referrers. Copy these before exposing consumer tags.
            cmd = ['cosign', 'copy', '--force', '--only=sig,att,sbom', source_pullspec, f"{self.image_repo}@{digest}"]
            env = os.environ.copy()
            if auth_file:
                with RegistryConfig(
                    source_files=[auth_file],
                    registries=[source_registry, destination_registry],
                    output_dir=True,
                ) as docker_config:
                    config_path = Path(docker_config) / 'config.json'
                    with config_path.open(encoding='utf-8') as stream:
                        resolved_auths = json.load(stream)['auths']
                    # Cosign's keychain checks exact repositories before hosts.
                    # Materialize namespace/host credentials at each repository
                    # so a shared host cannot select the other robot's token.
                    config_path.write_text(
                        json.dumps(
                            {
                                'auths': {
                                    source_repo: resolved_auths[source_registry],
                                    self.image_repo: resolved_auths[destination_registry],
                                }
                            }
                        ),
                        encoding='utf-8',
                    )
                    env['DOCKER_CONFIG'] = docker_config
                    await exectools.cmd_assert_async(cmd, env=env, log_stdout=True)
            else:
                await exectools.cmd_assert_async(cmd, env=env, log_stdout=True)

        await artlib_util.sync_to_quay(source_pullspec, self.image_repo, tags=list(dict.fromkeys(tags)))

    async def _start_build(
        self,
        metadata: ImageMetadata,
        build_repo: BuildRepo,
        output_image: str,
        arches: Sequence[str],
        logger: logging.Logger,
        git_auth_secret: Optional[str] = None,
    ) -> Tuple[PipelineRunInfo, str]:
        """Start a build with Konflux."""
        if not build_repo.commit_hash:
            raise IOError("Bundle repository must have a commit to build. Did you rebase?")
        # Ensure the Application resource exists
        app_name, component_name = self._get_resource_names(metadata, output_image)
        logger.info(f"Using Konflux application: {app_name}")
        konflux_client = self._konflux_client
        await konflux_client.ensure_application(name=app_name, display_name=app_name)
        logger.info(f"Konflux application {app_name} created")
        # Ensure the Component resource exists
        logger.info(f"Creating Konflux component: {component_name}")
        dest_image_repo = output_image.split(":")[0]
        # For FBC builds, multiple OCP target versions share the same Component
        # name but use different revisions (branches). Using ensure_component
        # would try to replace the Component when the revision doesn't match,
        # triggering a 403 RBAC error ("cannot set an ownerRef on a resource
        # you can't delete"). Instead, reuse the existing Component as-is and
        # only create it when it doesn't exist yet.
        existing_component = await konflux_client.get_component(component_name, strict=False)
        if existing_component:
            logger.info(f"Konflux component {component_name} already exists; reusing")
        else:
            await konflux_client.ensure_component(
                name=component_name,
                application=app_name,
                component_name=component_name,
                image_repo=dest_image_repo,
                source_url=build_repo.https_url,
                revision=build_repo.branch,
            )
            logger.info(f"Konflux component {component_name} created")
        # Create a new pipeline run
        logger.info("Starting Konflux pipeline run...")

        group_skip_tasks = metadata.runtime.group_config.get("konflux", {}).get("skip_tasks", [])
        merged_skip_tasks = tuple(dict.fromkeys([*self.skip_tasks, *group_skip_tasks, "apply-tags"]))

        build_kwargs = dict(
            generate_name=f"{component_name}-",
            namespace=self.konflux_namespace,
            application_name=app_name,
            component_name=component_name,
            git_url=build_repo.https_url,
            commit_sha=build_repo.commit_hash,
            target_branch=build_repo.branch or build_repo.commit_hash,
            output_image=output_image,
            building_arches=arches,
            pipelinerun_template_url=self.pipelinerun_template_url,
            build_params=ImageBuildParams(
                skip_checks=self.skip_checks,
                skip_tasks=merged_skip_tasks,
                hermetic=True,
                fetch_tags=False,
                dockerfile="catalog.Dockerfile",
                build_priority=self.build_priority,
            ),
        )
        if git_auth_secret:
            build_kwargs["git_auth_secret"] = git_auth_secret
        pipelinerun_info = await konflux_client.start_pipeline_run_for_image_build(**build_kwargs)
        url = konflux_client.resource_url(pipelinerun_info.to_dict())
        logger.info(f"PipelineRun {pipelinerun_info.name} created: {url}")
        return pipelinerun_info, url

    async def _update_konflux_db(
        self,
        metadata: ImageMetadata,
        build_repo: BuildRepo,
        pipelinerun_info: PipelineRunInfo,
        outcome: KonfluxBuildOutcome,
        arches: Sequence[str],
        logger: Optional[logging.Logger] = None,
        ec_pipeline_url: str = '',
        published_pullspec: Optional[str] = None,
    ):
        logger = logger or self._logger.getChild(f"[{metadata.distgit_key}]")
        db = self._db
        if not db or db.record_cls != KonfluxFbcBuildRecord:
            logger.warning('Konflux DB connection is not initialized, not writing build record to the Konflux DB.')
            return
        try:
            rebase_repo_url = build_repo.https_url
            rebase_commit = build_repo.commit_hash

            df_path = build_repo.local_dir.joinpath("catalog.Dockerfile")
            dfp = DockerfileParser(str(df_path))

            name = dfp.labels.get('com.redhat.art.name')
            version = dfp.envs.get("__doozer_version")
            release = dfp.envs.get("__doozer_release")
            nvr = dfp.labels.get('com.redhat.art.nvr')
            assert name and version and release and nvr, (
                "Name, version, release, or NVR not found in the catalog.Dockerfile. Did you rebase?"
            )

            bundle_nvrs = dfp.envs.get("__doozer_bundle_nvrs", "").split(",")
            source_repo = dfp.labels.get('io.openshift.build.source-location')
            commitish = dfp.labels.get('io.openshift.build.commit.id')

            pipelinerun_name = pipelinerun_info.name
            pipelinerun_dict = pipelinerun_info.to_dict()
            build_pipeline_url = KonfluxClient.resource_url(pipelinerun_dict)
            build_component = pipelinerun_dict['metadata']['labels'].get('appstudio.openshift.io/component')

            build_record_params = {
                'name': name,
                'version': version,
                'release': release,
                'start_time': datetime.now(tz=timezone.utc),
                'end_time': None,
                'nvr': nvr,
                'group': metadata.runtime.group,
                'assembly': metadata.runtime.assembly,
                'source_repo': source_repo or "n/a",
                'commitish': commitish or "n/a",
                'rebase_repo_url': rebase_repo_url,
                'rebase_commitish': rebase_commit,
                'engine': Engine.KONFLUX,
                'outcome': str(outcome),
                'art_job_url': os.getenv('BUILD_URL', 'n/a'),
                'build_id': pipelinerun_name,
                'build_pipeline_url': build_pipeline_url,
                'pipeline_commit': 'n/a',  # TODO: populate this
                'build_priority': int(self.build_priority),
                'bundle_nvrs': bundle_nvrs,
                'arches': arches,
                'build_component': build_component,
                'build_variant': metadata.runtime.variant,
                'ec_pipeline_url': ec_pipeline_url,
            }

            match outcome:
                case KonfluxBuildOutcome.SUCCESS | KonfluxBuildOutcome.ITS_ERROR | KonfluxBuildOutcome.RELEASE_ERROR:
                    # results:
                    # - name: IMAGE_URL
                    #   value: quay.io/openshift-release-dev/ocp-v4.0-art-dev-test:ose-network-metrics-daemon-rhel9-v4.18.0-20241001.151532
                    # - name: IMAGE_DIGEST
                    #   value: sha256:49d65afba393950a93517f09385e1b441d1735e0071678edf6fc0fc1fe501807

                    results = pipelinerun_dict.get('status', {}).get('results', [])
                    image_pullspec = next((r['value'] for r in results if r['name'] == 'IMAGE_URL'), None)
                    image_digest = next((r['value'] for r in results if r['name'] == 'IMAGE_DIGEST'), None)

                    if not (image_pullspec and image_digest):
                        raise ValueError(
                            f"[{metadata.distgit_key}] Could not find expected results in konflux "
                            f"pipelinerun {pipelinerun_name}"
                        )

                    status = pipelinerun_dict.get('status', {})
                    start_time = status.get('startTime')
                    end_time = status.get('completionTime')

                    build_record_params.update(
                        {
                            'image_pullspec': published_pullspec
                            or f"{image_pullspec.rsplit(':', 1)[0]}@{image_digest}",
                            'start_time': datetime.strptime(start_time, '%Y-%m-%dT%H:%M:%SZ').replace(
                                tzinfo=timezone.utc
                            ),
                            'end_time': datetime.strptime(end_time, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc),
                            'image_tag': nvr if published_pullspec else image_pullspec.rsplit(':', 1)[-1],
                        }
                    )
            status = pipelinerun_dict.get('status', {})
            if status:
                start_time = status.get('startTime')
                if start_time:
                    build_record_params['start_time'] = datetime.strptime(start_time, '%Y-%m-%dT%H:%M:%SZ').replace(
                        tzinfo=timezone.utc
                    )
                completion_time = status.get('completionTime')
                if completion_time:
                    build_record_params['end_time'] = datetime.strptime(completion_time, '%Y-%m-%dT%H:%M:%SZ').replace(
                        tzinfo=timezone.utc
                    )

            build_record = KonfluxFbcBuildRecord(**build_record_params)
            db.add_build(build_record)
            logger.info('Konflux build %s info stored successfully with status %s', build_record.nvr, outcome)
            return build_record

        except Exception:
            logger.exception('Failed writing record to the konflux DB')
            raise
