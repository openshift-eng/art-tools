"""
RPM lockfile generator using rpm-lockfile-prototype.

Orchestrates lockfile generation by building rpms.in.yaml input configs
and delegating both Dockerfile package extraction and RPM resolution to
the upstream rpm-lockfile-prototype tool (v0.22.0+). Container image
interactions are delegated to ContainerImageHelper.
"""

import asyncio
import logging
import re
import shlex
from pathlib import Path
from tempfile import NamedTemporaryFile

import yaml
from artcommonlib import logutil
from artcommonlib.arch_util import BREW_ARCHES
from dockerfile_parse import DockerfileParser

from doozerlib.image import ImageMetadata
from doozerlib.lockfile_prototype.constants import (
    BASEARCH_VAR,
    DEFAULT_RPM_LOCKFILE_NAME,
    DIGEST_PREFIX,
    DOCKERFILE_NAME,
    MAX_REINSTALL_STRIP_RETRIES,
    MAX_RESOLUTION_RETRIES,
)
from doozerlib.lockfile_prototype.container_utils import ContainerImageHelper
from doozerlib.lockfile_prototype.dynamic_packages import (
    DynamicPackageResolver,
    DynamicPackageSet,
    discover_dynamic_package_script,
)
from doozerlib.lockfile_prototype.fallback import extract_generated_file_content, find_versionlocked_stages
from doozerlib.lockfile_prototype.installroot import parse_view, split_installroot_views
from doozerlib.lockfile_prototype.lockfile_merger import merge_lockfiles
from doozerlib.lockfile_prototype.models import (
    ArchSpecificPackage,
    LockfileData,
    ModuleEntry,
    PackageEntry,
    RepoEntry,
    RpmInventory,
    RpmsInConfig,
)
from doozerlib.lockfile_prototype.rendered_packages import resolve_rendered_packages
from doozerlib.lockfile_prototype.resolver import RpmResolver
from doozerlib.lockfile_prototype.utils import format_version_pin, pick_minimum_evr
from doozerlib.repos import Repos


def _is_local_rpm(token: str) -> bool:
    """
    Return True if token is a local RPM file path or glob that can't
    be resolved via lockfile repos (e.g. ``/path/*.rpm``, ``foo.rpm``).
    """
    if token.endswith(".rpm"):
        return True
    if "/" in token and "*" in token:
        return True
    return False


def _package_name(package: str | ArchSpecificPackage) -> str:
    """
    Return the package name from a plain or architecture-scoped package spec.

    Arg(s):
        package (str | ArchSpecificPackage): Package specification.
    Return Value(s):
        str: Plain package name.
    """
    return package if isinstance(package, str) else package.name


def _package_key(package: str | ArchSpecificPackage) -> tuple[str, tuple[tuple[str, str], ...]]:
    """
    Return a deduplication key that preserves architecture scope.

    Arg(s):
        package (str | ArchSpecificPackage): Package specification.
    Return Value(s):
        tuple[str, tuple[tuple[str, str], ...]]: Package name and normalized scope.
    """
    if isinstance(package, str):
        return package, ()
    return package.name, tuple(sorted(package.arches.items()))


_BARE_UPDATE_RE = re.compile(
    r"\b(?:microdnf|dnf|yum)\s+(?:-y\s+)?(?:update|upgrade)(?:\s+-y)?\s*(?:\\\n\s*&&\s*|&&\s*|;\s*|\n|(?=$))"
)

_INSTALL_CMD_RE = re.compile(
    r"\b(?:microdnf|dnf|yum)\s+(?:.*?\s+)?install\b(.*?)(?:&&|;|\n|$)",
    re.DOTALL,
)

_INSTALLROOT_ARG_RE = re.compile(r"--installroot(?:=\S+|\s+\S+)")

_PACKAGE_OPERATION_RE = re.compile(
    r"\b(?:install|groupinstall|update|upgrade|reinstall|remove|erase|distro-sync|module)\b"
)

_PKG_NAME_RE = re.compile(r"^[a-zA-Z][\w.+\-]*$")

_RPM_ARCHES = frozenset({"x86_64", "aarch64", "ppc64le", "s390x", "i686", "noarch", "src"})

_VAR_ASSIGN_RE = re.compile(r"""\b([A-Za-z_][A-Za-z0-9_]*)=(?:"([^"]*)"|'([^']*)')""")


def _resolve_run_variables(run_value: str) -> dict[str, set[str]]:
    """
    Scan a RUN instruction for ``VARNAME="value"`` assignments and build
    a map of variable names to accumulated package-name tokens.

    Accumulates all literal tokens from every assignment to each variable
    (union of all values) so conditional assignments like::

        PACKAGES="git gzip"
        if [...]; then PACKAGES="$PACKAGES extra-pkg"; fi

    produce ``{"PACKAGES": {"git", "gzip", "extra-pkg"}}``.

    Self-references (``$VARNAME`` within values) are ignored — only
    literal package-name tokens are extracted.

    Arg(s):
        run_value (str): The RUN instruction body text.
    Return Value(s):
        dict[str, set[str]]: Variable names to sets of package name tokens.
    """
    var_map: dict[str, set[str]] = {}
    for match in _VAR_ASSIGN_RE.finditer(run_value):
        var_name = match.group(1)
        value = match.group(2) if match.group(2) is not None else match.group(3)
        for token in value.split():
            token = token.strip()
            if token.startswith("$"):
                continue
            if _PKG_NAME_RE.match(token):
                var_map.setdefault(var_name, set()).add(token)
    return var_map


def _extract_install_packages(entries: list[dict], stage_num: int) -> set[str]:
    """
    Extract package names from yum/dnf/microdnf install commands in a
    specific Dockerfile stage. This is a lightweight extraction used
    only to detect overlap with base image packages — the canonical
    extraction is done by the upstream tool's packagesFromContainerfile.

    Architecture qualifiers (e.g. glibc.x86_64) are stripped so the
    result matches the plain names returned by rpm -qa --qf %{NAME}.

    Arg(s):
        entries (list[dict]): DockerfileParser structure entries.
        stage_num (int): 0-indexed stage number.
    Return Value(s):
        set[str]: Package names found in install commands.
    """
    packages: set[str] = set()
    current_stage = -1
    for entry in entries:
        if entry["instruction"] == "FROM":
            current_stage += 1
        elif entry["instruction"] == "RUN" and current_stage == stage_num:
            var_map = _resolve_run_variables(entry["value"])
            for m in _INSTALL_CMD_RE.finditer(entry["value"]):
                for token in m.group(1).split():
                    token = token.strip().rstrip("\\")
                    if token.startswith("-"):
                        continue
                    if token.startswith("$"):
                        var_name = token[1:]
                        if var_name.startswith("{") and var_name.endswith("}"):
                            var_name = var_name[1:-1]
                        for pkg in var_map.get(var_name, set()):
                            if "." in pkg:
                                name, _, suffix = pkg.rpartition(".")
                                if suffix in _RPM_ARCHES:
                                    pkg = name
                            packages.add(pkg)
                        continue
                    if _PKG_NAME_RE.match(token):
                        if "." in token:
                            name, _, suffix = token.rpartition(".")
                            if suffix in _RPM_ARCHES:
                                token = name
                        packages.add(token)
    return packages


def _detect_stages_with_bare_updates(entries: list[dict]) -> set[int]:
    """
    Detect stages containing bare dnf/yum/microdnf update/upgrade
    commands (no named packages). These need explicit upgrade target
    resolution because packagesFromContainerfile does not extract
    packages from bare update commands.

    Arg(s):
        entries (list[dict]): DockerfileParser structure entries.
    Return Value(s):
        set[int]: Stage numbers (0-indexed) with bare update commands.
    """
    stages: set[int] = set()
    stage_idx = -1
    for entry in entries:
        if entry["instruction"] == "FROM":
            stage_idx += 1
        elif entry["instruction"] == "RUN" and stage_idx >= 0:
            if _BARE_UPDATE_RE.search(entry["value"]):
                stages.add(stage_idx)
    return stages


def _detect_stages_with_installroot_only(entries: list[dict]) -> set[int]:
    """
    Detect stages whose package install commands all target an alternate root.

    These stages do not install packages into the stage base image, so their
    package resolution should use a bare rpmdb. A stage containing both
    installroot and normal installs remains image-backed.

    Arg(s):
        entries (list[dict]): DockerfileParser structure entries.
    Return Value(s):
        set[int]: Stage numbers (0-indexed) with installroot-only installs.
    """
    stage_modes: dict[int, set[str]] = {}
    stage_idx = -1
    for entry in entries:
        if entry["instruction"] == "FROM":
            stage_idx += 1
        elif entry["instruction"] == "RUN" and stage_idx >= 0:
            run_value = entry["value"].replace("\\\n", " ")
            for command in re.split(r"\|\||&&|;|\n", run_value):
                has_package_manager = re.search(r"\b(?:microdnf|dnf|yum)\b", command)
                if has_package_manager and _PACKAGE_OPERATION_RE.search(command):
                    mode = "installroot" if _INSTALLROOT_ARG_RE.search(command) else "normal"
                    stage_modes.setdefault(stage_idx, set()).add(mode)

    return {stage for stage, modes in stage_modes.items() if modes == {"installroot"}}


def build_rpms_in_yaml(
    repos: list[RepoEntry],
    arches: list[str],
    packages: list[str],
    arch_specific_packages: dict[str, list[str]] | None = None,
    reinstall_packages: list[str] | None = None,
    upgrade_packages: list[str | ArchSpecificPackage] | None = None,
    module_enable: list[str] | None = None,
    exclude_packages: list[str] | None = None,
    context: dict[str, bool | str] | None = None,
) -> RpmsInConfig:
    """
    Build the rpms.in.yaml config for rpm-lockfile-prototype.

    Arg(s):
        repos (list[RepoEntry]): Repository entries.
        arches (list[str]): Target architectures.
        packages (list[str]): Extra package names beyond what the tool
            extracts from the Containerfile (e.g., $(cat ...) resolved
            packages, builddep packages).
        arch_specific_packages (dict[str, list[str]] | None): Per-arch packages.
        reinstall_packages (list[str] | None): Installed packages to reinstall
            from repos (ensures they appear in the lockfile).
        upgrade_packages (list[str | ArchSpecificPackage] | None): Packages to upgrade.
        module_enable (list[str] | None): Module streams to enable
            (e.g., ["nodejs:18", "python36:3.6"]).
        exclude_packages (list[str] | None): Packages to exclude from
            resolution (e.g., OKD-only packages extracted from Containerfile
            that are absent from RHEL repos).
        context (dict[str, bool | str] | None): Resolution context override,
            such as {"bare": True} for an empty target root.
    Return Value(s):
        RpmsInConfig: Config ready for YAML serialization.
    """
    packages = [p for p in packages if not _is_local_rpm(p)]
    if arch_specific_packages:
        arch_specific_packages = {
            arch: [p for p in pkgs if not _is_local_rpm(p)] for arch, pkgs in arch_specific_packages.items()
        }
    if reinstall_packages:
        reinstall_packages = [p for p in reinstall_packages if not _is_local_rpm(p)]
    if upgrade_packages:
        upgrade_packages = [p for p in upgrade_packages if not _is_local_rpm(_package_name(p))]

    package_entries: list[str | ArchSpecificPackage] = list(packages)
    if arch_specific_packages:
        for arch, arch_pkgs in arch_specific_packages.items():
            for pkg in arch_pkgs:
                if pkg not in packages:
                    package_entries.append(ArchSpecificPackage(name=pkg, arches={"only": arch}))

    return RpmsInConfig(
        arches=arches,
        contentOrigin={"repos": repos},
        context=context,
        packages=package_entries,
        reinstallPackages=list(reinstall_packages) if reinstall_packages else [],
        upgradePackages=list(upgrade_packages) if upgrade_packages else [],
        moduleEnable=list(module_enable) if module_enable else [],
        excludePackages=list(exclude_packages) if exclude_packages else [],
    )


class RpmLockfilePrototypeGenerator:
    """
    Orchestrates RPM lockfile generation using rpm-lockfile-prototype.

    Composes ContainerImageHelper for image operations and RpmResolver
    for DNF resolution.
    """

    def __init__(
        self,
        repos: Repos,
        working_dir: Path,
        logger: logging.Logger | None = None,
        container_helper: ContainerImageHelper | None = None,
        resolver: RpmResolver | None = None,
        digest_cache: dict[str, str] | None = None,
    ):
        self.repos = repos
        self.downstream_parents: list[str] = []
        self.fallback_installed: dict[int, list[str]] = {}
        self.parent_source_dirs: dict[int, Path] = {}
        self.parent_inherited_rpms: dict[int, RpmInventory] = {}
        self.inherited_rpms: RpmInventory = {}
        self.logger = logger or logutil.get_logger(__name__)
        self.upgrades_dropped = False
        self._rpmdb_package_cache: dict[tuple[str, str], set[str] | None] = {}
        self._container = container_helper or ContainerImageHelper(logger=self.logger, digest_cache=digest_cache)
        self._resolver = resolver or RpmResolver(working_dir=working_dir, logger=self.logger)

    async def generate_lockfile(
        self,
        image_meta: ImageMetadata,
        dest_dir: Path,
        filename: str = DEFAULT_RPM_LOCKFILE_NAME,
        downstream_parents: list[str] | None = None,
        fallback_installed: dict[int, list[str]] | None = None,
        parent_source_dirs: dict[int, Path] | None = None,
        parent_inherited_rpms: dict[int, RpmInventory] | None = None,
    ) -> None:
        """
        Generate an RPM lockfile using rpm-lockfile-prototype.

        Package extraction from Dockerfile RUN commands is delegated to
        the upstream tool via the containerfile context in rpms.in.yaml.
        Extra packages (from $(cat ...) resolution, builddep, etc.) are
        passed in the packages field.

        Arg(s):
            image_meta (ImageMetadata): Image metadata with repo/arch config.
            dest_dir (Path): Directory containing the Dockerfile and where
                the lockfile will be written.
            filename (str): Output lockfile name.
            downstream_parents (list[str] | None): Per-stage base image pullspecs.
            fallback_installed (dict[int, list[str]] | None): Per-stage fallback
                package lists from parent lockfiles, used for conflict detection
                when base images are unreachable.
            parent_source_dirs (dict[int, Path] | None): Per-stage parent build
                directories for reading files when base images are unreachable.
            parent_inherited_rpms (dict[int, RpmInventory] | None): Per-stage RPM
                versions preserved by parents rebased in the same run.
        """
        self.inherited_rpms = {}
        self.parent_inherited_rpms = parent_inherited_rpms or {}
        if downstream_parents is not None:
            self.downstream_parents = downstream_parents
        if fallback_installed is not None:
            self.fallback_installed = fallback_installed
        if parent_source_dirs is not None:
            self.parent_source_dirs = parent_source_dirs
        if not image_meta.is_lockfile_generation_enabled():
            self.logger.debug(f"Lockfile generation disabled for {image_meta.distgit_key}")
            return
        enabled_repos = image_meta.get_enabled_repos()
        if not enabled_repos:
            self.logger.info(f"No enabled repos for {image_meta.distgit_key}, skipping")
            return
        dockerfile_path = dest_dir / DOCKERFILE_NAME
        if not dockerfile_path.exists():
            self.logger.warning(f"{image_meta.distgit_key}: no Dockerfile found, skipping")
            return

        arches = image_meta.get_arches()
        repo_list = self._build_repo_list(enabled_repos, arches)

        entries = DockerfileParser(str(dockerfile_path)).structure
        no_rpms_stages: set[int] = set()
        builders = image_meta.config.get('from', {}).get('builder', [])
        if isinstance(builders, list):
            for i, builder_entry in enumerate(builders):
                if isinstance(builder_entry, dict) and builder_entry.get('no_rpms', False):
                    no_rpms_stages.add(i)
        cat_packages, dynamic_packages = await self._collect_package_inputs(
            dockerfile_path, entries, repo_list, arches, no_rpms_stages
        )

        # Count stages and track which ones have RUN commands.
        # Stages without RUN (and no $(cat ...) extra packages) can't
        # install RPMs, so we skip them to avoid unnecessary subprocess
        # invocations of rpm-lockfile-prototype.
        total_stages = 0
        stages_with_runs: set[int] = set()
        stage_idx = -1
        for entry in entries:
            if entry["instruction"] == "FROM":
                stage_idx += 1
                total_stages += 1
            elif entry["instruction"] == "RUN" and stage_idx >= 0:
                stages_with_runs.add(stage_idx)

        stages_with_bare_updates = _detect_stages_with_bare_updates(entries)

        out_file_path = dest_dir / filename
        if total_stages == 0:
            self._write_lockfile(None, out_file_path, image_meta.distgit_key)
            return

        stage_lockfiles = await self._resolve_all_stages(
            total_stages,
            cat_packages,
            dynamic_packages,
            stages_with_runs,
            stages_with_bare_updates,
            repo_list,
            arches,
            image_meta.distgit_key,
            dockerfile_path,
            entries,
            no_rpms_stages=no_rpms_stages,
        )
        lockfile = self._assemble_lockfile(stage_lockfiles, image_meta)
        self._write_lockfile(lockfile, out_file_path, image_meta.distgit_key)

    async def _collect_package_inputs(
        self,
        dockerfile_path: Path,
        entries: list[dict],
        repo_list: list[RepoEntry],
        arches: list[str],
        no_rpms_stages: set[int],
    ) -> tuple[dict[int, list[str]], dict[int, DynamicPackageSet]]:
        """
        Discover extra packages using the same root-specific extraction view.
        """
        cat_packages = await self._resolve_cat_packages(entries, self.downstream_parents)
        rendered_packages = await resolve_rendered_packages(
            dockerfile_path.parent,
            entries,
            self.downstream_parents,
            self._container,
            repo_list,
            self.logger,
            arches,
            no_rpms_stages,
        )
        dynamic_packages: dict[int, DynamicPackageSet] = {}
        detected_script = discover_dynamic_package_script(dockerfile_path.parent, entries)
        if detected_script:
            dynamic_packages = await DynamicPackageResolver(
                container=self._container,
                downstream_parents=self.downstream_parents,
                parent_source_dirs=self.parent_source_dirs,
                logger=self.logger,
            ).resolve(
                detected_script,
                dockerfile_path.parent,
                arches,
                entries,
                repo_list,
            )
        for stage, rendered in rendered_packages.items():
            dynamic = dynamic_packages.setdefault(stage, DynamicPackageSet(common=[], arch_specific={}))
            dynamic.common.extend(rendered.common)
            for arch, packages in rendered.arch_specific.items():
                dynamic.arch_specific.setdefault(arch, []).extend(packages)

        return cat_packages, dynamic_packages

    async def _resolve_cat_packages(
        self,
        entries: list[dict],
        downstream_parents: list[str],
    ) -> dict[int, list[str]]:
        """
        Find $(cat /filepath) patterns in Dockerfile install commands and
        resolve them by reading file contents from base images via podman.

        Arg(s):
            entries (list[dict]): DockerfileParser structure entries.
            downstream_parents (list[str]): Per-stage base image pullspecs.
        Return Value(s):
            dict[int, list[str]]: Stage number to extra package names.
        """
        cat_pattern = re.compile(r"\$\(\s*cat\s+(/\S+)\s*\)")

        stage_runs: list[list[str]] = []
        current_runs: list[str] = []
        seen_from = False

        for entry in entries:
            if entry["instruction"] == "FROM":
                if seen_from:
                    stage_runs.append(current_runs)
                seen_from = True
                current_runs = []
            elif entry["instruction"] == "RUN" and seen_from:
                current_runs.append(entry["value"])
        if seen_from:
            stage_runs.append(current_runs)

        extra_packages: dict[int, list[str]] = {}

        for stage_num, runs in enumerate(stage_runs):
            image_pullspec = downstream_parents[stage_num] if stage_num < len(downstream_parents) else None
            if not image_pullspec or "/" not in image_pullspec:
                continue

            cat_files: set[str] = set()
            for run_body in runs:
                for match in cat_pattern.finditer(run_body):
                    cat_files.add(match.group(1))

            if not cat_files:
                continue

            stage_pkgs: list[str] = []
            for filepath in cat_files:
                content = await self._container.read_file_from_image(image_pullspec, filepath)
                if not content and stage_num in self.parent_source_dirs:
                    content = self._read_file_from_parent_source(self.parent_source_dirs[stage_num], filepath)
                if not content:
                    continue
                self.logger.debug(f"Resolved $(cat {filepath}) from base image: {content.strip()}")
                try:
                    tokens = shlex.split(content.strip())
                except ValueError:
                    tokens = content.strip().split()
                for token in tokens:
                    token = token.strip()
                    if token and not token.startswith("-") and re.match(r"^[\w][\w.\-]*$", token):
                        stage_pkgs.append(token)

            if stage_pkgs:
                extra_packages[stage_num] = sorted(set(stage_pkgs))

        return extra_packages

    def _read_file_from_parent_source(self, parent_dir: Path, container_path: str) -> str:
        """
        Try to read a container file from a parent's build directory.

        Arg(s):
            parent_dir (Path): Parent image's build directory.
            container_path (str): Absolute path inside the container.
        Return Value(s):
            str: File content, or an empty string if not found.
        """
        local_file = parent_dir / container_path.lstrip("/")
        if local_file.is_file():
            self.logger.info(f"Resolved {container_path} from parent source dir: {local_file}")
            return local_file.read_text()

        content = extract_generated_file_content(parent_dir, container_path)
        if content:
            self.logger.info(f"Resolved {container_path} from parent Dockerfile RUN command")
        return content

    async def _resolve_all_stages(
        self,
        total_stages: int,
        cat_packages: dict[int, list[str]],
        dynamic_packages: dict[int, DynamicPackageSet],
        stages_with_runs: set[int],
        stages_with_bare_updates: set[int],
        repo_list: list[RepoEntry],
        arches: list[str],
        distgit_key: str,
        dockerfile_path: Path,
        entries: list[dict],
        no_rpms_stages: set[int] | None = None,
    ) -> list[LockfileData]:
        """
        Resolve installation roots independently and merge their lockfiles.

        Keep each temporary Containerfile beside the source Dockerfile so
        upstream COPY/script/package-file discovery uses the original context.
        """
        views = split_installroot_views(entries, no_rpms_stages)
        if not views:
            return await self._resolve_stage_view(
                total_stages,
                cat_packages,
                dynamic_packages,
                stages_with_runs,
                stages_with_bare_updates,
                repo_list,
                arches,
                distgit_key,
                dockerfile_path,
                entries,
                no_rpms_stages,
                bare_stages=set(),
            )

        lockfiles: list[LockfileData] = []
        alternate_stages = set().union(*(view.stages for root, view in views.items() if root != "/"))
        inherited: RpmInventory = {}
        for root, view in views.items():
            skipped = set(no_rpms_stages or ())
            inventory_only = alternate_stages - view.stages if root == "/" else set()
            if root != "/":
                skipped.update(set(range(total_stages)) - view.stages)
            view_entries = parse_view(view)
            with NamedTemporaryFile(mode="w", suffix=".Dockerfile", dir=dockerfile_path.parent) as file:
                file.write(view.content)
                file.flush()
                path = Path(file.name)
                view_cat, view_dynamic = await self._collect_package_inputs(
                    path, view_entries, repo_list, arches, skipped | inventory_only
                )
                self.logger.info("%s: resolving RPM operations for root %s", distgit_key, root)
                lockfiles.extend(
                    await self._resolve_stage_view(
                        total_stages,
                        view_cat,
                        view_dynamic,
                        stages_with_runs,
                        _detect_stages_with_bare_updates(view_entries),
                        repo_list,
                        arches,
                        distgit_key,
                        path,
                        view_entries,
                        skipped,
                        bare_stages=view.stages if root != "/" else set(),
                        inventory_only_stages=inventory_only,
                    )
                )
                if root == "/":
                    inherited = self.inherited_rpms
        self.inherited_rpms = inherited
        return lockfiles

    async def _resolve_stage_view(
        self,
        total_stages: int,
        cat_packages: dict[int, list[str]],
        dynamic_packages: dict[int, DynamicPackageSet],
        stages_with_runs: set[int],
        stages_with_bare_updates: set[int],
        repo_list: list[RepoEntry],
        arches: list[str],
        distgit_key: str,
        dockerfile_path: Path,
        entries: list[dict],
        no_rpms_stages: set[int] | None = None,
        bare_stages: set[int] | None = None,
        inventory_only_stages: set[int] | None = None,
    ) -> list[LockfileData]:
        """
        Resolve RPM packages for each Dockerfile stage.

        Package extraction from RUN commands (including builddep) is
        handled by the upstream tool via containerfile context. Extra
        packages ($(cat ...) resolution) are passed in the packages field.

        Stages with bare dnf/yum update commands get base image packages
        as upgrade targets so the lockfile includes the updated RPMs.

        Stages without RUN commands (and no $(cat ...) extra packages)
        are skipped — they can't install RPMs. The final stage is always
        processed because it may need base image reinstall packages.
        """
        stage_lockfiles: list[LockfileData] = []
        final_stage_num = total_stages - 1
        versionlocked, unchanged_references = find_versionlocked_stages(dockerfile_path.parent, entries)
        preserved_stages: dict[int, RpmInventory] = {}
        stages_with_installroot_only = (
            _detect_stages_with_installroot_only(entries) if bare_stages is None else bare_stages
        )
        if no_rpms_stages is None:
            no_rpms_stages = set()

        for stage_num in range(total_stages):
            if stage_num in unchanged_references:
                base_stage = unchanged_references[stage_num]
                preserved_stages[stage_num] = preserved_stages.get(base_stage, {})
            if stage_num in no_rpms_stages:
                self.logger.info(f"{distgit_key}: stage {stage_num}: no_rpms=true in config, skipping RPM resolution")
                continue

            if stage_num in (inventory_only_stages or ()):
                if stage_num in versionlocked:
                    image_pullspec = await self._determine_stage_pullspec(stage_num, distgit_key)
                    preserved_stages[stage_num] = await self._preserved_stage_inventory(
                        stage_num, image_pullspec, arches, distgit_key
                    )
                continue

            if stage_num != final_stage_num:
                if (
                    stage_num not in stages_with_runs
                    and stage_num not in cat_packages
                    and stage_num not in dynamic_packages
                ):
                    self.logger.debug(f"{distgit_key}: stage {stage_num}: no RUN commands, skipping")
                    continue

            image_pullspec = await self._determine_stage_pullspec(stage_num, distgit_key)
            bare_context = stage_num in stages_with_installroot_only

            if stage_num != final_stage_num and not bare_context:
                if self._has_rhel_version_mismatch(stage_num, repo_list, distgit_key):
                    continue

            extra_packages: list[str] = list(cat_packages.get(stage_num, []))
            dynamic_package_set = dynamic_packages.get(stage_num)

            if bare_context:
                self.logger.info(
                    f"{distgit_key}: stage {stage_num}: installroot-only stage, resolving with bare context"
                )

            dockerfile_install_pkgs = _extract_install_packages(entries, stage_num)
            dynamic_arch_specific_packages = dynamic_package_set.arch_specific if dynamic_package_set else None
            if dynamic_package_set:
                extra_packages.extend(dynamic_package_set.common)

            reinstall_pkgs: list[str] | None = None
            upgrade_pkgs: list[str | ArchSpecificPackage] | None = None
            preserved: RpmInventory = {}
            if stage_num in versionlocked and not bare_context:
                preserved = await self._preserved_stage_inventory(stage_num, image_pullspec, arches, distgit_key)
                preserved_stages[stage_num] = preserved
            if stage_num == final_stage_num and not bare_context:
                if image_pullspec and stage_num not in versionlocked:
                    base_pkgs = await self._get_base_image_packages(stage_num, image_pullspec, distgit_key, arches)
                    if base_pkgs:
                        # Use upgrade semantics for base image packages so repos
                        # can provide newer versions. reinstallPackages pins to the
                        # installed EVR and overrides DNF's upgrade intent for the
                        # same package — e.g. python3-setuptools 53.0.0 from e4s
                        # would silently win over 67.6.1 in the ironic plashet even
                        # when the Containerfile explicitly installs a newer version.
                        upgrade_pkgs = list(base_pkgs)
                        self.logger.info(
                            f"{distgit_key}: stage {stage_num}: {len(upgrade_pkgs)} base image "
                            "packages added as upgrade targets into lockfile"
                        )
                elif not image_pullspec:
                    base_pkgs = await self._get_base_image_packages(stage_num, None, distgit_key, arches)
                    if base_pkgs:
                        extra = [p for p in base_pkgs if p not in extra_packages]
                        if extra:
                            extra_packages = extra_packages + extra

            if stage_num in stages_with_bare_updates and not bare_context and stage_num not in versionlocked:
                if not image_pullspec:
                    # Check fallback data before dropping upgrades
                    bare_update_base = await self._get_base_image_packages(stage_num, None, distgit_key, arches)
                    if bare_update_base:
                        extra = [p for p in bare_update_base if p not in extra_packages]
                        extra_packages.extend(extra)
                    else:
                        # No base image to query (stage alias) — can't determine
                        # upgrade targets, so mark dropped to strip the bare update
                        self.upgrades_dropped = True
                        self.logger.info(
                            f"{distgit_key}: stage {stage_num}: bare update detected but no "
                            "base image or fallback package data available, marking upgrades as dropped"
                        )
                elif stage_num != final_stage_num and not upgrade_pkgs:
                    # Final stage already populated upgrade_pkgs from base image;
                    # only query again for non-final stages with bare updates.
                    bare_update_base = await self._get_base_image_packages(
                        stage_num, image_pullspec, distgit_key, arches
                    )
                    if bare_update_base:
                        upgrade_pkgs = list(bare_update_base)
                if upgrade_pkgs and stage_num in stages_with_bare_updates:
                    self.logger.info(
                        f"{distgit_key}: stage {stage_num}: {len(upgrade_pkgs)} base image "
                        "packages added as upgrade targets for bare update"
                    )

            result = await self._resolve_with_reconciliation(
                repo_list,
                arches,
                extra_packages,
                None if bare_context else image_pullspec,
                distgit_key,
                stage_num,
                reinstall_packages=reinstall_pkgs,
                containerfile_path=str(dockerfile_path),
                upgrade_packages=upgrade_pkgs,
                containerfile_install_packages=dockerfile_install_pkgs,
                bare_context=bare_context,
                arch_specific_packages=dynamic_arch_specific_packages,
                preserved_inventory=preserved,
            )
            before_pins = result

            # Pass 2: pin Dockerfile packages that overlap with the base
            # image. These are "already installed" so neither install nor
            # upgrade captures them, but cachi2 needs them in the lockfile.
            # Runs for every image-backed stage, not just final/bare-update.
            if image_pullspec and not bare_context:
                if dockerfile_install_pkgs or dynamic_package_set:
                    if preserved:
                        stage_base_pkgs = [
                            ArchSpecificPackage(name=name, arches={"only": arch})
                            for arch, packages in preserved.items()
                            for name in packages
                        ]
                    elif upgrade_pkgs:
                        stage_base_pkgs = upgrade_pkgs
                    else:
                        stage_base_pkgs = await self._get_base_image_packages(
                            stage_num, image_pullspec, distgit_key, arches
                        )
                    for arch in arches:
                        base_pkg_set = {
                            _package_name(package)
                            for package in stage_base_pkgs
                            if isinstance(package, str) or package.arches.get("only") == arch
                        }
                        specs = list(dynamic_package_set.common) if dynamic_package_set else []
                        if dynamic_package_set:
                            specs.extend(dynamic_package_set.arch_specific.get(arch, []))
                        names = {re.split(r"\s*(?:>=|<=|==|=|>|<)\s*", spec, maxsplit=1)[0] for spec in specs}
                        pin_candidates = sorted(
                            (dockerfile_install_pkgs | names) & base_pkg_set
                            | {name for name in names if name.startswith("/") and not _is_local_rpm(name)}
                        )
                        if pin_candidates:
                            result = await self._pin_missing_dockerfile_packages(
                                result, pin_candidates, repo_list, [arch], image_pullspec, distgit_key, stage_num
                            )
                    if result and result is not before_pins and (preserved or len(arches) > 1):
                        await self._validate_inherited_pins(
                            result, image_pullspec, arches, distgit_key, stage_num, preserved
                        )

            if result:
                stage_lockfiles.append(result)

        self.inherited_rpms = preserved_stages.get(final_stage_num, {})
        return stage_lockfiles

    async def _preserved_stage_inventory(
        self,
        stage_num: int,
        image_pullspec: str | None,
        arches: list[str],
        distgit_key: str,
    ) -> RpmInventory:
        """
        Retain a protected normal-root inventory even without RPM operations.
        """
        if image_pullspec:
            preserved = await self._resolver.get_installed_evrs(
                ContainerImageHelper._proxy_pullspec(image_pullspec), arches
            )
        else:
            preserved = self.parent_inherited_rpms.get(stage_num, {})
        if preserved.keys() >= set(arches):
            return {arch: preserved[arch] for arch in arches}
        if preserved or image_pullspec:
            raise RuntimeError(f"{distgit_key}: stage {stage_num}: incomplete versionlocked RPM inventory")
        return {}

    async def _get_base_image_packages(
        self,
        stage_num: int,
        image_pullspec: str | None,
        distgit_key: str,
        arches: list[str],
    ) -> list[str | ArchSpecificPackage]:
        """
        Get installed package names from the base image for upgrade targets
        and conflict detection. Queries every target architecture and falls
        back to parent lockfile data if the image is unreachable.

        Arg(s):
            stage_num (int): Dockerfile stage number.
            image_pullspec (str | None): Base image pullspec (None = bare mode).
            distgit_key (str): Image identifier for logging.
            arches (list[str]): Brew architectures to query.
        Return Value(s):
            list[str | ArchSpecificPackage]: Package names or architecture-scoped package specifications.
        """
        if image_pullspec:
            packages_by_arch = await asyncio.gather(
                *(self._container.get_installed_packages(image_pullspec, arch) for arch in arches)
            )
            scoped_packages = [
                ArchSpecificPackage(name=package, arches={"only": arch})
                for arch, packages in zip(arches, packages_by_arch)
                for package in packages
            ]
            empty_arches = [arch for arch, packages in zip(arches, packages_by_arch) if not packages]
            if empty_arches:
                self.logger.warning(
                    f"{distgit_key}: stage {stage_num}: no installed package data for architectures: {empty_arches}"
                )
            if scoped_packages:
                return scoped_packages
        if stage_num in self.fallback_installed:
            self.logger.info(
                f"{distgit_key}: stage {stage_num}: using parent lockfile data "
                f"({len(self.fallback_installed[stage_num])} packages) for conflict detection"
            )
            return self.fallback_installed[stage_num]
        return []

    async def _determine_stage_pullspec(self, stage_num: int, distgit_key: str) -> str | None:
        """
        Determine the base image pullspec for a stage. Stage aliases
        (no "/") resolve to bare mode. Tags are resolved to digests.
        Falls back to bare mode when the image is unreachable.
        """
        image_pullspec = self.downstream_parents[stage_num] if stage_num < len(self.downstream_parents) else None
        if image_pullspec and "/" not in image_pullspec:
            image_pullspec = None
        if image_pullspec:
            # If parent was rebased in the same run, its source directory is
            # available locally and fallback_installed holds the package data.
            # Skip the registry pull — the pinned digest may be x86-only and
            # rpm-lockfile-prototype would fail for other architectures.
            if stage_num in self.parent_source_dirs:
                self.logger.info(
                    f"{distgit_key}: stage {stage_num}: parent rebased in same run, "
                    "resolving in bare mode to avoid stale parent digest"
                )
                return None
            resolved = await self._container.resolve_to_digest(image_pullspec)
            if resolved == image_pullspec and DIGEST_PREFIX not in image_pullspec:
                self.logger.warning(
                    f"{distgit_key}: stage {stage_num}: base image {image_pullspec} not reachable, "
                    "resolving in bare mode (lockfile will include all packages)"
                )
                image_pullspec = None
            else:
                image_pullspec = resolved
        return image_pullspec

    @staticmethod
    def _extract_rhel_version_from_pullspec(pullspec: str) -> int | None:
        """
        Extract RHEL major version from an image pullspec tag.

        Handles two tag formats:
        - rhel-8-golang-..., ubi-9-minimal, etc.
        - NVR-style: openshift-golang-builder-container-v1.25.9-...el8

        Arg(s):
            pullspec (str): Image pullspec with tag or digest.
        Return Value(s):
            int | None: RHEL major version (e.g. 8, 9), or None if
                not detectable.
        """
        # Search the full path (before digest) so image names like ubi9/ubi or
        # rhel8/buildah are matched even when the tag is generic (e.g. "latest")
        # or absent entirely.
        path = pullspec.split("@", 1)[0]
        m = re.search(r"(?:rhel|ubi|centos|scos)-?(\d+)", path)
        if m:
            return int(m.group(1))
        # Fallback: NVR-style tags embed the version as .el8 / .el9.
        # Guard here (not at the top) so bare paths without a tag still get
        # the path-based match above.
        image_ref = path.rsplit("/", 1)[-1]
        if ":" not in image_ref:
            return None
        tag = image_ref.rsplit(":", 1)[-1]
        m = re.search(r"\.el(\d+)", tag)
        if m:
            return int(m.group(1))
        return None

    @staticmethod
    def _extract_rhel_version_from_repos(repo_list: list[RepoEntry]) -> int | None:
        """
        Extract RHEL major version from repo content set IDs.

        Arg(s):
            repo_list (list[RepoEntry]): Repository entries with repoid
                fields like "rhel-9-for-x86_64-baseos-e4s-rpms__9_DOT_6".
        Return Value(s):
            int | None: RHEL major version, or None if not detectable.
        """
        for repo in repo_list:
            m = re.search(r"rhel-(\d+)", repo.repoid)
            if m:
                return int(m.group(1))
        return None

    def _has_rhel_version_mismatch(self, stage_num: int, repo_list: list[RepoEntry], distgit_key: str) -> bool:
        """
        Check whether a builder stage's RHEL version differs from the
        repos' RHEL version. Returns False when either version cannot
        be determined (fail-open).

        Arg(s):
            stage_num (int): Dockerfile stage number.
            repo_list (list[RepoEntry]): Repository entries.
            distgit_key (str): Image identifier for logging.
        Return Value(s):
            bool: True if a RHEL version mismatch is detected.
        """
        if stage_num >= len(self.downstream_parents):
            return False
        pullspec = self.downstream_parents[stage_num]
        if not pullspec or "/" not in pullspec:
            return False
        builder_rhel = self._extract_rhel_version_from_pullspec(pullspec)
        repo_rhel = self._extract_rhel_version_from_repos(repo_list)
        if builder_rhel is None or repo_rhel is None:
            return False
        if builder_rhel != repo_rhel:
            self.logger.warning(
                f"{distgit_key}: stage {stage_num}: RHEL version mismatch — "
                f"builder image is el{builder_rhel} but repos are el{repo_rhel}; "
                f"skipping package resolution for this stage entirely"
            )
            return True
        return False

    async def _get_base_image_rpmdb_packages(self, image_pullspec: str, arch: str) -> set[str] | None:
        """
        Get actual installed package names from an image RPMDB, cached by image and architecture.

        Arg(s):
            image_pullspec (str): Fully-qualified image pullspec.
            arch (str): Brew architecture to query.
        Return Value(s):
            set[str] | None: Installed package names, or None when the RPMDB could not be queried.
        """
        cache_key = (image_pullspec, arch)
        if cache_key not in self._rpmdb_package_cache:
            packages = await self._container.get_installed_packages_from_rpmdb(image_pullspec, arch)
            self._rpmdb_package_cache[cache_key] = set(packages) if packages is not None else None
        return self._rpmdb_package_cache[cache_key]

    async def _resolve_stage_with_retry(
        self,
        repo_list: list[RepoEntry],
        arches: list[str],
        packages: list[str],
        image_pullspec: str | None,
        distgit_key: str,
        stage_num: int,
        reinstall_packages: list[str] | None = None,
        containerfile_path: str | None = None,
        upgrade_packages: list[str | ArchSpecificPackage] | None = None,
        containerfile_install_packages: set[str] | None = None,
        bare_context: bool = False,
        arch_specific_packages: dict[str, list[str]] | None = None,
    ) -> LockfileData | None:
        """
        Resolve a single stage, retrying after removing unavailable packages.

        When containerfile_path is set and packages extracted from the
        Containerfile are unavailable, retries with those packages added
        to excludePackages so the upstream tool skips them.

        Arg(s):
            repo_list (list[RepoEntry]): Repository entries.
            arches (list[str]): Target architectures.
            packages (list[str]): Extra packages ($(cat ...) etc.).
            image_pullspec (str | None): Base image pullspec.
            distgit_key (str): Image identifier for logging.
            stage_num (int): Dockerfile stage number (0-indexed).
            reinstall_packages (list[str] | None): Base image packages
                to reinstall from repos into the lockfile.
            containerfile_path (str | None): Dockerfile path for upstream
                package extraction.
            upgrade_packages (list[str | ArchSpecificPackage] | None): Base image packages to
                upgrade (from bare dnf/yum update commands).
            containerfile_install_packages (set[str] | None): Packages explicitly
                installed by the Containerfile.
            bare_context (bool): Whether to emit a bare resolution context.
            arch_specific_packages (dict[str, list[str]] | None): Packages restricted
                to specific architectures.
        Return Value(s):
            LockfileData | None: Lockfile data, or None if all packages filtered out.
        """
        remaining_packages = list(packages)
        remaining_arch_specific = {
            arch: list(arch_packages) for arch, arch_packages in (arch_specific_packages or {}).items()
        }

        # rpm-lockfile-prototype uses skopeo to pull the base image rpmdb.
        # brew.registry.redhat.io requires auth that skopeo may not have;
        # use the no-auth registry proxy instead.
        resolver_pullspec = ContainerImageHelper._proxy_pullspec(image_pullspec) if image_pullspec else None

        # When reinstall_packages comes from the base image, also pass
        # them as upgrade targets. base.reinstall() raises
        # PackagesNotAvailableError when the installed version isn't in
        # the configured repos — but rpm-lockfile-prototype swallows that
        # error when the package is also in upgradePackages.
        remaining_reinstall = list(reinstall_packages) if reinstall_packages else []
        remaining_upgrade = list(upgrade_packages) if upgrade_packages else []
        containerfile_install_packages = containerfile_install_packages or set()
        real_retries = 0
        reinstall_strip_count = 0
        excluded_packages: set[str] = set()

        while real_retries < MAX_RESOLUTION_RETRIES:
            all_upgrade_targets = list(remaining_reinstall)
            if remaining_upgrade:
                existing = {_package_key(package) for package in all_upgrade_targets}
                for package in remaining_upgrade:
                    package_key = _package_key(package)
                    if package_key not in existing:
                        all_upgrade_targets.append(package)
                        existing.add(package_key)
            effective_upgrade = all_upgrade_targets if (image_pullspec and all_upgrade_targets) else None
            in_yaml = build_rpms_in_yaml(
                repo_list,
                arches,
                remaining_packages,
                arch_specific_packages=remaining_arch_specific,
                reinstall_packages=remaining_reinstall if image_pullspec else None,
                upgrade_packages=effective_upgrade,
                exclude_packages=sorted(excluded_packages) if excluded_packages else None,
                context={"bare": True} if bare_context else None,
            )

            try:
                mode = "image" if resolver_pullspec else "bare"
                total = len(remaining_packages) + len(remaining_reinstall) + len(remaining_upgrade)
                self.logger.info(f"{distgit_key}: stage {stage_num}: resolving {total} extra packages in {mode} mode")
                return await self._resolver.resolve(
                    in_yaml,
                    image_pullspec=resolver_pullspec,
                    containerfile_path=containerfile_path,
                    stage_num=stage_num + 1 if containerfile_path else None,
                )
            except RuntimeError as e:
                if bare_context:
                    raise RuntimeError(
                        f"{distgit_key}: stage {stage_num}: required installroot RPM resolution failed: {e}"
                    ) from e
                missing = RpmResolver.parse_missing_packages(str(e))
                if not missing:
                    raise
                upgrade_names = {_package_name(package) for package in remaining_upgrade}
                upgrade_hit = missing & upgrade_names if remaining_upgrade else set()
                containerfile_upgrade_hit = upgrade_hit & containerfile_install_packages
                if containerfile_upgrade_hit:
                    remaining_upgrade = [
                        package
                        for package in remaining_upgrade
                        if _package_name(package) not in containerfile_upgrade_hit
                    ]
                    missing -= containerfile_upgrade_hit
                    self.logger.info(
                        f"{distgit_key}: stage {stage_num}: retrying Containerfile packages "
                        f"as installs instead of upgrades: {sorted(containerfile_upgrade_hit)}"
                    )
                    if not missing:
                        continue
                    upgrade_names = {_package_name(package) for package in remaining_upgrade}
                    upgrade_hit = missing & upgrade_names if remaining_upgrade else set()
                not_installed = RpmResolver.parse_packages_not_installed(str(e))
                failed_arch = RpmResolver.parse_solver_arch(str(e))
                not_installed_upgrade_hit = missing & not_installed & upgrade_names
                if failed_arch and image_pullspec and not_installed_upgrade_hit:
                    arch_upgrade_targets = [
                        package
                        for package in remaining_upgrade
                        if isinstance(package, ArchSpecificPackage) and package.arches.get("only") == failed_arch
                    ]
                    dropped_targets = []
                    if arch_upgrade_targets:
                        installed_packages = await self._get_base_image_rpmdb_packages(image_pullspec, failed_arch)
                        dropped_targets = [
                            package
                            for package in arch_upgrade_targets
                            if (
                                _package_name(package) in not_installed_upgrade_hit
                                if installed_packages is None
                                else _package_name(package) not in installed_packages
                            )
                        ]
                    if dropped_targets:
                        dropped_keys = {_package_key(package) for package in dropped_targets}
                        dropped_names = {_package_name(package) for package in dropped_targets}
                        remaining_upgrade = [
                            package for package in remaining_upgrade if _package_key(package) not in dropped_keys
                        ]
                        missing -= dropped_names
                        self.logger.info(
                            f"{distgit_key}: stage {stage_num}: dropping {len(dropped_targets)} "
                            f"upgrade target(s) absent from the {failed_arch} base image: "
                            f"{sorted(dropped_names)}"
                        )
                        if not remaining_upgrade:
                            self.upgrades_dropped = True
                        if not missing:
                            continue
                        upgrade_names = {_package_name(package) for package in remaining_upgrade}
                        upgrade_hit = missing & upgrade_names if remaining_upgrade else set()
                # When using packagesFromContainerfile, the unavailable packages
                # come from the upstream extraction — we can't strip them from
                # our side. Add them to excludePackages so the tool skips them.
                if containerfile_path and not upgrade_hit:
                    new_excludes = missing - excluded_packages
                    if new_excludes:
                        excluded_packages |= new_excludes
                        self.logger.info(
                            f"{distgit_key}: stage {stage_num}: excluding unavailable "
                            f"packages extracted from Containerfile: {sorted(new_excludes)}"
                        )
                        continue
                # Drop all remaining bare-update upgrade packages on other
                # resolution failures; partial upgrades can cause EVR conflicts.
                upgrade_hit = missing & upgrade_names if remaining_upgrade else set()
                if upgrade_hit:
                    self.logger.info(
                        f"{distgit_key}: stage {stage_num}: dropping all "
                        f"{len(remaining_upgrade)} bare-update upgrade packages "
                        f"({len(upgrade_hit)} unavailable)"
                    )
                    remaining_upgrade.clear()
                    self.upgrades_dropped = True
                    missing = missing - upgrade_hit
                    if not missing:
                        continue
                reinstall_only = missing & set(remaining_reinstall)
                fully_missing = missing - reinstall_only
                removed = 0
                if reinstall_only:
                    remaining_reinstall = [p for p in remaining_reinstall if p not in reinstall_only]
                    removed += len(reinstall_only)
                    reinstall_strip_count += 1
                    self.logger.info(
                        f"{distgit_key}: stage {stage_num}: stripped from reinstall only: {sorted(reinstall_only)}"
                    )
                if fully_missing:
                    before = len(remaining_packages) + len(remaining_reinstall)
                    remaining_packages = [p for p in remaining_packages if p not in fully_missing]
                    remaining_reinstall = [p for p in remaining_reinstall if p not in fully_missing]
                    actually_removed = before - len(remaining_packages) - len(remaining_reinstall)
                    arch_specific_before = sum(len(pkgs) for pkgs in remaining_arch_specific.values())
                    remaining_arch_specific = {
                        arch: [package for package in arch_packages if package not in fully_missing]
                        for arch, arch_packages in remaining_arch_specific.items()
                    }
                    actually_removed += arch_specific_before - sum(
                        len(pkgs) for pkgs in remaining_arch_specific.values()
                    )
                    removed += actually_removed
                    if actually_removed:
                        real_retries += 1
                        reinstall_strip_count = 0
                if not removed and not upgrade_hit:
                    raise
                self.logger.warning(
                    f"{distgit_key}: stage {stage_num}: retrying without unavailable packages: {sorted(missing)}"
                )
                if reinstall_strip_count >= MAX_REINSTALL_STRIP_RETRIES and remaining_reinstall:
                    self.logger.info(
                        f"{distgit_key}: stage {stage_num}: {reinstall_strip_count} consecutive "
                        f"reinstall-only failures, bulk-dropping {len(remaining_reinstall)} "
                        "reinstall packages to avoid serial retries"
                    )
                    remaining_reinstall.clear()
                if (
                    not remaining_packages
                    and not remaining_reinstall
                    and not remaining_upgrade
                    and not containerfile_path
                ):
                    self.logger.warning(
                        f"{distgit_key}: stage {stage_num}: no packages remaining after filtering, skipping"
                    )
                    return None

        raise RuntimeError(f"{distgit_key}: stage {stage_num}: exceeded {MAX_RESOLUTION_RETRIES} retries")

    def _assemble_lockfile(self, stage_lockfiles: list[LockfileData], image_meta: ImageMetadata) -> LockfileData:
        """
        Merge stage lockfiles, filter empty arches, apply cross-arch merge.
        """
        if len(stage_lockfiles) == 1:
            final = stage_lockfiles[0]
        else:
            final = merge_lockfiles(stage_lockfiles)

        final.arches = [arch_entry for arch_entry in final.arches if arch_entry.packages or arch_entry.source]

        if image_meta.is_cross_arch_enabled():
            self._apply_cross_arch_merge(final)

        return final

    def _apply_cross_arch_merge(self, lockfile: LockfileData) -> None:
        """
        Merge packages across all architectures so each arch entry
        contains the full superset. Used for cross-arch builds.
        """
        self.logger.info("cross-architecture lockfile inclusion enabled, merging packages")
        all_packages: dict[str, PackageEntry] = {}
        all_modules: dict[str, ModuleEntry] = {}
        for arch_entry in lockfile.arches:
            for pkg in arch_entry.packages:
                if pkg.url not in all_packages:
                    all_packages[pkg.url] = pkg
            for mod in arch_entry.module_metadata:
                key = f"{mod.name or ''}:{mod.stream or ''}:{mod.version or ''}"
                if key not in all_modules:
                    all_modules[key] = mod
        merged_packages = list(all_packages.values())
        merged_modules = list(all_modules.values())
        for arch_entry in lockfile.arches:
            arch_entry.packages = merged_packages
            if merged_modules:
                arch_entry.module_metadata = merged_modules

    @staticmethod
    def _locked_evrs(lockfile: LockfileData) -> dict[str, dict[str, str]]:
        """
        Index resolved binary RPM versions by package name and architecture.
        """
        versions: dict[str, dict[str, str]] = {}
        for arch_entry in lockfile.arches:
            for pkg in arch_entry.packages:
                if pkg.name and pkg.evr:
                    versions.setdefault(pkg.name, {})[arch_entry.arch] = pkg.evr.removeprefix("0:")
        return versions

    @staticmethod
    def _detect_cross_arch_mismatches(lockfile: LockfileData) -> dict[str, dict[str, str]]:
        """
        Detect packages with different EVR versions across architectures.

        Arg(s):
            lockfile (LockfileData): Resolved lockfile with per-arch results.
        Return Value(s):
            dict[str, dict[str, str]]: Mapping of package_name to
                {arch: evr} for packages with differing versions.
                Empty if all versions are consistent.
        """
        mismatches: dict[str, dict[str, str]] = {}
        for name, arch_evrs in RpmLockfilePrototypeGenerator._locked_evrs(lockfile).items():
            if len(arch_evrs) < 2:
                continue
            unique_evrs = set(arch_evrs.values())
            if len(unique_evrs) > 1:
                mismatches[name] = arch_evrs
        return mismatches

    @staticmethod
    def _inherited_version_targets(
        locked: dict[str, dict[str, str]],
        inventory: RpmInventory,
        image_pullspec: str,
        versionlocked: bool = False,
    ) -> dict[str, str]:
        """
        Find dependencies that must match versions retained by other architectures.
        """
        targets: dict[str, str] = {}
        for name, resolved in locked.items():
            inherited = {
                arch: packages[name]
                for arch, packages in inventory.items()
                if (versionlocked or arch not in resolved) and name in packages
            }
            inherited_evrs = set().union(*inherited.values())
            if not inherited_evrs or inherited_evrs == set(resolved.values()):
                continue
            if len(inherited_evrs) > 1:
                details = ", ".join(f"{arch}={sorted(evrs)}" for arch, evrs in sorted(inherited.items()))
                raise RuntimeError(f"{image_pullspec}: conflicting inherited RPM versions for {name}: {details}")
            targets[name] = next(iter(inherited_evrs))
        return targets

    @staticmethod
    def _compute_version_pins(mismatches: dict[str, dict[str, str]]) -> list[str]:
        """
        Compute version-pinned DNF package specs from cross-arch mismatches.
        Picks the minimum (oldest) version for each package.

        Arg(s):
            mismatches (dict[str, dict[str, str]]): From _detect_cross_arch_mismatches.
        Return Value(s):
            list[str]: Version-pinned package specs for DNF
                (e.g., ["libeconf-0.4.1-5.el9"]).
        """
        pins: list[str] = []
        for name, arch_evrs in sorted(mismatches.items()):
            min_evr = pick_minimum_evr(list(arch_evrs.values()))
            pins.append(format_version_pin(name, min_evr))
        return pins

    @staticmethod
    def _format_mismatches(mismatches: dict[str, dict[str, str]]) -> str:
        """
        Format cross-arch mismatches for error messages.
        """
        parts = []
        for name, arch_evrs in sorted(mismatches.items()):
            versions = ", ".join(f"{arch}={evr}" for arch, evr in sorted(arch_evrs.items()))
            parts.append(f"{name} ({versions})")
        return "; ".join(parts)

    async def _resolve_with_reconciliation(
        self,
        repo_list: list[RepoEntry],
        arches: list[str],
        packages: list[str],
        image_pullspec: str | None,
        distgit_key: str,
        stage_num: int,
        reinstall_packages: list[str] | None = None,
        containerfile_path: str | None = None,
        upgrade_packages: list[str | ArchSpecificPackage] | None = None,
        containerfile_install_packages: set[str] | None = None,
        bare_context: bool = False,
        arch_specific_packages: dict[str, list[str]] | None = None,
        preserved_inventory: RpmInventory | None = None,
    ) -> LockfileData | None:
        """
        Resolve a stage with cross-arch version reconciliation.

        First resolves normally, then checks for version mismatches
        across architectures. If found, re-resolves with version-pinned
        packages to force consistent versions.

        Arg(s):
            repo_list (list[RepoEntry]): Repository entries.
            arches (list[str]): Target architectures.
            packages (list[str]): Extra package names ($(cat ...) etc.).
            image_pullspec (str | None): Base image pullspec.
            distgit_key (str): Image identifier for logging.
            stage_num (int): Dockerfile stage number.
            reinstall_packages (list[str] | None): Base image packages to
                reinstall from repos into the lockfile.
            containerfile_path (str | None): Dockerfile path for upstream
                package extraction.
            upgrade_packages (list[str | ArchSpecificPackage] | None): Base image packages to
                upgrade (from bare dnf/yum update commands).
            containerfile_install_packages (set[str] | None): Packages explicitly
                installed by the Containerfile.
            bare_context (bool): Whether to emit a bare resolution context.
            arch_specific_packages (dict[str, list[str]] | None): Packages restricted
                to specific architectures.
            preserved_inventory (RpmInventory | None): Installed versions protected
                by the stage's wildcard versionlock.
        Return Value(s):
            LockfileData | None: Resolved lockfile with consistent
                versions, or None if no packages remain.
        """
        first_pass = await self._resolve_stage_with_retry(
            repo_list,
            arches,
            packages,
            image_pullspec,
            distgit_key,
            stage_num,
            reinstall_packages=reinstall_packages,
            containerfile_path=containerfile_path,
            upgrade_packages=upgrade_packages,
            containerfile_install_packages=containerfile_install_packages,
            bare_context=bare_context,
            arch_specific_packages=arch_specific_packages,
        )
        if not first_pass:
            return None

        mismatches = self._detect_cross_arch_mismatches(first_pass)
        first_versions = self._locked_evrs(first_pass)
        inventory: RpmInventory = preserved_inventory or {}
        base = image_pullspec or "parent rebased in the same run"
        inherited_targets: dict[str, str] = {}
        if preserved_inventory:
            inherited_targets = self._inherited_version_targets(first_versions, inventory, base, versionlocked=True)
        elif (
            image_pullspec
            and len(arches) > 1
            and (mismatches or any(len(versions) < len(arches) for versions in first_versions.values()))
        ):
            # A retry can introduce packages present on only some architectures.
            inventory = await self._resolver.get_installed_evrs(
                ContainerImageHelper._proxy_pullspec(image_pullspec), arches
            )
            if inventory.keys() == set(arches):
                inherited_targets = self._inherited_version_targets(first_versions, inventory, image_pullspec)
        if not mismatches and not inherited_targets:
            return first_pass

        mismatched_names = mismatches.keys() | inherited_targets.keys()
        self.logger.warning(
            f"{distgit_key}: stage {stage_num}: cross-arch version mismatches: {sorted(mismatched_names)}"
        )
        version_pins = self._compute_version_pins(
            {name: evrs for name, evrs in mismatches.items() if name not in inherited_targets}
        )
        pinned_packages = [p for p in packages if p not in mismatched_names] + version_pins
        pinned_arch_specific_packages = {
            arch: [package for package in arch_packages if package not in mismatched_names]
            for arch, arch_packages in (arch_specific_packages or {}).items()
        }
        pinned_arch_specific_packages = {
            arch: arch_packages for arch, arch_packages in pinned_arch_specific_packages.items() if arch_packages
        }
        for name, evr in inherited_targets.items():
            for arch in first_versions[name]:
                pinned_arch_specific_packages.setdefault(arch, []).append(format_version_pin(name, evr))
            self.logger.info(
                "%s: stage %s: pinning %s to inherited EVR %s for %s",
                distgit_key,
                stage_num,
                name,
                evr,
                sorted(first_versions[name]),
            )
        pinned_reinstall = (
            [p for p in reinstall_packages if p not in mismatched_names] if reinstall_packages else reinstall_packages
        )
        pinned_upgrade = (
            [p for p in upgrade_packages if _package_name(p) not in mismatched_names]
            if upgrade_packages
            else upgrade_packages
        )

        try:
            second_pass = await self._resolve_stage_with_retry(
                repo_list,
                arches,
                pinned_packages,
                image_pullspec,
                distgit_key,
                stage_num,
                reinstall_packages=pinned_reinstall,
                containerfile_path=containerfile_path,
                upgrade_packages=pinned_upgrade,
                containerfile_install_packages=containerfile_install_packages,
                bare_context=bare_context,
                arch_specific_packages=pinned_arch_specific_packages,
            )
        except RuntimeError as e:
            raise RuntimeError(
                f"{distgit_key}: stage {stage_num}: cross-arch version reconciliation failed. "
                f"Version-pinned re-resolution error: {e}. "
                f"Mismatched packages: {self._format_mismatches(mismatches)}. "
                f"Inherited targets from {base}: {inherited_targets}"
            ) from e

        if not second_pass:
            raise RuntimeError(
                f"{distgit_key}: stage {stage_num}: cross-arch version reconciliation failed. "
                f"Re-resolution returned no results. "
                f"Mismatched packages: {self._format_mismatches(mismatches)}. "
                f"Inherited targets from {base}: {inherited_targets}"
            )

        remaining = self._detect_cross_arch_mismatches(second_pass)
        second_versions = self._locked_evrs(second_pass)
        for name, evr in inherited_targets.items():
            resolved = second_versions.get(name, {})
            for arch in first_versions[name].keys() | resolved.keys():
                effective = {resolved[arch]} if arch in resolved else inventory.get(arch, {}).get(name, set())
                if effective != {evr}:
                    raise RuntimeError(
                        f"{distgit_key}: stage {stage_num}: cross-arch version reconciliation failed for {name} "
                        f"on {arch}: expected inherited EVR {evr} from {base}, got {sorted(effective)}"
                    )
        if inventory.keys() == set(arches):
            inherited_mismatches = self._inherited_version_targets(
                second_versions, inventory, base, versionlocked=bool(preserved_inventory)
            )
            if inherited_mismatches:
                resolved = self._format_mismatches({name: second_versions[name] for name in inherited_mismatches})
                raise RuntimeError(
                    f"{distgit_key}: stage {stage_num}: cross-arch version reconciliation failed. "
                    f"Resolved packages differ from versions inherited from {base}: "
                    f"{resolved}. Expected inherited versions: {inherited_mismatches}"
                )
        if remaining:
            raise RuntimeError(
                f"{distgit_key}: stage {stage_num}: cross-arch version reconciliation failed. "
                f"Mismatches persist after re-resolution: {self._format_mismatches(remaining)}"
            )

        self.logger.info(f"{distgit_key}: stage {stage_num}: cross-arch versions reconciled successfully")
        return second_pass

    async def _pin_missing_dockerfile_packages(
        self,
        result: LockfileData | None,
        pin_candidates: list[str],
        repo_list: list[RepoEntry],
        arches: list[str],
        image_pullspec: str,
        distgit_key: str,
        stage_num: int,
    ) -> LockfileData | None:
        """
        Pin Dockerfile packages that overlap with the base image but
        were not captured by the upgrade pass.

        These packages are already installed at the repo-latest version,
        so neither install (already present) nor upgrade (nothing newer)
        produced a lockfile entry. A targeted per-arch reinstall pins
        them at their installed version when that version is available.
        Otherwise, a confirmed inherited normal-root RPM needs no download.
        No upgradePackages is set here
        to avoid EVR conflicts between reinstall and upgrade.

        Arg(s):
            result (LockfileData | None): Pass 1 result.
            pin_candidates (list[str]): Dockerfile install packages that
                overlap with the base image.
            repo_list (list[RepoEntry]): Repository entries.
            arches (list[str]): Target architectures.
            image_pullspec (str): Base image pullspec.
            distgit_key (str): Image identifier for logging.
            stage_num (int): Dockerfile stage number.
        Return Value(s):
            LockfileData | None: Merged result, or None if both
                passes produced nothing.
        """
        locked_by_arch: dict[str, set[str]] = (
            {entry.arch: {pkg.name for pkg in entry.packages} for entry in result.arches} if result else {}
        )

        missing_by_arch: dict[str, list[str]] = {
            arch: sorted(p for p in pin_candidates if p not in locked_by_arch.get(arch, set())) for arch in arches
        }
        missing_by_arch = {arch: pkgs for arch, pkgs in missing_by_arch.items() if pkgs}
        if not missing_by_arch:
            return result

        resolver_pullspec = ContainerImageHelper._proxy_pullspec(image_pullspec)
        pin_results: list[LockfileData] = []

        for arch, missing in missing_by_arch.items():
            self.logger.info(
                f"{distgit_key}: stage {stage_num}: pinning {len(missing)} Dockerfile "
                f"packages not captured by upgrade pass on {arch}: {missing}"
            )
            pin_result = None
            while missing:
                in_yaml = build_rpms_in_yaml(
                    repo_list,
                    [arch],
                    missing,
                    reinstall_packages=missing,
                )
                try:
                    pin_result = await self._resolver.resolve(in_yaml, image_pullspec=resolver_pullspec)
                    break
                except RuntimeError as e:
                    # A normal install can legitimately use an inherited RPM
                    # whose exact NEVRA is no longer in the configured repos.
                    # Confirm it in the solver's RPMDB, never just the SBOM.
                    unavailable = RpmResolver.parse_missing_packages(str(e)) & set(missing)
                    if "dnf.exceptions.PackagesNotAvailableError:" in str(e) and unavailable:
                        inventory = await self._resolver.get_installed_evrs(resolver_pullspec, [arch])
                        inherited = inventory.get(arch, {})
                        if all(inherited.get(name) for name in unavailable):
                            self.logger.info(
                                "%s: stage %s: using inherited normal-root RPMs on %s: %s",
                                distgit_key,
                                stage_num,
                                arch,
                                {name: sorted(inherited[name]) for name in sorted(unavailable)},
                            )
                            missing = [name for name in missing if name not in unavailable]
                            continue
                    raise RuntimeError(
                        f"{distgit_key}: stage {stage_num}: required Dockerfile RPM pinning failed "
                        f"on {arch} for {missing}. Ensure the base image's installed RPM versions "
                        f"are available in the configured repositories: {e}"
                    ) from e

            if pin_result and any(ae.packages for ae in pin_result.arches):
                pinned = {pkg.name for ae in pin_result.arches for pkg in ae.packages}
                self.logger.info(
                    f"{distgit_key}: stage {stage_num}: pin pass locked "
                    f"{len(pinned)} packages on {arch}: {sorted(pinned)}"
                )
                pin_results.append(pin_result)

        if not pin_results:
            return result

        to_merge = [result] if result else []
        to_merge.extend(pin_results)
        merged = merge_lockfiles(to_merge)
        for arch_entry in merged.arches:
            versions: dict[str, str] = {}
            for package in arch_entry.packages:
                if not package.name or not package.evr:
                    continue
                evr = package.evr.removeprefix("0:")
                previous = versions.setdefault(package.name, evr)
                if previous != evr:
                    raise RuntimeError(
                        f"{distgit_key}: stage {stage_num}: Dockerfile pin pass produced conflicting EVRs "
                        f"for {package.name} on {arch_entry.arch}: {previous} and {evr}"
                    )
        mismatches = self._detect_cross_arch_mismatches(merged)
        if mismatches:
            raise RuntimeError(
                f"{distgit_key}: stage {stage_num}: Dockerfile pin pass produced cross-arch version mismatches: "
                f"{self._format_mismatches(mismatches)}"
            )
        return merged

    async def _validate_inherited_pins(
        self,
        lockfile: LockfileData,
        image_pullspec: str,
        arches: list[str],
        distgit_key: str,
        stage_num: int,
        preserved_inventory: RpmInventory,
    ) -> None:
        """
        Check that dependencies added by pinning agree with RPMs retained by other arches.
        """
        versions = self._locked_evrs(lockfile)
        if not preserved_inventory and all(len(resolved) == len(arches) for resolved in versions.values()):
            return
        inventory = preserved_inventory or await self._resolver.get_installed_evrs(
            ContainerImageHelper._proxy_pullspec(image_pullspec), arches
        )
        mismatches = self._inherited_version_targets(
            versions, inventory, image_pullspec, versionlocked=bool(preserved_inventory)
        )
        if mismatches:
            resolved = self._format_mismatches({name: versions[name] for name in mismatches})
            raise RuntimeError(
                f"{distgit_key}: stage {stage_num}: Dockerfile pins differ from versions inherited from "
                f"{image_pullspec}: {resolved}. Expected inherited versions: {mismatches}"
            )

    def _write_lockfile(self, lockfile: LockfileData | None, path: Path, distgit_key: str) -> None:
        """
        Write lockfile to disk. Writes an empty lockfile when lockfile is None.
        """
        if lockfile is None:
            self.logger.debug(f"{distgit_key}: no packages or updates, writing empty lockfile")
            lockfile = LockfileData()
        path.write_text(yaml.safe_dump(lockfile.model_dump(exclude_none=True), sort_keys=False))
        self.logger.info(f"{distgit_key}: lockfile written to {path}")

    def _templatize_baseurl(self, baseurl: str) -> str:
        """
        Replace any known architecture string in a baseurl with $basearch.

        Arg(s):
            baseurl (str): Concrete repo URL.
        Return Value(s):
            str: URL with the arch path component replaced by $basearch.
        """
        for arch in BREW_ARCHES:
            if f"/{arch}/" in baseurl:
                return baseurl.replace(f"/{arch}/", f"/{BASEARCH_VAR}/")
        return baseurl

    def _get_repoid_for_content_set(self, repo, repo_name: str, first_arch: str) -> str:
        """
        Derive a repoid that matches what cachi2 DNF options use.

        Arg(s):
            repo: Repo object from the Repos collection.
            repo_name (str): ocp-build-data repo name (fallback).
            first_arch (str): Architecture used to obtain the content_set name.
        Return Value(s):
            str: Repoid suitable for rpms.in.yaml (may contain $basearch).
        """
        try:
            content_set_id = repo.content_set(first_arch)
        except ValueError:
            content_set_id = None

        if content_set_id is None:
            return f"{repo_name}-{BASEARCH_VAR}"

        if not content_set_id:
            return repo_name

        if first_arch in content_set_id:
            return content_set_id.replace(first_arch, BASEARCH_VAR)
        return content_set_id

    def _build_repo_list(self, enabled_repos: set[str], arches: list[str]) -> list[RepoEntry]:
        """
        Build repo list from Repos object for rpms.in.yaml.

        Arg(s):
            enabled_repos (set[str]): Repo names to include.
            arches (list[str]): Target architectures.
        Return Value(s):
            list[RepoEntry]: Repository entries.
        """
        repo_list: list[RepoEntry] = []
        first_arch = arches[0]
        for repo_name in sorted(enabled_repos):
            try:
                repo = self.repos[repo_name]
            except ValueError:
                continue
            try:
                baseurl = repo.baseurl(repotype="unsigned", arch=first_arch)
            except ValueError:
                self.logger.warning(f"Repo {repo_name} has no baseurl for {first_arch}, skipping")
                continue

            arch_urls = set()
            for arch in arches:
                try:
                    arch_urls.add(repo.baseurl(repotype="unsigned", arch=arch))
                except ValueError:
                    pass

            if len(arch_urls) <= 1:
                baseurl_template = baseurl
            else:
                baseurl_template = self._templatize_baseurl(baseurl)

            repoid = self._get_repoid_for_content_set(repo, repo_name, first_arch)
            extra_options = dict(repo._data.conf.get("extra_options", {}))
            if repo.cs_optional:
                extra_options.setdefault("skip_if_unavailable", True)
            repo_list.append(RepoEntry(repoid=repoid, baseurl=baseurl_template, options=extra_options))
        return repo_list
