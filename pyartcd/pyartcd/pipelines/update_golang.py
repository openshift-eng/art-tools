import asyncio
import io
import logging
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import List, cast

import click
import koji
from artcommonlib import exectools
from artcommonlib.brew import BuildStates
from artcommonlib.constants import (
    BREW_HUB,
    GOLANG_BUILDER_IMAGE_NAME,
    GOLANG_NVR_LABEL,
    REGISTRY_QUAY_OCP_RELEASE_DEV,
    REGISTRY_REDHAT_IO,
)
from artcommonlib.github_auth import get_github_client_for_org
from artcommonlib.konflux.konflux_build_record import ArtifactType, Engine, KonfluxBuildOutcome, KonfluxBuildRecord
from artcommonlib.konflux.konflux_db import KonfluxDb
from artcommonlib.registry_config import RegistryConfig
from artcommonlib.release_util import (
    SoftwareLifecyclePhase,
    isolate_assembly_in_release,
    isolate_el_version_in_release,
)
from artcommonlib.rpm_utils import parse_nvr
from artcommonlib.util import new_roundtrip_yaml_handler, resolve_konflux_namespace_by_product
from doozerlib.cli.config_plashet import KNOWN_SIGNING_KEYS
from elliottlib import util as elliottutil
from elliottlib.constants import GOLANG_BUILDER_CVE_COMPONENT
from github import UnknownObjectException
from tenacity import before_sleep_log, retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from pyartcd import constants, jenkins
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.plashets import GOLANG_PLASHET_PREFIX, golang_plashet_prefix, plashet_config_for_major_minor
from pyartcd.runtime import Runtime
from pyartcd.util import default_release_suffix, kinit

_LOGGER = logging.getLogger(__name__)
yaml = new_roundtrip_yaml_handler()
GOLANG_ASSEMBLIES = ("stream", "test")
DEFAULT_GOLANG_ASSEMBLY = "stream"
BREW_TEST_ASSEMBLY_UNSUPPORTED = (
    "Brew builds for the test assembly are not supported because Brew floating tags are updated after every "
    "successful build. Use --build-system konflux for test assembly builds."
)


def is_latest(ocp_version: str, el_v: int, nvr: str, koji_session) -> bool:
    build_tag = f'rhaos-{ocp_version}-rhel-{el_v}-build'
    parsed_nvr = parse_nvr(nvr)
    latest_build = koji_session.getLatestBuilds(build_tag, package=parsed_nvr['name'])
    if not latest_build:  # if this happens, investigate
        raise ValueError(f'Cannot find latest {parsed_nvr["name"]} build in {build_tag}. Please investigate.')
    if nvr == latest_build[0]['nvr']:
        _LOGGER.info(f'{nvr} is the latest build in {build_tag}')
        return True
    _LOGGER.info(f'{nvr} is not the latest build in {build_tag}. Use --tag-builds to tag and regen-repo automatically.')
    return False


def get_latest_nvr_in_tag(tag: str, package: str, koji_session) -> str:
    latest_build = koji_session.listTagged(tag, latest=True, package=package, inherit=False)
    if not latest_build:
        return None
    return latest_build[0]['nvr']


async def is_available(ocp_version: str, el_v: int, nvr: str) -> bool:
    # Not using --timeout because it can be unreliable; using Python-level timeout instead.
    build_tag = f'rhaos-{ocp_version}-rhel-{el_v}-build'
    cmd = f'brew wait-repo {build_tag} --build {nvr} --verbose'
    try:
        rc = await exectools.cmd_assert_async(cmd, check=False, log_stdout=True, timeout=60)
    except asyncio.TimeoutError:
        _LOGGER.info(f'{nvr} is not available in {build_tag}.')
        return False
    if rc != 0:
        _LOGGER.info(f'Build {nvr} could not be confirmed available in {build_tag}.')
        return False
    _LOGGER.info(f'{nvr} is available in {build_tag}')
    return True


async def is_latest_and_available(ocp_version: str, el_v: int, nvr: str, koji_session) -> bool:
    return is_latest(ocp_version, el_v, nvr, koji_session) and await is_available(ocp_version, el_v, nvr)


def extract_and_validate_golang_nvrs(ocp_version: str, go_nvrs: List[str]):
    match = re.fullmatch(r"(\d).(\d+)", ocp_version)
    if not match:
        raise ValueError(f'Invalid OCP version: {ocp_version}')
    major, minor = int(match[1]), int(match[2])
    if (major, minor) < (4, 12):
        raise ValueError(f'Only OCP 4.12+ is supported, found: {ocp_version}')
    return parse_golang_nvrs(go_nvrs, supported_el_versions(ocp_version))


def parse_golang_nvrs(go_nvrs: List[str], supported_els: set[int]):
    """Return (go_version, {rhel major version: nvr}) for golang NVRs that share one golang version.

    :param go_nvrs: golang NVRs, at most one per RHEL version
    :param supported_els: RHEL major versions the NVRs may target
    """
    if len(go_nvrs) > len(supported_els):
        raise click.BadParameter(f'There should be max 1 nvr for each supported rhel version: {supported_els}')

    el_nvr_map = dict()  # {8: 'golang-1.16.7-1.el8', 9: 'golang-1.16.7-1.el9'}
    go_version = None
    for nvr in go_nvrs:
        if not re.fullmatch(r'[A-Za-z0-9_.+~-]+', nvr):
            raise ValueError(f'Invalid golang NVR {nvr!r}')
        parsed_nvr = parse_nvr(nvr)
        name = parsed_nvr['name']
        if name != 'golang':
            raise ValueError(f'Only `golang` nvrs are supported, found package name: {name}')
        if go_version and go_version != parsed_nvr['version']:
            raise ValueError(
                f'All nvrs should have the same golang version, found: {go_version} and {parsed_nvr["version"]}'
            )
        go_version = parsed_nvr['version']

        el_version = isolate_el_version_in_release(parsed_nvr['release'])
        if el_version is None:
            raise ValueError(f'Cannot detect an el version in NVR {nvr}')
        if not re.fullmatch(r'[A-Za-z0-9_.+]+', parsed_nvr['release']):
            raise ValueError(f'Invalid golang NVR {nvr!r}: unexpected characters in release {parsed_nvr["release"]!r}')
        if el_version not in supported_els:
            raise ValueError(
                f'Unsupported RHEL version detected for nvr {nvr}, supported versions are: {supported_els}'
            )
        if el_version in el_nvr_map:
            raise ValueError(f'Cannot have two nvrs for the same rhel version: {nvr}, {el_nvr_map[el_version]}')
        el_nvr_map[el_version] = nvr
    return go_version, el_nvr_map


def extract_major_minor(version: str, label: str = "version") -> str:
    if not isinstance(version, str):
        output = io.StringIO()
        yaml.dump({"value": version}, output)
        version = output.getvalue().split(":", 1)[1].strip()
    match = re.fullmatch(r"(\d+)\.(\d+)(?:\.\d+)?", version)
    if not match:
        raise ValueError(f"Invalid {label}: {version}")
    return f"{match[1]}.{match[2]}"


ACTIVE_OCP_PHASES = (SoftwareLifecyclePhase.PRE_RELEASE, SoftwareLifecyclePhase.SIGNING, SoftwareLifecyclePhase.RELEASE)
GOLANG_ROLE_VARS = ("GO_LATEST", "GO_EXTRA", "GO_PREVIOUS", "GO_RPM_BUILDROOT")
GOLANG_BUILDER_ROLE_VARS = frozenset({"GO_LATEST", "GO_EXTRA", "GO_PREVIOUS"})
ALL_GOLANG_EL_VERSIONS = frozenset({8, 9, 10})
_OCP_BRANCH_RE = re.compile(r"openshift-(\d+)\.(\d+)")


@dataclass(frozen=True)
class GolangElTarget:
    rpm_versions: tuple[str, ...]
    plashet_version: str
    plashet_prefix: str


def ocp_version_key(ocp_version: str) -> tuple[int, int]:
    """Sort key for an OCP major.minor version.

    :param ocp_version: e.g. 4.22
    """
    major, minor = ocp_version.split(".")
    return int(major), int(minor)


def supported_el_versions(ocp_version: str) -> set[int]:
    """RHEL major versions an OCP version builds golang RPMs and builders for.

    :param ocp_version: e.g. 4.22
    """
    return {8, 9, 10} if ocp_version_key(ocp_version) >= (4, 21) else {8, 9}


def _ocp_golang_vars(group: dict, branch: str) -> dict[str, str]:
    """Return the golang major.minor of every GO_* var set in an openshift-X.Y group.yml.

    :param group: parsed group.yml
    :param branch: openshift-X.Y branch the group.yml was read from
    """
    vars_content = group.get("vars") or {}
    if not vars_content.get("GO_LATEST"):
        phase = (group.get("software_lifecycle") or {}).get("phase")
        raise ValueError(f"GO_LATEST is not set in {branch} group.yml (software_lifecycle.phase {phase})")
    return {
        var_name: extract_major_minor(vars_content[var_name], f"{branch} group.yml {var_name}")
        for var_name in GOLANG_ROLE_VARS
        if vars_content.get(var_name)
    }


def get_active_ocp_golang_vars(repo) -> dict[str, dict[str, str]]:
    """Map each active OCP version to the golang major.minor of its group.yml GO_* vars.

    Active means an openshift-X.Y branch whose software_lifecycle.phase is pre-release, signing or release.
    A group.yml that cannot be read fails the run, so targets are never computed from partial data.

    :param repo: upstream openshift-eng/ocp-build-data repository
    """
    active_vars = {}
    for ref in repo.get_git_matching_refs("heads/openshift-"):
        branch = ref.ref.removeprefix("refs/heads/")
        match = _OCP_BRANCH_RE.fullmatch(branch)
        if not match:
            continue
        group = yaml.load(repo.get_contents("group.yml", ref=branch).decoded_content) or {}
        phase = (group.get("software_lifecycle") or {}).get("phase")
        if not phase or SoftwareLifecyclePhase.from_name(phase) not in ACTIVE_OCP_PHASES:
            continue
        active_vars[f"{match[1]}.{match[2]}"] = _ocp_golang_vars(group, branch)
    if not active_vars:
        raise ValueError("No active openshift-X.Y branch found in ocp-build-data")
    return active_vars


def get_ocp_golang_vars(repo, ocp_version: str) -> dict[str, dict[str, str]]:
    """Return {ocp_version: GO_* major.minor} from openshift-<ocp_version> group.yml, whatever its lifecycle phase.

    :param repo: upstream openshift-eng/ocp-build-data repository
    :param ocp_version: e.g. 4.18
    """
    branch = f"openshift-{ocp_version}"
    group = yaml.load(repo.get_contents("group.yml", ref=branch).decoded_content) or {}
    return {ocp_version: _ocp_golang_vars(group, branch)}


def rpm_buildroot_major_minor(go_vars: dict[str, str]) -> str:
    """Return the golang major.minor an OCP version builds its RPMs with: GO_RPM_BUILDROOT, else GO_LATEST.

    :param go_vars: GO_* major.minor of one OCP version
    """
    return go_vars.get("GO_RPM_BUILDROOT", go_vars["GO_LATEST"])


def ocp_golang_roles(build_major_minor: str, active_vars: dict[str, dict[str, str]]) -> dict[str, set[str]]:
    """Map each active OCP version that uses build_major_minor to the GO_* vars that name it.

    :param build_major_minor: golang major.minor, e.g. 1.25
    :param active_vars: result of get_active_ocp_golang_vars()
    """
    roles = {}
    for ocp_version, go_vars in active_vars.items():
        matching = {var_name for var_name, major_minor in go_vars.items() if major_minor == build_major_minor}
        if matching:
            roles[ocp_version] = matching
    return roles


def rpm_buildroot_versions(build_major_minor: str, active_vars: dict[str, dict[str, str]]) -> list[str]:
    """Return the active OCP versions whose RPM buildroot uses build_major_minor, oldest first.

    The RPM buildroot is GO_RPM_BUILDROOT when it is set, otherwise GO_LATEST.

    :param build_major_minor: golang major.minor, e.g. 1.24
    :param active_vars: result of get_active_ocp_golang_vars()
    """
    return sorted(
        (
            ocp_version
            for ocp_version, go_vars in active_vars.items()
            if rpm_buildroot_major_minor(go_vars) == build_major_minor
        ),
        key=ocp_version_key,
    )


async def move_golang_bugs(
    ocp_version: str,
    cves: list[str] | None = None,
    nvrs: list[str] | None = None,
    components: list[str] | None = None,
    force_update_tracker: bool = False,
    rpms_only: bool = False,
    dry_run: bool = False,
):
    cmd = [
        'elliott',
        '--group',
        f'openshift-{ocp_version}',
        '--assembly',
        DEFAULT_GOLANG_ASSEMBLY,
        'find-bugs:golang',
        '--analyze',
        '--update-tracker',
    ]
    if cves:
        for cve in cves:
            cmd.extend(['--cve-id', cve])
    if nvrs:
        for nvr in nvrs:
            cmd.extend(['--fixed-in-nvr', nvr])
    if components:
        for component in components:
            cmd.extend(['--component', component])
    if force_update_tracker:
        cmd.append('--force-update-tracker')
    if rpms_only:
        cmd.append('--rpms-only')
    if dry_run:
        cmd.append('--dry-run')

    quay_auth_file = os.getenv('QUAY_AUTH_FILE')
    if rpms_only or not quay_auth_file:
        await exectools.cmd_assert_async(cmd, log_stdout=True)
        return

    # Public nightly references come from the Release Controller. Registry auth is for the images.
    source_files = [quay_auth_file]
    registries = [REGISTRY_QUAY_OCP_RELEASE_DEV]
    if redhat_auth_file := os.getenv('KONFLUX_OPERATOR_INDEX_AUTH_FILE'):
        source_files.insert(0, redhat_auth_file)
        registries.append(REGISTRY_REDHAT_IO)

    with RegistryConfig(source_files=source_files, registries=registries) as auth_file:
        cmd.insert(1, f'--registry-config={auth_file}')
        await exectools.cmd_assert_async(cmd, log_stdout=True)


class UpdateGolangPipeline:
    def __init__(
        self,
        runtime: Runtime,
        cves: List[str] | None,
        force_update_tracker: bool,
        go_nvrs: List[str],
        art_jira: str,
        tag_builds: bool,
        scratch: bool = False,
        force_image_build: bool = False,
        build_system: str = 'brew',
        kubeconfig: str | None = None,
        data_path: str | None = None,
        data_gitref: str | None = None,
        external_golang_rpms: bool = False,
        network_mode: str | None = None,
        assembly: str = DEFAULT_GOLANG_ASSEMBLY,
        ocp_version: str | None = None,
    ):
        self.runtime = runtime
        self.dry_run = runtime.dry_run
        self.scratch = scratch
        self.cves = cves
        self.force_update_tracker = force_update_tracker
        self.force_image_build = force_image_build
        self.go_nvrs = go_nvrs
        self.art_jira = art_jira
        self.build_system = build_system
        self.koji_session = koji.ClientSession(BREW_HUB)  # Always needed for RPM builds
        self.tag_builds = tag_builds
        self.data_path = data_path
        self.data_gitref = data_gitref
        self.external_golang_rpms = external_golang_rpms
        self.network_mode = network_mode
        self.roles: dict[str, set[str]] = {}
        self.rpm_versions: list[str] = []
        self.el_targets: dict[int, GolangElTarget] = {}
        self._rpm_buildroot_major_minor: str | None = None
        self.ocp_version = ocp_version
        if assembly not in GOLANG_ASSEMBLIES:
            raise ValueError(f"Unsupported golang assembly {assembly!r}; expected one of {GOLANG_ASSEMBLIES}")
        if assembly == "test" and build_system in ("brew", "both"):
            _LOGGER.error(BREW_TEST_ASSEMBLY_UNSUPPORTED)
            raise ValueError(BREW_TEST_ASSEMBLY_UNSUPPORTED)
        self.assembly = assembly
        self._slack_client = self.runtime.new_slack_client()
        self._doozer_working_dir = self.runtime.working_dir / "doozer-working"
        self._doozer_env_vars = os.environ.copy()

        # Get kubeconfig from environment variable if not provided
        if not kubeconfig:
            kubeconfig = os.environ.get('KONFLUX_SA_KUBECONFIG')
        self.kubeconfig = kubeconfig

        # GitHub auth is handled by get_github_client_for_org() with App auth / PAT fallback

        # Initialize KonfluxDb for Konflux build system
        if build_system in ('konflux', 'both'):
            self.konflux_db = KonfluxDb()
            self.konflux_db.bind(KonfluxBuildRecord)

    @property
    def is_production_assembly(self) -> bool:
        return self.assembly == DEFAULT_GOLANG_ASSEMBLY

    def _existing_build_matches_assembly(self, release: str) -> bool:
        """Match the selected stream-type assembly for existing-build lookup.

        Legacy unqualified builds are compatible with stream only. Test builds
        must carry an explicit ``assembly.test`` qualifier.
        """
        build_assembly = isolate_assembly_in_release(release)
        if self.is_production_assembly:
            return build_assembly in (None, DEFAULT_GOLANG_ASSEMBLY)
        return build_assembly == self.assembly

    def _get_doozer_assembly_args(self) -> list[str]:
        return ["--assembly", self.assembly]

    @staticmethod
    def _load_yaml_from_repo(repo, path: str, ref: str):
        return yaml.load(repo.get_contents(path, ref=ref).decoded_content)

    def _get_upstream_ocp_build_data_repo(self):
        return get_github_client_for_org("openshift-eng").get_repo("openshift-eng/ocp-build-data")

    def _get_ocp_build_data_repo_and_branch(self, default_branch):
        """Get the ocp-build-data repo and branch, respecting data_path/data_gitref overrides."""
        if self.data_path:
            match = re.search(r'github\.com[:/](.+?)(?:\.git)?$', self.data_path)
            if match:
                repo_name = match.group(1)
                org = repo_name.split('/')[0]
                repo = get_github_client_for_org(org).get_repo(repo_name)
                branch = self.data_gitref or default_branch
                return repo, branch
        return self._get_upstream_ocp_build_data_repo(), default_branch

    def _load_active_ocp_golang_vars(self) -> dict[str, dict[str, str]]:
        return get_active_ocp_golang_vars(self._get_upstream_ocp_build_data_repo())

    def _load_explicit_ocp_golang_vars(self) -> dict[str, dict[str, str]]:
        return get_ocp_golang_vars(self._get_upstream_ocp_build_data_repo(), self.ocp_version)

    def _signing_tags_exist(self, ocp_version: str, el_versions) -> bool:
        """Return True when every rhaos-<ocp_version>-rhel-<el>-golang auto-signing tag exists in Brew.

        :param ocp_version: e.g. 4.22
        :param el_versions: RHEL major versions
        """
        return all(self.koji_session.getTag(f"rhaos-{ocp_version}-rhel-{el_v}-golang") for el_v in el_versions)

    def _resolve_targets(self, build_major_minor: str, el_versions) -> None:
        """Compute roles and, per RHEL version, the RPM buildroots, plashet OCP version and plashet prefix.

        Each RHEL version is resolved on its own. It is tagged only into OCP versions that support it and whose
        GO_RPM_BUILDROOT (else GO_LATEST) is build_major_minor. A RHEL version without such an OCP version is never
        tagged; it gets a go-scoped plashet on an OCP version that supports it.

        :param build_major_minor: golang major.minor of the given NVRs, e.g. 1.24
        :param el_versions: RHEL major versions of the given NVRs
        """
        if self.ocp_version:
            active_vars = self._load_explicit_ocp_golang_vars()
            self._validate_explicit_target(build_major_minor, active_vars[self.ocp_version])
        else:
            active_vars = self._load_active_ocp_golang_vars()
        self.roles = ocp_golang_roles(build_major_minor, active_vars)
        self.el_targets = {
            el_v: self._resolve_el_target(build_major_minor, el_v, active_vars) for el_v in sorted(el_versions)
        }
        self.rpm_versions = sorted(
            {ocp_version for target in self.el_targets.values() for ocp_version in target.rpm_versions},
            key=ocp_version_key,
        )
        self._rpm_buildroot_major_minor = build_major_minor if self.rpm_versions else None
        _LOGGER.info("golang %s: %s; %s", build_major_minor, self._roles_summary(), self._plashet_hosts_summary())

    def _resolve_el_target(
        self, build_major_minor: str, el_v: int, active_vars: dict[str, dict[str, str]]
    ) -> GolangElTarget:
        """Pick the RPM buildroots, plashet OCP version and plashet prefix for one RHEL version.

        Candidates for the plashet OCP version are the RPM buildroots when there are any. Otherwise they are the OCP
        versions that use build_major_minor in some GO_* role, then every OCP version. Only OCP versions that support
        el_v are candidates. The newest candidate with a rhaos-X.Y-rhel-<el_v>-golang signing tag wins (any candidate
        with --external-golang-rpms); without one the newest candidate is kept and _require_signing_tags fails later,
        only if a plashet is really built.

        :param build_major_minor: golang major.minor of the given NVRs, e.g. 1.24
        :param el_v: RHEL major version
        :param active_vars: GO_* major.minor per OCP version
        """
        el_versions = sorted(
            (ocp_version for ocp_version in active_vars if el_v in supported_el_versions(ocp_version)),
            key=ocp_version_key,
        )
        if not el_versions:
            raise ValueError(
                f"No OCP version among {sorted(active_vars, key=ocp_version_key)} supports el{el_v} "
                f"for golang {build_major_minor}"
            )
        rpm_versions = tuple(
            ocp_version
            for ocp_version in rpm_buildroot_versions(build_major_minor, active_vars)
            if el_v in supported_el_versions(ocp_version)
        )
        if rpm_versions:
            tiers = [list(rpm_versions)]
        else:
            tiers = [[ocp_version for ocp_version in el_versions if ocp_version in self.roles], el_versions]
        plashet_version = None
        for candidates in tiers:
            eligible = [
                ocp_version
                for ocp_version in candidates
                if self.external_golang_rpms or self._signing_tags_exist(ocp_version, {el_v})
            ]
            if eligible:
                plashet_version = eligible[-1]
                break
        if plashet_version is None:
            plashet_version = next(candidates[-1] for candidates in tiers if candidates)
        if rpm_versions or self.external_golang_rpms:
            plashet_prefix = GOLANG_PLASHET_PREFIX
        else:
            plashet_prefix = golang_plashet_prefix(build_major_minor)
        return GolangElTarget(rpm_versions, plashet_version, plashet_prefix)

    def _require_signing_tags(self, el_versions=None) -> None:
        """Enforce that the plashet OCP version of each RHEL version has its golang signing tag.

        Called only right before a plashet build. Non-stream assemblies and external RPMs never sign.

        :param el_versions: RHEL major versions that need signing, defaults to every resolved RHEL version
        """
        if self.external_golang_rpms or not self.is_production_assembly:
            return
        el_versions = sorted(self.el_targets if el_versions is None else el_versions)
        missing = {
            el_v: f"rhaos-{self.el_targets[el_v].plashet_version}-rhel-{el_v}-golang"
            for el_v in el_versions
            if not self._signing_tags_exist(self.el_targets[el_v].plashet_version, {el_v})
        }
        if missing:
            raise ValueError(
                f"Missing golang signing tags for el{sorted(missing)}: {', '.join(missing.values())}; "
                "cannot build golang plashets"
            )

    def _roles_summary(self) -> str:
        roles = ", ".join(
            f"{ocp_version} {'/'.join(sorted(self.roles[ocp_version]))}"
            for ocp_version in sorted(self.roles, key=ocp_version_key)
        )
        buildroots = "; ".join(
            f"el{el_v} {', '.join(target.rpm_versions) or 'none'}" for el_v, target in sorted(self.el_targets.items())
        )
        return f"roles: {roles or 'none'}; RPM buildroots: {buildroots or 'none'}"

    def _plashet_hosts_summary(self) -> str:
        return ", ".join(
            f"el{el_v} {target.plashet_prefix} on OCP {target.plashet_version}"
            for el_v, target in sorted(self.el_targets.items())
        )

    def _validate_explicit_target(self, build_major_minor: str, go_vars: dict[str, str]) -> None:
        """Reject a golang major.minor that openshift-<ocp_version> does not use, and --tag-builds for one that is
        not its RPM buildroot.

        :param build_major_minor: golang major.minor of the given NVRs, e.g. 1.22
        :param go_vars: GO_* major.minor of openshift-<ocp_version> group.yml
        """
        branch = f"openshift-{self.ocp_version}"
        if build_major_minor not in go_vars.values():
            allowed = ", ".join(f"{var_name} ({major_minor})" for var_name, major_minor in go_vars.items())
            raise ValueError(
                f"The provided golang build major.minor ({build_major_minor}) must match "
                f"one of {branch} group.yml vars: {allowed}."
            )
        version_var = "GO_RPM_BUILDROOT" if "GO_RPM_BUILDROOT" in go_vars else "GO_LATEST"
        if self.tag_builds and build_major_minor != go_vars[version_var]:
            raise ValueError(
                f"When --tag-builds is set, the provided golang build major.minor ({build_major_minor}) must match "
                f"{branch} group.yml {version_var} major.minor ({go_vars[version_var]})."
            )

    def _builds_builder_images(self) -> bool:
        return not self.roles or any(GOLANG_BUILDER_ROLE_VARS & roles for roles in self.roles.values())

    def _validate_golang_branch(self, go_version: str, el_versions) -> None:
        """Check the golang data branch has assemblies enabled and builder metadata for every RHEL version.

        :param go_version: golang version, e.g. 1.25.14
        :param el_versions: RHEL major versions that need golang builder image metadata
        """
        repo, branch = self._get_ocp_build_data_repo_and_branch(self.GOLANG_DATA_BRANCH)
        golang_group = self._load_yaml_from_repo(repo, "group.yml", branch)
        if not golang_group.get("assemblies", {}).get("enabled", False):
            raise ValueError(f"Assemblies are not enabled in ocp-build-data branch {branch}")
        for el_v in sorted(el_versions):
            path = f"images/{self.get_golang_image_key(el_v, go_version)}.yml"
            try:
                repo.get_contents(path, ref=branch)
            except UnknownObjectException as err:
                raise ValueError(
                    f"ocp-build-data branch {branch} has no {path}; add the golang builder metadata first"
                ) from err

    async def run(self):
        try:
            await kinit()
        except ChildProcessError as err:
            _LOGGER.error("Failed initializing Kerberos credentials")
            raise RuntimeError("Failed initializing Kerberos credentials") from err

        if self.ocp_version:
            go_version, el_nvr_map = extract_and_validate_golang_nvrs(self.ocp_version, self.go_nvrs)
        else:
            go_version, el_nvr_map = parse_golang_nvrs(self.go_nvrs, ALL_GOLANG_EL_VERSIONS)
        build_major_minor = extract_major_minor(go_version, "golang build version")
        _LOGGER.info(f'Golang version detected: {go_version}')
        _LOGGER.info(f'NVRs by rhel version: {el_nvr_map}')
        self._resolve_targets(build_major_minor, el_nvr_map.keys())
        process_builder_images = self._builds_builder_images()
        # Only checks that assemblies are enabled here; per-el builder image metadata is
        # validated later, once we know which el versions actually need a builder rebuild.
        self._validate_golang_branch(go_version, ())
        rpm_nvrs = {el_v: nvr for el_v, nvr in el_nvr_map.items() if self.el_targets[el_v].rpm_versions}
        scoped_nvrs = {el_v: nvr for el_v, nvr in el_nvr_map.items() if el_v not in rpm_nvrs}

        self._slack_client.bind_channel(self.ocp_version or "#art-release")
        running_in_jenkins = os.environ.get('BUILD_ID', False)
        if running_in_jenkins:
            title_update = (
                f" {go_version} - el{list(el_nvr_map.keys())}"
                f" - {self.build_system} - {self.assembly} - {self._plashet_hosts_summary()}"
            )
            if self.ocp_version:
                title_update = f" {self.ocp_version} -{title_update}"
            if self.dry_run:
                title_update += ' [dry-run]'
            jenkins.init_jenkins()
            jenkins.update_title(title_update)
        external_repos_msg = " using golang RPMs from external repos" if self.external_golang_rpms else ""
        await self._slack_client.say_in_thread(
            f":construction: Updating golang {go_version} ({self._roles_summary()}) "
            f"(building {self.assembly} images on {self.build_system}: {self._plashet_hosts_summary()}"
            f"{external_repos_msg}) :construction:"
        )

        if self.external_golang_rpms:
            _LOGGER.warning(
                "Using golang RPMs from external repos. Skipping tagging and availability checks. "
                "Ensure external repos are enabled in golang-builder image metadata config."
            )
            await self._slack_client.say_in_thread(
                ":warning: Using golang RPMs from external repos. Skipping tagging and availability checks."
            )
        else:
            if rpm_nvrs and not self.is_production_assembly:
                message = (
                    f"--assembly {self.assembly} is not the stream assembly: skipping buildroot tagging for the RPM "
                    f"buildroots of {', '.join(self.rpm_versions)}. Building plashets with the NVRs forced in instead."
                )
                _LOGGER.info(message)
                await self._slack_client.say_in_thread(message)
                self._require_signing_tags(rpm_nvrs)
                await self._build_go_scoped_plashets(go_version, rpm_nvrs)
            elif rpm_nvrs:
                self._require_signing_tags(rpm_nvrs)
                await self._sign_golang_rpms(rpm_nvrs)
                cannot_proceed = not all(
                    await asyncio.gather(
                        *[
                            self.process_build(el_v, nvr, ocp_version)
                            for ocp_version in self.rpm_versions
                            for el_v, nvr in rpm_nvrs.items()
                            if ocp_version in self.el_targets[el_v].rpm_versions
                        ]
                    )
                )
                if cannot_proceed:
                    raise ValueError(
                        'Cannot proceed until all builds are tagged and available, did you forget check TAG_BUILD?'
                    )
                message = "All golang RPM builds are tagged and available in their RPM buildroots: " + "; ".join(
                    f"el{el_v} {', '.join(self.el_targets[el_v].rpm_versions)}" for el_v in sorted(rpm_nvrs)
                )
                _LOGGER.info(message)
                await self._slack_client.say_in_thread(message)

                # Build plashets for golang RPMs before building images, forcing the exact NVRs that
                # process_build just validated rather than re-reading the override tag, which could have
                # changed concurrently while process_build was polling for availability.
                await self._build_golang_plashets(go_version, rpm_nvrs.keys(), override_nvrs=rpm_nvrs)
            if scoped_nvrs:
                message = (
                    f"No OCP version that supports el{sorted(scoped_nvrs)} uses golang {build_major_minor} as its RPM "
                    f"buildroot; no buildroot tag will be changed for el{sorted(scoped_nvrs)}."
                )
                if self.tag_builds:
                    message += " --tag-builds does not apply to them."
                _LOGGER.info(message)
                await self._slack_client.say_in_thread(message)

        # Check if openshift-golang-builder image builds exist for the provided compiler builds
        brew_nvrs = {}
        konflux_records: dict[int, KonfluxBuildRecord] = {}
        if process_builder_images and not self.force_image_build:
            if self.build_system in ['both', 'brew']:
                brew_nvrs = self.get_existing_builders_brew(el_nvr_map, go_version)
            if self.build_system in ['both', 'konflux']:
                konflux_records = await self.get_existing_builders_konflux(el_nvr_map, go_version)

        # Determine which rhel versions need builds
        brew_missing = (
            el_nvr_map.keys() - brew_nvrs.keys()
            if process_builder_images and self.build_system in ['both', 'brew']
            else set()
        )
        konflux_missing = (
            el_nvr_map.keys() - konflux_records.keys()
            if process_builder_images and self.build_system in ['both', 'konflux']
            else set()
        )

        if process_builder_images and (brew_missing or konflux_missing):
            self._validate_golang_branch(go_version, brew_missing | konflux_missing)

        if brew_missing or konflux_missing:
            missing_els = brew_missing | konflux_missing
            if not self.external_golang_rpms:
                for el_v in missing_els:
                    self.verify_golang_builder_repo(el_v, go_version)
                missing_scoped = {el_v: scoped_nvrs[el_v] for el_v in sorted(missing_els) if el_v in scoped_nvrs}
                if missing_scoped:
                    self._require_signing_tags(missing_scoped)
                    await self._build_go_scoped_plashets(go_version, missing_scoped)

            # Rebase and build missing images
            build_targets = []  # list of (label, coroutine)
            if self.build_system in ['both', 'brew'] and brew_missing:
                build_targets.extend(
                    (
                        f"RHEL {el_v} (brew)",
                        self._rebase_and_build_brew(el_v, go_version, el_nvr_map[el_v]),
                    )
                    for el_v in sorted(brew_missing)
                )
            if self.build_system in ['both', 'konflux'] and konflux_missing:
                build_targets.extend(
                    (
                        f"RHEL {el_v} (konflux)",
                        self._rebase_and_build_konflux(el_v, go_version, el_nvr_map[el_v]),
                    )
                    for el_v in sorted(konflux_missing)
                )
            if build_targets:
                labels, coros = zip(*build_targets)
                results = await asyncio.gather(*coros, return_exceptions=True)
                succeeded = [label for label, r in zip(labels, results) if not isinstance(r, Exception)]
                failed = [(label, r) for label, r in zip(labels, results) if isinstance(r, Exception)]

                summary = "\n".join(
                    ["Image build summary:"]
                    + [f"  ✅ {label}: succeeded" for label in succeeded]
                    + [f"  ❌ {label}: FAILED - {err}" for label, err in failed]
                )
                _LOGGER.info(summary)

                if failed:
                    raise RuntimeError(f"{len(failed)}/{len(build_targets)} image build(s) failed:\n{summary}")

            # Now all builders should be available, fetch again
            if self.build_system in ['both', 'brew']:
                brew_nvrs = self.get_existing_builders_brew(el_nvr_map, go_version)
            if self.build_system in ['both', 'konflux']:
                konflux_records = await self.get_existing_builders_konflux(el_nvr_map, go_version)

            brew_still_missing = (
                el_nvr_map.keys() - brew_nvrs.keys() if self.build_system in ['both', 'brew'] else set()
            )
            konflux_still_missing = (
                el_nvr_map.keys() - konflux_records.keys() if self.build_system in ['both', 'konflux'] else set()
            )
            if brew_still_missing or konflux_still_missing:
                error_parts = []
                if brew_still_missing:
                    error_parts.append(f'Brew: {brew_still_missing}')
                if konflux_still_missing:
                    error_parts.append(f'Konflux: {konflux_still_missing}')
                error_msg = f'Failed to find existing builder(s) for rhel version(s): {", ".join(error_parts)}'
                if self.external_golang_rpms:
                    error_msg += (
                        '. When using --external-golang-rpms, ensure the external repo is enabled '
                        'in the enabled_repos section of golang-builder image metadata config.'
                    )
                raise ValueError(error_msg)

        if konflux_records:
            builder_message = "Golang builders:\n" + "\n".join(
                f"  - RHEL {el_v}: {record.nvr}" for el_v, record in sorted(konflux_records.items())
            )
            _LOGGER.info(builder_message)
            await self._slack_client.say_in_thread(builder_message)

        if not self.is_production_assembly:
            _LOGGER.info("Skipping Golang bug updates for the test assembly")
        elif not self.roles:
            _LOGGER.info("Skipping Golang bug updates: no active OCP version uses golang %s", build_major_minor)
        else:
            ocp_versions = sorted(self.roles, key=ocp_version_key)
            failed = []
            for ocp_version in ocp_versions:
                try:
                    await move_golang_bugs(
                        ocp_version=ocp_version,
                        cves=self.cves,
                        nvrs=self.go_nvrs if self.cves else None,
                        components=[GOLANG_BUILDER_CVE_COMPONENT],
                        force_update_tracker=self.force_update_tracker,
                        dry_run=self.dry_run,
                    )
                except Exception as err:
                    _LOGGER.error("Moving golang bugs for OCP %s failed: %s", ocp_version, err)
                    failed.append((ocp_version, err))
            if failed:
                raise RuntimeError(
                    f"Moving golang bugs failed for {len(failed)}/{len(ocp_versions)} OCP version(s): "
                    f"{', '.join(ocp_version for ocp_version, _ in failed)}"
                )
        await self._slack_client.say_in_thread(
            f":white_check_mark: Updating golang {go_version} assembly {self.assembly} complete."
        )

    async def process_build(self, el_v, nvr, ocp_version):
        """Make nvr the latest golang build in the rhaos-<ocp_version>-rhel-<el_v>-build RPM buildroot.

        :param el_v: RHEL major version
        :param nvr: golang NVR
        :param ocp_version: OCP version whose RPM buildroot uses this golang major.minor
        """
        if not is_latest(ocp_version, el_v, nvr, self.koji_session):
            if not self.tag_builds:
                return False
            await self.tag_build(el_v, nvr, ocp_version)

        # retry 5 times to request repo regen and check availability,
        # which can take around 5 hours in worst case, before giving up and raise error
        for _ in range(5):
            if await is_available(ocp_version, el_v, nvr):
                return True
            await self.request_repo(el_v, nvr, ocp_version)
            if self.dry_run:
                return True

        if await is_available(ocp_version, el_v, nvr):
            return True

        _LOGGER.warning("build not available after 5 hours")
        return False

    @retry(
        retry=retry_if_exception_type(ChildProcessError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=30, min=30, max=60),
        before_sleep=before_sleep_log(_LOGGER, logging.WARNING),
        reraise=True,
    )
    async def request_repo(self, el_v, nvr, ocp_version):
        build_tag = f'rhaos-{ocp_version}-rhel-{el_v}-build'
        # --request triggers a repo regen (like regen-repo) and waits for it to complete.
        # Not using --timeout because it can be unreliable
        # wait for 1hr
        cmd = f'brew wait-repo {build_tag} --build={nvr} --request --verbose'
        if self.dry_run:
            _LOGGER.info(f"[DRY RUN] Would have run `{cmd}`")
            return
        await exectools.cmd_assert_async(cmd, log_stdout=True, timeout=3600)

    def brew_login(self):
        if not self.koji_session.logged_in:
            _LOGGER.info("user logged out from session, login again")
            self.koji_session.gssapi_login()

    async def tag_build(self, el_v, nvr, ocp_version):
        build_major_minor = extract_major_minor(parse_nvr(nvr)['version'], "golang build version")
        build_tag = f'rhaos-{ocp_version}-rhel-{el_v}-override'
        target = self.el_targets.get(el_v)
        el_rpm_versions = list(target.rpm_versions) if target else []
        if ocp_version not in el_rpm_versions or build_major_minor != self._rpm_buildroot_major_minor:
            raise RuntimeError(
                f"Refusing to tag {nvr} into {build_tag}: openshift-{ocp_version} is not an el{el_v} RPM buildroot "
                f"for golang {build_major_minor} (el{el_v} RPM buildroots of golang "
                f"{self._rpm_buildroot_major_minor}: {el_rpm_versions})"
            )
        self.brew_login()
        builds_to_tag = [nvr]
        if el_v == 8:
            rhel8_module_tag = self.get_module_tag(nvr, el_v)
            if rhel8_module_tag:
                latest_rhel8_builds = self.koji_session.listTagged(rhel8_module_tag, latest=True, inherit=True)
                # need to tag delve go-toolset golang 3 module builds
                builds_to_tag = [b['nvr'] for b in latest_rhel8_builds]
        for build in builds_to_tag:
            if self.dry_run:
                _LOGGER.info(f"[DRY RUN] Would have tagged {build} into {build_tag}")
                continue
            self.koji_session.tagBuild(build_tag, build)
            _LOGGER.info(f"Tagged {build} with {build_tag} tag")
            await self._slack_client.say_in_thread(f"Tagged {build} with {build_tag} tag")

    async def ensure_signed(self, el_v, nvr):
        target = self.el_targets.get(el_v)
        if target is None:
            raise RuntimeError(
                f"Refusing to sign {nvr}: no OCP version was resolved for the el{el_v} golang signing tag"
            )
        if not self.is_production_assembly:
            _LOGGER.info("Skipping signing for non-stream assembly %s", self.assembly)
            return

        parsed = parse_nvr(nvr)
        if self.is_rpm_signed(parsed):
            _LOGGER.info(f"{nvr} is already signed")
            return

        signing_tag = f'rhaos-{target.plashet_version}-rhel-{el_v}-golang'
        if any(tag['name'] == signing_tag for tag in self.koji_session.listTags(build=nvr)):
            _LOGGER.info(f"{nvr} is already in {signing_tag}, waiting for auto-signing")
            return
        self.brew_login()
        if self.dry_run:
            _LOGGER.info(f"[DRY RUN] Would have tagged {nvr} into {signing_tag} for auto-signing")
        else:
            self.koji_session.tagBuild(signing_tag, nvr)
            _LOGGER.info(f"Tagged {nvr} into {signing_tag} for auto-signing")
            await self._slack_client.say_in_thread(f"Tagged {nvr} into {signing_tag} for auto-signing")
            # Polling for the signed RPM to appear in brewroot is handled by the plashet build

    async def ensure_plashet_packages_signed(self, el_v):
        """
        The golang plashet requires every package it includes to be signed, not only golang.
        Send the latest build of each companion package (e.g. goversioninfo) for auto-signing too.

        :param el_v: RHEL major version of the golang plashet
        """
        if not self.is_production_assembly:
            return
        major, minor = self.el_targets[el_v].plashet_version.split('.')
        plashet = plashet_config_for_major_minor(major, minor).get(f"rhel-{el_v}-golang-rpms")
        if not plashet:
            return
        for package in plashet.get("include_packages", []):
            if package == "golang":
                continue
            for build in self.koji_session.listTagged(plashet["tag"], package=package, latest=True, inherit=True):
                await self.ensure_signed(el_v, build["nvr"])

    @staticmethod
    def is_rpm_signed(parsed_nvr):
        brewroot = Path('/mnt/redhat/brewroot')
        build_path = brewroot / 'packages' / parsed_nvr['name'] / parsed_nvr['version'] / parsed_nvr['release']
        for key in KNOWN_SIGNING_KEYS:
            if (build_path / 'data' / 'signed' / key).exists():
                return True
        return False

    async def _sign_golang_rpms(self, el_nvr_map: dict[int, str]) -> None:
        """Send the golang builds and their plashet companion packages for auto-signing.

        :param el_nvr_map: {rhel major version: golang NVR}
        """
        for el_v, nvr in sorted(el_nvr_map.items()):
            await self.ensure_signed(el_v, nvr)
            await self.ensure_plashet_packages_signed(el_v)

    async def _build_go_scoped_plashets(self, go_version: str, el_nvr_map: dict[int, str]) -> None:
        """Build golang plashets with the given NVRs forced in, without tagging them.

        :param go_version: golang version, e.g. 1.25.14
        :param el_nvr_map: {rhel major version: golang NVR}
        """
        if self.is_production_assembly:
            await self._sign_golang_rpms(el_nvr_map)
        else:
            unsigned = [nvr for _, nvr in sorted(el_nvr_map.items()) if not self.is_rpm_signed(parse_nvr(nvr))]
            if unsigned:
                raise ValueError(
                    f"--assembly {self.assembly} needs {unsigned} to be signed already: golang plashets require "
                    "signed RPMs and signing is only requested for the stream assembly."
                )
        hosts = ", ".join(
            f"el{el_v} {self.el_targets[el_v].plashet_prefix} on OCP {self.el_targets[el_v].plashet_version}"
            for el_v in sorted(el_nvr_map)
        )
        message = (
            f"Building golang {go_version} plashets ({hosts}) with "
            f"{[nvr for _, nvr in sorted(el_nvr_map.items())]} forced in. Nothing is tagged."
        )
        _LOGGER.info(message)
        await self._slack_client.say_in_thread(message)
        await self._build_golang_plashets(go_version, el_nvr_map.keys(), override_nvrs=el_nvr_map)

    async def _build_golang_plashets(
        self,
        go_version,
        el_versions,
        override_nvrs: dict[int, str] | None = None,
    ):
        """Build the golang RPM plashets the golang builder images install from.

        :param go_version: golang version, e.g. 1.25.14
        :param el_versions: RHEL major versions to build plashets for
        :param override_nvrs: golang NVR per RHEL version to force into the plashet instead of the brew tag content.
            Each RHEL version is built on its own plashet OCP version from self.el_targets; plashets.py picks the
            shared or go-scoped slug from that version's group config.
        """
        go_v = ".".join(go_version.split(".")[:2])
        _LOGGER.info("Building golang plashets for go %s, RHEL versions: %s", go_v, list(el_versions))

        for el_v in el_versions:
            group = self.GOLANG_DATA_BRANCH
            repo_name = f"rhel-{el_v}-golang-rpms"
            el_override_nvrs = [override_nvrs[el_v]] if override_nvrs else None
            _LOGGER.info("Triggering plashet build for group=%s, repo=%s", group, repo_name)
            await self._slack_client.say_in_thread(f"Building golang plashet: group={group}, repo={repo_name}")

            result = jenkins.start_build_plashets(
                group=group,
                release=default_release_suffix(),
                assembly=self.assembly,
                repos=[repo_name],
                version=self.el_targets[el_v].plashet_version,
                block_until_complete=True,
                dry_run=self.dry_run,
                data_path=self.data_path,
                data_gitref=self.data_gitref,
                override_nvrs=el_override_nvrs,
            )
            if result != "SUCCESS":
                raise RuntimeError(f"Plashet build for {group} failed with result: {result}")
            _LOGGER.info("Plashet build complete for %s", group)

    def get_existing_builders_brew(self, el_nvr_map, go_version):
        component = GOLANG_BUILDER_CVE_COMPONENT
        _LOGGER.info(
            "Checking if %s %s builds exist in Brew for given golang builds",
            component,
            self.assembly,
        )
        package_info = self.koji_session.getPackage(component)
        if not package_info:
            raise IOError(f'Cannot find brew package info for {component}')
        package_id = package_info['id']
        builder_nvrs = {}
        for el_v, go_nvr in el_nvr_map.items():
            pattern = f"{component}-v{go_version}-*el{el_v}*"
            builds = self.koji_session.listBuilds(
                packageID=package_id,
                state=BuildStates.COMPLETE.value,
                pattern=pattern,
                queryOpts={'limit': 50, 'order': '-creation_event_id'},
            )
            for build in builds:
                if not self._existing_build_matches_assembly(build['release']):
                    continue
                # `elliottutil.get_golang_container_nvrs` uses p-flag to determine the build system.
                # However, our existing golang-builders may not have p-flags.
                # Here we are safe to looking at only Brew builds.
                go_nvr_map = elliottutil.get_golang_container_nvrs_brew(
                    [(build['name'], build['version'], build['release'])],
                    _LOGGER,
                )  # {'1.20.12-2.el9_3': {('openshift-golang-builder-container', 'v1.20.12',
                # '202403212137.el9.g144a3f8.el9')}}
                builder_go_vr = list(go_nvr_map.keys())[0]
                if builder_go_vr in go_nvr:
                    _LOGGER.info(f"Found existing builder image: {build['nvr']} built with {go_nvr}")
                    builder_nvrs[el_v] = build['nvr']
                    break
        return builder_nvrs

    async def get_existing_builders_konflux(
        self, el_nvr_map: dict[int, str], go_version: str
    ) -> dict[int, KonfluxBuildRecord]:
        """
        Check if openshift-golang-builder builds exist in Konflux for the provided compiler builds.
        Similar to get_existing_builders_brew but queries KonfluxDb instead of Brew.
        Returns {el_v: KonfluxBuildRecord} so callers have access to image_pullspec.
        """
        _LOGGER.info(
            "Checking if %s %s builds exist in Konflux for given golang builds",
            GOLANG_BUILDER_IMAGE_NAME,
            self.assembly,
        )

        extra_patterns = {'nvr': f"{GOLANG_BUILDER_CVE_COMPONENT}-v{go_version}"}
        builder_names_by_el = {
            el_v: (self.get_golang_image_key(el_v, go_version), GOLANG_BUILDER_IMAGE_NAME) for el_v in el_nvr_map
        }

        async def find_builder(el_v: int) -> KonfluxBuildRecord | None:
            expected_go_nvr = el_nvr_map[el_v]
            for builder_name in builder_names_by_el[el_v]:
                # The unified golang branch records assembly-qualified builds.
                # Stream lookup falls back to an unqualified legacy query so builds
                # created before assemblies were enabled remain reusable.
                assembly_candidates: list[str | None]
                assembly_candidates = [self.assembly, None] if self.is_production_assembly else [self.assembly]
                for assembly_filter in assembly_candidates:
                    where = {
                        "name": builder_name,
                        "el_target": f'el{el_v}',
                        "artifact_type": str(ArtifactType.IMAGE),
                        "outcome": str(KonfluxBuildOutcome.SUCCESS),
                        "engine": str(Engine.KONFLUX),
                    }
                    if assembly_filter is not None:
                        where["assembly"] = assembly_filter
                    build_records = self.konflux_db.search_builds_by_fields(
                        where=where,
                        extra_patterns=extra_patterns,
                        limit=50,
                    )
                    async for build_record in build_records:
                        build_record = cast(KonfluxBuildRecord, build_record)
                        build_release = parse_nvr(build_record.nvr)["release"]
                        if assembly_filter is None and not self._existing_build_matches_assembly(build_release):
                            # An unqualified query may return records from other
                            # assemblies. Legacy compatibility is stream-only.
                            continue
                        go_nvr_map = elliottutil.get_golang_container_nvrs_for_konflux_record(
                            [build_record],
                            _LOGGER,
                            exact=True,
                        )
                        if not go_nvr_map:
                            _LOGGER.warning("Could not determine installed Golang RPM for %s", build_record.nvr)
                            continue
                        actual_go_nvr, _ = next(iter(go_nvr_map.items()))
                        if actual_go_nvr != expected_go_nvr:
                            _LOGGER.warning(
                                "Installed golang rpm in %s is different from the expected one: %s != %s",
                                build_record.nvr,
                                actual_go_nvr,
                                expected_go_nvr,
                            )
                            continue
                        _LOGGER.info(
                            "Found existing builder image in Konflux: %s built with %s (record name: %s, assembly: %s)",
                            build_record.nvr,
                            expected_go_nvr,
                            builder_name,
                            assembly_filter or "legacy stream",
                        )
                        return build_record
            return None

        build_records = await asyncio.gather(*(find_builder(el_v) for el_v in el_nvr_map))
        return {el_v: build_record for el_v, build_record in zip(el_nvr_map, build_records) if build_record is not None}

    async def _rebase_brew(self, el_v, go_version, go_nvr: str):
        _LOGGER.info("Rebasing for Brew...")
        group, image_key = self._get_doozer_group_and_image(el_v, go_version)
        version = f"v{go_version}"
        release = default_release_suffix()
        cmd = [
            "doozer",
            f"--working-dir={self._doozer_working_dir}-brew-{el_v}",
            "--build-system=brew",
        ]
        cmd.extend(self._get_doozer_assembly_args())
        if self.data_path:
            cmd.append(f"--data-path={self.data_path}")
        cmd.extend(self._get_doozer_var_args(el_v))
        cmd.extend(
            [
                "--group",
                group,
                "-i",
                image_key,
                "images:rebase",
                "--version",
                version,
                "--release",
                release,
                "--extra-label",
                f"{GOLANG_NVR_LABEL}={go_nvr}",
                "--message",
                f"bumping to {version}-{release}",
            ]
        )
        if not self.dry_run:
            cmd.append("--push")
        await exectools.cmd_assert_async(cmd, env=self._doozer_env_vars, log_stdout=True)

    async def _build_brew(self, el_v, go_version):
        _LOGGER.info("Building on Brew...")
        group, image_key = self._get_doozer_group_and_image(el_v, go_version)
        cmd = [
            "doozer",
            f"--working-dir={self._doozer_working_dir}-brew-{el_v}",
            "--build-system=brew",
        ]
        cmd.extend(self._get_doozer_assembly_args())
        if self.data_path:
            cmd.append(f"--data-path={self.data_path}")
        cmd.extend(self._get_doozer_var_args(el_v))
        cmd.extend(
            [
                "--group",
                group,
                "-i",
                image_key,
                "images:build",
                "--repo-type",
                "unsigned",
                "--push-to-defaults",
            ]
        )
        if self.dry_run:
            cmd.append("--dry-run")
        if self.scratch:
            cmd.append("--scratch")
        await exectools.cmd_assert_async(cmd, env=self._doozer_env_vars, log_stdout=True)

    async def _rebase_and_build_brew(self, el_v, go_version, go_nvr: str):
        await self._rebase_brew(el_v, go_version, go_nvr)
        await self._build_brew(el_v, go_version)

    async def _rebase_konflux(self, el_v, go_version, go_nvr: str):
        """Rebase golang-builder image for Konflux"""
        _LOGGER.info("Rebasing for Konflux...")
        group, image_key = self._get_doozer_group_and_image(el_v, go_version)
        version = f"v{go_version}"
        release = default_release_suffix()
        cmd = [
            "doozer",
            f"--working-dir={self._doozer_working_dir}-konflux-{el_v}",
            "--build-system=konflux",
        ]
        cmd.extend(self._get_doozer_assembly_args())
        if self.data_path:
            cmd.append(f"--data-path={self.data_path}")
        cmd.extend(self._get_doozer_var_args(el_v))
        cmd.extend(
            [
                "--group",
                group,
                "-i",
                image_key,
                "beta:images:konflux:rebase",
                "--version",
                version,
                "--release",
                release,
                "--extra-label",
                f"{GOLANG_NVR_LABEL}={go_nvr}",
                "--message",
                f"bumping to {version}-{release}",
            ]
        )
        if self.network_mode:
            cmd.extend(["--network-mode", self.network_mode])
        if not self.dry_run:
            cmd.append("--push")
        await exectools.cmd_assert_async(cmd, env=self._doozer_env_vars)

    async def _build_konflux(self, el_v, go_version):
        """Build golang-builder image on Konflux"""
        _LOGGER.info("Building on Konflux...")
        group, image_key = self._get_doozer_group_and_image(el_v, go_version)
        konflux_namespace = resolve_konflux_namespace_by_product("ocp")
        cmd = [
            "doozer",
            f"--working-dir={self._doozer_working_dir}-konflux-{el_v}",
            "--build-system=konflux",
        ]
        cmd.extend(self._get_doozer_assembly_args())
        if self.data_path:
            cmd.append(f"--data-path={self.data_path}")
        cmd.extend(self._get_doozer_var_args(el_v))
        cmd.extend(
            [
                "--group",
                group,
                "-i",
                image_key,
                "beta:images:konflux:build",
                f"--konflux-namespace={konflux_namespace}",
                "--skip-ec-verify",
            ]
        )
        if self.kubeconfig:
            cmd.extend(['--konflux-kubeconfig', self.kubeconfig])
        if self.network_mode:
            cmd.extend(["--network-mode", self.network_mode])
        if self.dry_run:
            cmd.append("--dry-run")
        await exectools.cmd_assert_async(cmd, env=self._doozer_env_vars, log_stdout=True)

    async def _rebase_and_build_konflux(self, el_v, go_version, go_nvr: str):
        """Rebase and build golang-builder image on Konflux"""
        await self._rebase_konflux(el_v, go_version, go_nvr)
        await self._build_konflux(el_v, go_version)

    GOLANG_DATA_BRANCH = 'golang'

    @staticmethod
    def get_golang_image_key(el_v, go_version):
        major_go, minor_go, _ = go_version.split('.')
        go_v = f"{major_go}-{minor_go}"
        return f'{GOLANG_BUILDER_IMAGE_NAME}-{go_v}.rhel{el_v}'

    def _get_doozer_var_args(self, el_v: int) -> list[str]:
        """
        :param el_v: RHEL major version of the golang builder image
        """
        target = self.el_targets[el_v]
        ocp_major, ocp_minor = target.plashet_version.split('.')
        return [
            '--var',
            f'MAJOR={ocp_major}',
            '--var',
            f'MINOR={ocp_minor}',
            '--var',
            f'GOLANG_PLASHET_PREFIX={target.plashet_prefix}',
        ]

    def _get_doozer_group_and_image(self, el_v, go_version):
        group = self.GOLANG_DATA_BRANCH
        image_key = self.get_golang_image_key(el_v, go_version)
        if self.data_gitref:
            group += f'@{self.data_gitref}'
        return group, image_key

    def verify_golang_builder_repo(self, el_v, go_version):
        default_branch = self.GOLANG_DATA_BRANCH
        filename = 'group.yml'

        repo, branch = self._get_ocp_build_data_repo_and_branch(default_branch)
        content = repo.get_contents(filename, ref=branch)
        group_config = yaml.load(content.decoded_content)

        golang_repo = f'rhel-{el_v}-golang-rpms'
        if golang_repo not in group_config['repos']:
            raise ValueError(
                f"Did not find {golang_repo} defined at "
                f"https://github.com/openshift-eng/ocp-build-data/blob/{branch}/{filename}. If it's with a different "
                "name please correct it."
            )

        target = self.el_targets[el_v]
        ocp_major, ocp_minor = target.plashet_version.split('.')
        content_repo_url_suffix = self.get_content_repo_url_suffix(el_v)
        err = False
        for arch, template_url in group_config['repos'][golang_repo]['conf']['baseurl'].items():
            expected_suffix = f'{content_repo_url_suffix}/{arch}/os/'
            actual_url = template_url.format(
                MAJOR=ocp_major,
                MINOR=ocp_minor,
                runtime_assembly=self.assembly,
                GOLANG_PLASHET_PREFIX=target.plashet_prefix,
            )
            if not actual_url.endswith(expected_suffix):
                err = True
                _LOGGER.error(f"{expected_suffix} not found in URL {actual_url}")

        if err:
            raise ValueError(
                f"Content repo URLs for {golang_repo} in {branch} do not look correct. "
                f"Check MAJOR/MINOR vars, the {{runtime_assembly}} segment (expected assembly: {self.assembly}) "
                f"and the {{GOLANG_PLASHET_PREFIX}} segment (expected prefix: {target.plashet_prefix})."
            )

        _LOGGER.info(f"Builder branch {branch} has the expected content set urls")

    def get_content_repo_url_suffix(self, el_v):
        target = self.el_targets[el_v]
        return f'/pub/RHOCP/plashets/{target.plashet_version}/{self.assembly}/{target.plashet_prefix}-el{el_v}/latest'

    def get_module_tag(self, nvr, el_v) -> str:
        tags = [t['name'] for t in self.koji_session.listTags(build=nvr)]
        prefix = f'module-go-toolset-rhel{el_v}-'
        return next((t for t in tags if t.startswith(prefix) and not t.endswith('-build')), None)


@cli.command('update-golang')
@click.option(
    '--ocp-version',
    required=False,
    default=None,
    help='Target exactly this OCP version (e.g. 4.18) for RPM tagging, signing, plashets and tracker bugs, using its '
    'group.yml GO_RPM_BUILDROOT (else GO_LATEST) whatever its software_lifecycle phase. Use it for extended-support '
    'versions. Without it, targets are every openshift-X.Y branch in pre-release, signing or release phase.',
)
@click.option('--scratch', is_flag=True, default=False, help='Build images in scratch mode')
@click.option('--art-jira', required=True, help='Related ART Jira ticket e.g. ART-1234')
@click.option(
    '--cves',
    help='CVEs that are confirmed to be fixed in all given golang nvrs (comma separated). '
    'This will be used to fetch relevant Tracker bugs and move them to ON_QA state if '
    'determined to be fixed (nightly is found containing fixed builds). e.g. CVE-2024-1234',
)
@click.option(
    '--force-update-tracker',
    is_flag=True,
    default=False,
    help='Force update found tracker bugs for the given CVEs, even if the latest nightly is not found containing fixed builds',
)
@click.option('--confirm', is_flag=True, default=False, help='Confirm to proceed with rebase and build')
@click.option(
    '--tag-builds',
    is_flag=True,
    default=False,
    help='Tag the golang NVRs into the rhaos-X.Y-rhel-N-override tag of every active OCP version whose group.yml '
    'GO_RPM_BUILDROOT (or GO_LATEST when unset) matches their golang major.minor. Other versions are never tagged. '
    'With --ocp-version, only that version is tagged, and only when its RPM buildroot matches.',
)
@click.argument('go_nvrs', metavar='GO_NVRS...', nargs=-1, required=True)
@click.option(
    '--force-image-build', is_flag=True, default=False, help='Rebuild golang builder image regardless of if one exists'
)
@click.option(
    '--build-system',
    type=click.Choice(['brew', 'konflux', 'both'], case_sensitive=False),
    default='konflux',
    help='Build system to use for golang-builder images (brew, konflux, or both). Test assemblies require Konflux. Defaults to konflux.',
)
@click.option("--kubeconfig", required=False, help="Path to kubeconfig file to use for Konflux cluster connections")
@click.option(
    '--data-path',
    required=False,
    default=constants.OCP_BUILD_DATA_URL,
    help='ocp-build-data fork to use (e.g. assembly definition in your own fork)',
)
@click.option('--data-gitref', required=False, default='', help='Doozer data path git [branch / tag / sha] to use')
@click.option(
    '--skip-pr',
    is_flag=True,
    default=False,
    hidden=True,
    help='Deprecated and ignored: update-golang no longer opens ocp-build-data PRs.',
)
@click.option(
    '--external-golang-rpms',
    is_flag=True,
    default=False,
    help='Use golang RPMs from external repos (not tagged in rhaos build tags). Skips tagging and availability checks. Defaults to False.',
)
@click.option(
    '--network-mode',
    type=click.Choice(['hermetic', 'internal-only', 'open']),
    default=None,
    help='Override network mode for Konflux builds. Takes precedence over image and group config settings.',
)
@click.option(
    '--assembly',
    type=click.Choice(GOLANG_ASSEMBLIES, case_sensitive=False),
    default=DEFAULT_GOLANG_ASSEMBLY,
    show_default=True,
    help='Stream-type assembly to use for golang builder operations.',
)
@click.option(
    '--bump-go-latest',
    '--major-bump',
    'bump_go_latest',
    is_flag=True,
    default=False,
    hidden=True,
    help='Deprecated and ignored: change GO_LATEST or GO_RPM_BUILDROOT in ocp-build-data instead.',
)
@pass_runtime
@click_coroutine
async def update_golang(
    runtime: Runtime,
    ocp_version: str,
    scratch: bool,
    art_jira: str,
    cves: str,
    force_update_tracker: bool,
    confirm: bool,
    tag_builds: bool,
    go_nvrs: List[str],
    force_image_build: bool,
    build_system: str,
    kubeconfig: str,
    data_path: str,
    data_gitref: str,
    skip_pr: bool,
    external_golang_rpms: bool,
    network_mode: str | None,
    assembly: str,
    bump_go_latest: bool,
):
    for flag, value in (('--skip-pr', skip_pr), ('--bump-go-latest', bump_go_latest)):
        if value:
            _LOGGER.warning(
                "%s is deprecated and ignored: change GO_LATEST or GO_RPM_BUILDROOT in ocp-build-data instead", flag
            )
    if scratch and build_system != 'brew':
        raise click.BadParameter('--scratch only applies to Brew image builds; pass --build-system=brew')
    if ocp_version and not re.fullmatch(r"\d+\.\d+", ocp_version):
        raise click.BadParameter(f'Invalid OCP version: {ocp_version}', param_hint='--ocp-version')
    if not runtime.dry_run and not confirm:
        _LOGGER.info('--confirm is not set, running in dry-run mode')
        runtime.dry_run = True
    cves_list = cves.split(',') if cves else None
    if force_update_tracker and not cves_list:
        raise ValueError('CVEs must be provided with --force-update-tracker')
    if network_mode and build_system == 'brew':
        raise click.BadParameter('--network-mode only applies when --build-system is "konflux" or "both".')
    if assembly == "test" and build_system in ("brew", "both"):
        _LOGGER.error(BREW_TEST_ASSEMBLY_UNSUPPORTED)
        raise click.BadParameter(BREW_TEST_ASSEMBLY_UNSUPPORTED, param_hint='--build-system')
    pipeline = UpdateGolangPipeline(
        runtime=runtime,
        cves=cves_list,
        force_update_tracker=force_update_tracker,
        go_nvrs=go_nvrs,
        art_jira=art_jira,
        tag_builds=tag_builds,
        scratch=scratch,
        force_image_build=force_image_build,
        build_system=build_system,
        kubeconfig=kubeconfig,
        data_path=data_path,
        data_gitref=data_gitref,
        external_golang_rpms=external_golang_rpms,
        network_mode=network_mode,
        assembly=assembly,
        ocp_version=ocp_version,
    )
    await pipeline.run()
