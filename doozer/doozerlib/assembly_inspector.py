import asyncio
import json
import re
from typing import TYPE_CHECKING, Any, Dict, List, Optional, cast

import artcommonlib.util as artutil
from aiohttp import ClientResponseError
from artcommonlib import exectools
from artcommonlib.arch_util import brew_arch_for_go_arch, go_arch_for_brew_arch
from artcommonlib.assembly import (
    AssemblyIssue,
    AssemblyIssueCode,
    AssemblyTypes,
    assembly_basis,
    assembly_permits,
    assembly_rhcos_config,
    assembly_type,
)
from artcommonlib.konflux.package_rpm_finder import PackageRpmFinder
from artcommonlib.rhcos import RhcosMissingContainerException, get_container_configs, is_rhcos_from_art
from artcommonlib.rpm_utils import compare_nvr, parse_nvr
from koji import ClientSession
from tenacity import RetryError, retry, retry_if_exception_type, stop_after_attempt, wait_fixed

from doozerlib import Runtime, brew
from doozerlib.build_info import BrewBuildRecordInspector, BuildRecordInspector, KonfluxBuildRecordInspector
from doozerlib.image import ImageMetadata
from doozerlib.plashet import PlashetBuilder
from doozerlib.rhcos import RHCOSBuildFinder, RHCOSBuildInspector
from doozerlib.rpm_delivery import RPMDeliveries, RPMDelivery
from doozerlib.rpmcfg import RPMMetadata
from doozerlib.source_resolver import SourceResolver
from doozerlib.util import get_nightly_pullspec

if TYPE_CHECKING:
    from doozerlib.cli.release_gen_payload import PayloadEntry


class AssemblyInspector:
    """It inspects an assembly"""

    def __init__(self, runtime: Runtime, brew_session: ClientSession = None):
        """
        :param runtime: Doozer runtime
        :param brew_session: Brew session object to use for communicating with Brew
        """
        self.runtime = runtime
        self.brew_session = brew_session

        self.assembly_rhcos_config = assembly_rhcos_config(self.runtime.releases_config, self.runtime.assembly)
        self.assembly_type: AssemblyTypes = assembly_type(self.runtime.releases_config, self.runtime.assembly)
        self._rpm_build_cache: Dict[
            int, Dict[str, Optional[Dict]]
        ] = {}  # Dict[rhel_ver] -> Dict[distgit_key] -> Optional[BuildDict]
        self._external_rpm_build_cache: Dict[
            str, Dict[str, Optional[Dict]]
        ] = {}  # Dict[tag] -> Dict[distgit_key] -> Optional[BuildDict]
        self._reference_release_cache: Dict[tuple[str, Optional[str]], Dict[str, Any]] = {}
        self._permits = assembly_permits(self.runtime.releases_config, self.runtime.group_config, self.runtime.assembly)
        self._rpm_deliveries: Dict[str, List[RPMDelivery]] = {}  # Dict[package_name] => list of RpmDelivery configs
        self._delivery_brew_tags: Dict[str, set[str]] = {}
        self._group_vars = self.runtime.group_config.vars.primitive() if self.runtime.group_config.vars else {}
        if self.runtime.group_config.rpm_deliveries:
            for delivery in RPMDeliveries.model_validate(self.runtime.group_config.rpm_deliveries.primitive()):
                if delivery.target_tag:
                    target_tag = delivery.target_tag.format(**self._group_vars)
                    for package in delivery.packages:
                        self._delivery_brew_tags.setdefault(package, set()).add(target_tag)
        self._release_build_record_inspectors: Dict[str, Optional[BuildRecordInspector]] = dict()
        self._payload_entries_for_arch: Optional[Dict[str, Dict[str, 'PayloadEntry']]] = None
        self._payload_component_for_tag: Dict[str, str] = {}
        self._missing_image_builds: List[str] = []

    async def initialize(self, lookup_mode: Optional[str] = "both", rhcos_from_payload: bool = False):
        """
        :param lookup_mode:
            None: Create a lite version without the ability to inspect Images; can be used to check
                  AssemblyIssues, fetch rhcos_builds and other defined methods
            "images": Do the lookups to enable image inspection, but expect code touching group RPMs
                      to fail (limited use case)
            "both": Do the lookups for a full inspection
        :param rhcos_from_payload: Defer resolving RHCOS until set_payload_entries receives the selected images.
            RHCOS remains in the image list and is inspected using its resolved RHCOSBuildInspector.
        """
        if lookup_mode and self.runtime.mode != lookup_mode:
            raise ValueError(f'Runtime must be initialized with "{lookup_mode}"')

        if not lookup_mode:  # do no lookups
            return
        # If an image component has a latest build, an ImageInspector associated with the image.
        rhcos_tags = (
            {container.name for container in get_container_configs(self.runtime)}
            if rhcos_from_payload and is_rhcos_from_art(self.runtime.group_config)
            else set()
        )
        for image_meta in self.runtime.get_for_release_image_metas():
            if rhcos_tags and image_meta.is_payload and image_meta.get_payload_tag_info() in rhcos_tags:
                self._release_build_record_inspectors[image_meta.distgit_key] = None
                continue
            latest_build_obj = await image_meta.get_latest_build(default=None, el_target=image_meta.branch_el_target())
            if latest_build_obj:
                self._release_build_record_inspectors[image_meta.distgit_key] = (
                    BuildRecordInspector.get_build_record_inspector(self.runtime, latest_build_obj)
                )
            else:
                self._release_build_record_inspectors[image_meta.distgit_key] = None
                self._missing_image_builds.append(image_meta.distgit_key)

        # Preprocess rpm_deliveries group config
        # This is mainly to support weekly kernel delivery
        if self.runtime.group_config.rpm_deliveries:
            # parse and validate rpm_deliveries config
            rpm_deliveries = RPMDeliveries.model_validate(self.runtime.group_config.rpm_deliveries.primitive())
            for entry in rpm_deliveries:
                packages = entry.packages
                for package in packages:
                    self._rpm_deliveries.setdefault(package, []).append(entry)

    def get_type(self) -> AssemblyTypes:
        return self.assembly_type

    def does_permit(self, issue: AssemblyIssue) -> bool:
        """
        Checks all permits for this assembly definition to see if a given issue
        is actually permitted when it is time to construct a payload.
        :return: Returns True if the issue is permitted to exist in the assembly payload.
        """
        for permit in self._permits:
            if issue.code == AssemblyIssueCode.IMPERMISSIBLE:
                # permitting '*' still doesn't permit impermissible
                return False
            if permit.code == '*' or issue.code.name == permit.code:
                if permit.component == '*' or issue.component == permit.component:
                    return True
        return False

    def does_permit_all(self, code: AssemblyIssueCode) -> bool:
        """
        Return True if the given AssemblyIssueCode is permitted for all components ('*').
        """
        if code == AssemblyIssueCode.IMPERMISSIBLE:
            return False
        for permit in self._permits:
            if permit.code in ('*', code.name) and permit.component == '*':
                return True
        return False

    def _check_installed_packages_for_rpm_delivery(
        self, component: str, component_description: str, rpm_packages: Dict[str, Dict[str, Any]]
    ):
        """
        If rpm_deliveries is configured, this checks installed packages in a component
        follow the stop-ship/ship-ok tagging requirement.
        See https://issues.redhat.com/browse/ART-6100 for more information.

        :param component: Component name, like `rhcos` or image distgit key
        :param component_description: Component description, used to include more details for the component in the AssemblyIssue message
        :param rpm_packages: A dict; key is rpm package name, value is brew build dict
        """
        self.runtime.logger.info("Checking installed rpms in %s", component_description)
        issues: List[AssemblyIssue] = []
        for package_name, rpm_build in rpm_packages.items():
            if package_name in self._rpm_deliveries:
                self.runtime.logger.info("Getting tags for rpm build %s...", rpm_build['nvr'])
                tag_names = {
                    tag["name"]
                    for tag in self.brew_session.listTags(brew.KojiWrapperOpts(caching=True), build=rpm_build["id"])
                }
                for rpm_delivery_config in self._rpm_deliveries[package_name]:
                    # If the rpm is tagged into the stop-ship tag, it is never permissible
                    if rpm_delivery_config.stop_ship_tag and rpm_delivery_config.stop_ship_tag in tag_names:
                        issues.append(
                            AssemblyIssue(
                                f'{component_description} has {rpm_build["nvr"]}, which has been tagged into the stop-ship tag: {rpm_delivery_config.stop_ship_tag}',
                                component=component,
                                code=AssemblyIssueCode.UNSHIPPABLE_KERNEL,
                            )
                        )
                        continue
        return issues

    def check_installed_rpms_in_image(
        self, dg_key: str, build_record_inspector: BuildRecordInspector, package_rpm_finder: Optional[PackageRpmFinder]
    ):
        """
        Analyzes an image build to check if installed packages are allowed to assemble.
        """
        issues: List[AssemblyIssue] = []
        self.runtime.logger.info("Getting rpms in image build %s...", build_record_inspector.get_nvr())
        installed_packages = build_record_inspector.get_all_installed_package_build_dicts(
            package_rpm_finder
        )  # Dict[package_name] -> build dict  # rpms installed in the rhcos image

        # If rpm_deliveries is configured, check if the image build has rpms respecting the stop-ship/ship-ok tag
        issues.extend(
            self._check_installed_packages_for_rpm_delivery(
                dg_key, f'Image build {build_record_inspector.get_nvr()}', installed_packages
            )
        )
        return issues

    async def check_rhcos_issues(
        self, rhcos_build: RHCOSBuildInspector, *, component: str = 'rhcos', image_nvr: Optional[str] = None
    ) -> List[AssemblyIssue]:
        """
        Analyzes an RHCOS build to check whether the installed packages are consistent with:
        1. package NVRs defined at the group dependency level
        2. package NVRs defined at the rhcos dependency level
        3. package NVRs of any RPMs built in this assembly/group

        If rpm_deliveries is defined in group config, this will also check
        whether the installed packages meet the tagging requirements like "stop-ship" and "ship-ok".

        :param rhcos_build: The RHCOS build to analyze.
        :param component: Image component for ART-managed RHCOS; rhcos for external builds.
        :param image_nvr: Selected image NVR for ART-managed RHCOS diagnostics.
        :return: Returns a (potentially empty) list of inconsistencies in the build.
        """
        self.runtime.logger.info(f'Checking RHCOS build for consistency: {str(rhcos_build)}...')

        build_id = image_nvr or rhcos_build.build_id
        build_description = f'Image build {image_nvr}' if image_nvr else f'RHCOS build {build_id}'
        issues: List[AssemblyIssue] = []
        required_packages: Dict[str, str] = (
            dict()
        )  # Dict[package_name] -> nvr  # Dependency specified in 'rhcos' in assembly definition
        desired_packages: Dict[str, str] = dict()  # Dict[package_name] -> nvr  # Dependency specified at group level
        installed_packages: Dict[str, Dict[str, Any]] = (
            dict()
        )  # Dict[package_name] -> build dict  # rpms installed in the rhcos image

        self.runtime.logger.info("Getting rpms in RHCOS build %s...", rhcos_build.build_id)
        rhel_base_version = rhcos_build.get_rhel_base_version()
        el_tag = f'el{rhel_base_version}'
        installed_packages = rhcos_build.get_package_build_objects()

        # If rpm_deliveries is configured, check if the RHCOS build has rpms with the stop-ship/ship-ok tag
        issues.extend(
            self._check_installed_packages_for_rpm_delivery(
                component, f'{build_description} ({rhcos_build.brew_arch})', installed_packages
            )
        )

        # If the assembly has a basis event, check if all external rpms in rhaos tag match those installed in RHCOS
        brew_tag = "rhaos-{MAJOR}.{MINOR}-rhel-{RHCOS_EL_MAJOR}-candidate".format_map(self.runtime.group_config.vars)
        check_external_packages = self.runtime.group_config.check_external_packages

        if check_external_packages and self.runtime.assembly_basis_event:
            external_rpms = self.get_external_rpm_build_dicts()
            for entry in check_external_packages:
                if entry["tag"] != brew_tag:
                    continue
                package_name = entry["name"]
                build_dict = external_rpms.get(entry["tag"], {}).get(package_name)
                if not build_dict:
                    continue
                installed_rpm = installed_packages.get(package_name)
                if installed_rpm and installed_rpm["nvr"] != build_dict["nvr"]:
                    if not self._is_installed_rpm_in_tag(installed_rpm, entry["tag"]):
                        self.runtime.logger.info(
                            "Installed rpm %s in RHCOS %s (%s) is not tagged in %s; skipping check_external_packages complaint",
                            installed_rpm["nvr"],
                            rhcos_build.build_id,
                            rhcos_build.brew_arch,
                            entry["tag"],
                        )
                        continue
                if entry["condition"] == "match":
                    desired_packages[package_name] = build_dict["nvr"]
                elif entry["condition"] == "greater_equal":
                    if not installed_rpm or compare_nvr(build_dict, installed_rpm) >= 0:
                        desired_packages[package_name] = build_dict["nvr"]
                    else:
                        self.runtime.logger.warning(
                            "Found newer rpm %s in RHCOS %s (%s) than the rpm %s in Brew tag %s",
                            installed_rpm["nvr"],
                            rhcos_build.build_id,
                            rhcos_build.brew_arch,
                            build_dict["nvr"],
                            brew_tag,
                        )
                        desired_packages[package_name] = installed_rpm["nvr"]
                else:
                    raise ValueError(f'Unknown check_external_packages condition: {entry["condition"]}')

        # Honor group dependencies
        for package_entry in self.runtime.get_group_config().dependencies or []:
            if el_tag in package_entry:
                nvr = package_entry[el_tag]
                package_name = parse_nvr(nvr)['name']
                desired_packages[package_name] = nvr

        # Honor RHCOS dependencies
        for package_entry in self.assembly_rhcos_config.dependencies or []:
            if el_tag in package_entry:
                nvr = package_entry[el_tag]
                package_name = parse_nvr(nvr)['name']
                required_packages[package_name] = nvr
                desired_packages[package_name] = nvr  # Override if something else was at the group level

        for package_name, desired_nvr in desired_packages.items():
            if (
                package_name in required_packages
                and package_name not in installed_packages
                and (not image_nvr or rhcos_build.is_required_package_missing(package_name))
            ):
                # If the dependency is specified in the 'rhcos' section of the assembly, we must find it or raise an issue.
                # This is impermissible because it can simply be fixed in the assembly definition.
                issues.append(
                    AssemblyIssue(
                        f'Expected assembly defined rhcos dependency {desired_nvr} to be installed in {build_id} ({rhcos_build.brew_arch}) but that package was not installed',
                        component=component,
                    )
                )

            if package_name in installed_packages:
                installed_build_dict = installed_packages[package_name]
                installed_nvr = installed_build_dict['nvr']
                if installed_nvr != desired_nvr:
                    # We could consider permitting this in AssemblyTypes.CUSTOM, but it means that the RHCOS build
                    # could not be effectively reproduced by the rebuild job.
                    issues.append(
                        AssemblyIssue(
                            f'Expected {desired_nvr} to be installed in {build_description} ({rhcos_build.brew_arch}) but found {installed_nvr}',
                            component=component,
                            code=AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY,
                        )
                    )

        """
        If the rhcos build has RPMs from this group installed, make sure they match the NVRs associated with this assembly.
        """
        for dgk, assembly_rpm_build in self.get_group_rpm_build_dicts(
            el_ver=rhcos_build.get_rhel_base_version()
        ).items():
            if not assembly_rpm_build:
                continue
            package_name = assembly_rpm_build['package_name']
            assembly_nvr = assembly_rpm_build['nvr']
            if package_name in installed_packages:
                installed_nvr = installed_packages[package_name]['nvr']
                if assembly_nvr != installed_nvr:
                    # We could consider permitting this in AssemblyTypes.CUSTOM, but it means that the RHCOS build
                    # could not be effectively reproduced by the rebuild job.
                    if package_name == 'ose-aws-ecr-image-credential-provider':
                        # FIXME: This package is special. It is built in the OCP build system, but it is
                        # consumed in RHCOS RHEL layer. However, the version of the package that
                        # RHCOS consumes is not necessarily the latest build in the OCP build system.
                        # So we permit this discrepancy.
                        self.runtime.logger.warning(
                            f'RHCOS {build_id} ({rhcos_build.brew_arch}) has {installed_nvr} installed but assembly expects {assembly_nvr}; permitting this discrepancy because {package_name} is special'
                        )
                        continue
                    image_description = (
                        f'image build {image_nvr}' if image_nvr else f'{build_id}/{rhcos_build.brew_arch} image'
                    )
                    issues.append(
                        AssemblyIssue(
                            f'Expected {image_description} to contain assembly selected RPM build {assembly_nvr} but found {installed_nvr} installed',
                            component=component,
                            code=AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED,
                        )
                    )

        if self.runtime.assembly_type is AssemblyTypes.STREAM:
            if self.does_permit_all(AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD):
                self.runtime.logger.info(
                    "Skipping non-latest RPMs check for RHCOS %s (%s) because %s is permitted for all components",
                    rhcos_build.build_id,
                    rhcos_build.brew_arch,
                    AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD.name,
                )
            else:
                # For stream alone, we want to verify that the very latest RPMs are installed.
                for installed_nvr, newest_nvr, repo in await rhcos_build.find_non_latest_rpms():
                    issues.append(
                        AssemblyIssue(
                            f"Found outdated RPM ({installed_nvr}) "
                            f"installed in {build_id} ({rhcos_build.brew_arch})"
                            f" when {newest_nvr} is available in repo {repo}",
                            component=component,
                            code=AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD,
                        )
                    )

        return issues

    def check_group_rpm_package_consistency(self, rpm_meta: RPMMetadata) -> List[AssemblyIssue]:
        """
        Evaluate the current assembly builds of RPMs in the group and check whether they are consistent with
        the assembly definition.
        :param rpm_meta: The rpm metadata to evaluate
        :return: Returns a (potentially empty) list of reasons the rpm should be rebuilt.
        """
        self.runtime.logger.info(f'Checking group RPM for consistency: {rpm_meta.distgit_key}...')
        issues: List[AssemblyIssue] = []

        for rpm_meta in self.runtime.rpm_metas():
            dgk = rpm_meta.distgit_key
            for el_ver in rpm_meta.determine_rhel_targets():
                brew_build_dict = self.get_group_rpm_build_dicts(el_ver=el_ver)[dgk]
                if not brew_build_dict:
                    # Impermissible. The RPM should be built for each target.
                    issues.append(AssemblyIssue(f'Did not find rhel-{el_ver} build for {dgk}', component=dgk))
                    continue

                """
                Assess whether the image build has the upstream
                source git repo and git commit that may have been declared/
                overridden in an assembly definition.
                """
                content_git_url = rpm_meta.config.content.source.git.url
                if content_git_url:
                    # Make sure things are in https form so we can compare
                    # content_git_url = util.convert_remote_git_to_https(content_git_url)

                    # TODO: The commit in which this comment is introduced also introduces
                    # machine parsable yaml documents into distgit commits. Once this code
                    # has been running for our active 4.x releases for some time,
                    # we should check the distgit commit info against the git.url
                    # in our metadata.

                    try:
                        target_branch = rpm_meta.config.content.source.git.branch.target
                        if target_branch:
                            _ = int(target_branch, 16)  # parse the name as a git commit
                            # if we reach here, a git commit hash was declared as the
                            # upstream source of the rpm package's content. We should verify
                            # it perfectly matches what we find in the assembly build.
                            # Each package build gets git commits encoded into the
                            # release field of the NVR. So the NVR should contain
                            # the desired commit.
                            build_nvr = brew_build_dict['nvr']
                            if target_branch[:7] not in build_nvr:
                                # Impermissible because the assembly definition can simply be changed.
                                issues.append(
                                    AssemblyIssue(
                                        f'{dgk} build for rhel-{el_ver} did not find git commit {target_branch[:7]} in package RPM NVR {build_nvr}',
                                        component=dgk,
                                    )
                                )
                    except ValueError:
                        # The meta's target branch a normal branch name
                        # and not a git commit. When this is the case,
                        # we don't try to assert anything about the build's
                        # git commit.
                        pass

        return issues

    def _external_rpm_binary_names(
        self, inspector: BuildRecordInspector, installed_build: Dict, package_rpm_finder: Optional[PackageRpmFinder]
    ) -> Optional[Dict[str, set[str]]]:
        """Map installed source-build binaries to possible arches, or return unknown."""
        if isinstance(inspector, BrewBuildRecordInspector):
            if not installed_build.get("id"):
                return None
            binaries = {}
            for archive in inspector.get_image_inspectors():
                arch = archive.image_arch()
                for rpm in archive.get_installed_rpm_dicts():
                    if not rpm.get("build_id"):
                        return None
                    if rpm["build_id"] == installed_build["id"]:
                        if not rpm.get("name") or rpm.get("arch") not in (arch, "noarch"):
                            return None
                        binaries.setdefault(arch, set()).add(rpm["name"])
            return binaries or None
        if isinstance(inspector, KonfluxBuildRecordInspector) and package_rpm_finder:
            record = inspector.get_build_obj()
            if not record.installed_rpms or not record.arches:
                return None
            installed_nvrs = {
                (parsed["name"], parsed["version"], parsed["release"])
                for parsed in (parse_nvr(nvr) for nvr in record.installed_rpms)
            }
            names = set()
            for rpm in package_rpm_finder.get_rpms_in_pkg_build(installed_build["nvr"]):
                if not all(rpm.get(key) for key in ("name", "version", "release", "arch")):
                    return None
                if rpm["arch"] in ("src", "nosrc"):
                    continue
                if (rpm["name"], rpm["version"], rpm["release"]) in installed_nvrs:
                    names.add(rpm["name"])
            if names:
                return {brew_arch_for_go_arch(arch): names for arch in record.arches}
        return None

    async def _external_rpm_is_unavailable(
        self,
        inspector: BuildRecordInspector,
        installed_build: Dict,
        expected_nvr: str,
        package_rpm_finder: Optional[PackageRpmFinder],
    ) -> bool:
        """Prove absence; incomplete inventory or source linkage cannot waive a conflict.

        Konflux records union binary NVRs across architectures. Check every possible
        build architecture rather than inferring where an individual binary was installed.
        Only definitive HTTP 404s from optional repositories count as repository absence.
        """
        enabled_repos = inspector.get_image_meta().get_enabled_repos()
        if not enabled_repos:
            return True
        binaries = self._external_rpm_binary_names(inspector, installed_build, package_rpm_finder)
        if not binaries:
            return False
        for arch, names in binaries.items():
            repos = [
                self.runtime.repos[name] for name in sorted(enabled_repos) if arch in self.runtime.repos[name].arches
            ]
            results = await asyncio.gather(
                *(repo.get_repodata_threadsafe(arch) for repo in repos), return_exceptions=True
            )
            repodatas = []
            for repo, result in zip(repos, results):
                if isinstance(result, RetryError):
                    result = result.last_attempt.exception() or result
                request_url = getattr(getattr(result, "request_info", None), "url", None)
                if (
                    isinstance(result, ClientResponseError)
                    and result.status == 404
                    and repo.cs_optional is True
                    and (getattr(request_url, "path", None) or "").endswith("/repodata/repomd.xml")
                ):
                    self.runtime.logger.info(
                        "Skipping absent optional repository %s for %s (HTTP 404)", repo.name, arch
                    )
                    continue
                if isinstance(result, BaseException):
                    raise result
                repodatas.append(result)
            for repodata in repodatas:
                for rpm in repodata.primary_rpms:
                    if rpm.name in names and rpm.arch in (arch, "noarch"):
                        if not rpm.sourcerpm or not rpm.sourcerpm.endswith((".src.rpm", ".nosrc.rpm")):
                            return False
                        source_nvr = rpm.sourcerpm.rsplit(".", 2)[0]
                        try:
                            source = parse_nvr(source_nvr)
                        except ValueError:
                            return False
                        if "/" in source_nvr or source["epoch"]:
                            return False
                        if source_nvr == expected_nvr:
                            return False
        return True

    def _image_enables_delivery_plashet(self, package_name: str, image_meta: ImageMetadata) -> Optional[bool]:
        delivery_tags = self._delivery_brew_tags.get(package_name)
        if not delivery_tags:
            return None
        structured_signal_available = False
        for name in image_meta.get_enabled_repos() or ():
            repo = self.runtime.repos[name]
            if repo.is_plashet is None:
                continue
            structured_signal_available = True
            if repo.is_plashet:
                source_tags = {tag.format(**self._group_vars) for tag in repo.plashet_source_tags or ()}
                if delivery_tags.intersection(source_tags):
                    return True
        # Only structured repos can waive conflicts; old-schema repos preserve the existing policy.
        return False if structured_signal_available else None

    async def check_group_image_consistency(
        self, build_record_inspector: BuildRecordInspector, package_rpm_finder: Optional[PackageRpmFinder]
    ) -> List[AssemblyIssue]:
        """
        Evaluate the current assembly build and an image in the group and check whether they are consistent with
        :param build_record_inspector: The brew build to check
        :return: Returns a (potentially empty) list of reasons the image should be rebuilt.
        :param package_rpm_finder: used to retrieve a list of RPMs installed in a Konflux build
        """
        image_meta = build_record_inspector.get_image_meta()
        self.runtime.logger.info(f'Checking group image for consistency: {image_meta.distgit_key}...')
        issues: List[AssemblyIssue] = []
        required_packages: Dict[str, str] = (
            dict()
        )  # Dict[package_name] -> nvr  # Dependency specified at image-specific level
        desired_packages: Dict[str, str] = dict()  # Dict[package_name] -> nvr  # Dependency specified at group level
        installed_packages = build_record_inspector.get_all_installed_package_build_dicts(
            package_rpm_finder
        )  # Dict[package_name] -> build dict  # rpms installed in the rhcos image
        dgk = build_record_inspector.get_image_meta().distgit_key

        """
        If the assembly defined any RPM package dependencies at the group or image
        member level, we want to check to make sure that installed RPMs in the
        build image match the override package.
        If reading this, keep in mind that a single package/build may create several
        RPMs. Both assemblies and this method deal with the package level - not
        individual RPMs.
        """
        member_package_overrides, all_package_overrides = image_meta.get_assembly_rpm_package_dependencies(
            el_ver=image_meta.branch_el_target()
        )
        desired_packages.update(all_package_overrides)
        required_packages.update(member_package_overrides)

        # If the assembly has a basis event, check if all external rpms in rhaos tag match those installed in this image
        check_external_packages = (
            image_meta.config.check_external_packages or self.runtime.group_config.check_external_packages
        )
        if check_external_packages and self.runtime.assembly_basis_event:
            external_rpms = self.get_external_rpm_build_dicts()
            brew_tag = image_meta.candidate_brew_tag()
            for entry in check_external_packages:
                if entry["tag"] != brew_tag:
                    continue
                package_name = entry["name"]
                build_dict = external_rpms.get(entry["tag"], {}).get(package_name)
                if not build_dict:
                    continue
                if entry["condition"] not in ("match", "greater_equal"):
                    raise ValueError(f'Unknown check_external_packages condition: {entry["condition"]}')
                if package_name in all_package_overrides:
                    continue
                installed_rpm = installed_packages.get(package_name)
                if entry["condition"] == "match":
                    desired_packages[package_name] = build_dict["nvr"]
                elif entry["condition"] == "greater_equal":
                    if not installed_rpm or compare_nvr(build_dict, installed_rpm) >= 0:
                        desired_packages[package_name] = build_dict["nvr"]
                    else:
                        image_meta.logger.warning(
                            "Found newer rpm %s in image %s than the rpm %s in Brew tag %s",
                            installed_rpm["nvr"],
                            dgk,
                            build_dict["nvr"],
                            brew_tag,
                        )
                        desired_packages[package_name] = installed_rpm["nvr"]
                if installed_rpm and installed_rpm["nvr"] != desired_packages[package_name]:
                    if await self._external_rpm_is_unavailable(
                        build_record_inspector, installed_rpm, build_dict["nvr"], package_rpm_finder
                    ):
                        image_meta.logger.info(
                            "Expected source build %s has no relevant binary available in enabled repos %s for image %s",
                            build_dict["nvr"],
                            sorted(image_meta.get_enabled_repos()),
                            dgk,
                        )
                        del desired_packages[package_name]

        """
        If an image contains an RPM from the doozer group, make sure it is the current
        RPM for the assembly.
        """
        el_ver = build_record_inspector.get_rhel_base_version()
        group_rpm_package_names = set()
        if el_ver:  # We might not find an el_ver for an image (e.g. FROM scratch)
            for _, assembly_rpm_build in self.get_group_rpm_build_dicts(el_ver).items():
                if not assembly_rpm_build:
                    # The RPM doesn't claim to build for this image's RHEL base, so ignore it.
                    continue
                package_name = assembly_rpm_build['package_name']
                group_rpm_package_names.add(package_name)
                assembly_nvr = assembly_rpm_build['nvr']
                desired_packages[package_name] = assembly_nvr

        for package_name, desired_nvr in desired_packages.items():
            if package_name in required_packages and package_name not in installed_packages:
                # A dependency was defined explicitly in an assembly member, but it is not installed.
                # i.e. the artists expected something to be installed, but it wasn't found in the final image.
                # Raise an issue. In rare circumstances the RPM may be used by early stage of the Dockerfile
                # and not in the final. In this case, it should be permitted in the assembly definition.
                issues.append(
                    AssemblyIssue(
                        f'Expected image to contain assembly member override dependencies NVR {desired_nvr} but it was not installed',
                        component=dgk,
                        code=AssemblyIssueCode.MISSING_INHERITED_DEPENDENCY,
                    )
                )

            if package_name in installed_packages:
                installed_build_dict = installed_packages[package_name]
                installed_nvr = installed_build_dict['nvr']
                if installed_nvr != desired_nvr:
                    if package_name not in group_rpm_package_names:
                        if (
                            package_name not in required_packages
                            and self._image_enables_delivery_plashet(package_name, image_meta) is False
                        ):
                            image_meta.logger.info(
                                "Skipping inherited override dependency conflict for %s: image %s enables no plashet connected to the delivery tag",
                                package_name,
                                dgk,
                            )
                            continue
                        issues.append(
                            AssemblyIssue(
                                f'Expected image to contain assembly override dependencies NVR {desired_nvr} but found {installed_nvr} installed',
                                component=dgk,
                                code=AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY,
                            )
                        )
                    else:
                        issues.append(
                            AssemblyIssue(
                                f'Expected image to contain assembly RPM build {desired_nvr} but found {installed_nvr} installed',
                                component=dgk,
                                code=AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED,
                            )
                        )

        """
        Assess whether the image build has the upstream
        source git repo and git commit that may have been declared/
        overridden in an assembly definition.
        """
        content_git_url = image_meta.config.content.source.git.url
        if content_git_url:
            public_git_url, _, _ = SourceResolver.get_public_upstream(
                content_git_url, self.runtime.group_config.public_upstreams
            )
            expected_git_urls = {public_git_url}
            if isinstance(build_record_inspector, KonfluxBuildRecordInspector):
                # Source identity accepts the configured repository and its public alias.
                # Embargoed content is checked separately during payload assessment.
                expected_git_urls.add(artutil.convert_remote_git_to_https(content_git_url))
            build_git_url = artutil.convert_remote_git_to_https(build_record_inspector.get_source_git_url())
            if build_git_url not in expected_git_urls:
                # Impermissible as artist can just fix upstream git source in assembly definition
                expected = " or ".join(sorted(expected_git_urls))
                issues.append(
                    AssemblyIssue(
                        f'Expected image git source from metadata {expected} but found {build_git_url} in the build record',
                        component=dgk,
                    )
                )

            try:
                target_branch = image_meta.config.content.source.git.branch.target
                if target_branch:
                    _ = int(target_branch, 16)  # parse the name as a git commit
                    # if we reach here, a git commit hash was declared as the
                    # upstream source of the image's content. We should verify
                    # it perfectly matches what we find in the assembly build.
                    build_commit = build_record_inspector.get_source_git_commit()
                    if target_branch != build_commit:
                        # Impermissible as artist can just fix the assembly definition.
                        issues.append(
                            AssemblyIssue(
                                f'Expected image build git commit {target_branch} but {build_commit} was found in the build',
                                component=dgk,
                            )
                        )
            except ValueError:
                # The meta's target branch a normal branch name
                # and not a git commit. When this is the case,
                # we don't try to assert anything about the build's
                # git commit.
                pass

        return issues

    def get_assembly_name(self):
        return self.runtime.assembly

    def set_payload_entries(self, entries_for_arch: Dict[str, Dict[str, 'PayloadEntry']]):
        """
        Make the selected payload entries the source of the assembly image list.

        Keep the entry dictionaries themselves so DTK replacements remain visible.
        RHCOS images retain their RHCOSBuildInspectors, including the selected
        pullspecs and RPM metadata, rather than independently selected build records.
        Non-payload release images retain their group build candidates.
        Releases without rhcos.from_art retain their group build candidates.
        """
        if not is_rhcos_from_art(self.runtime.group_config):
            return
        self._payload_entries_for_arch = entries_for_arch
        self._payload_component_for_tag = {
            image.get_payload_tag_info(): image.distgit_key
            for image in self.runtime.get_for_release_image_metas()
            if image.is_payload
        }

    def get_missing_image_builds(self) -> List[str]:
        """
        Return components with no group build, excluding deferred RHCOS lookups.
        """
        return list(self._missing_image_builds)

    def get_payload_entries(self, arch: str) -> Optional[Dict[str, 'PayloadEntry']]:
        """
        Return selected tags for an architecture, or None if it was not generated.
        """
        if self._payload_entries_for_arch is None:
            return None
        return self._payload_entries_for_arch.get(brew_arch_for_go_arch(arch))

    def get_group_release_images(
        self, arch: Optional[str] = None
    ) -> Dict[str, Optional[BuildRecordInspector | RHCOSBuildInspector]]:
        """
        Return release image inspectors by component, including RHCOS builds.

        After payload selection, read the requested architecture's entries (or
        the first selected architecture by default) and retain group candidates
        for non-payload images. Before selection, or for an architecture excluded
        from generation, return group candidates, with None for unresolved builds.
        """
        if self._payload_entries_for_arch is None:
            return self._release_build_record_inspectors
        if arch and brew_arch_for_go_arch(arch) not in self._payload_entries_for_arch:
            return self._release_build_record_inspectors
        images = {
            dgk: build
            for dgk, build in self._release_build_record_inspectors.items()
            if build and not build.get_image_meta().is_payload
        }
        if not self._payload_entries_for_arch:
            return images
        arch = brew_arch_for_go_arch(arch) if arch else next(iter(self._payload_entries_for_arch))
        for tag, entry in self._payload_entries_for_arch.get(arch, {}).items():
            if entry.build_record_inspector:
                images[entry.image_meta.distgit_key] = entry.build_record_inspector
            elif entry.rhcos_build:
                images[self._payload_component_for_tag.get(tag, tag)] = entry.rhcos_build
        return images

    def get_group_rpm_build_dicts(self, el_ver: int) -> Dict[str, Optional[Dict]]:
        """
        :param el_ver: The version of RHEL to check for builds of the RPMs
        :return: Returns Dict[distgit_key] -> brew_build_dict or None if the RPM does not build for the specified el target.
        """
        assembly_rpm_dicts: Dict[str, Optional[Dict]] = dict()
        if el_ver not in self._rpm_build_cache:
            # Maps of component names to the latest brew build dicts. If there is no latest build, the value will be None
            for rpm_meta in self.runtime.rpm_metas():
                if el_ver in rpm_meta.determine_rhel_targets():
                    latest_build = rpm_meta.get_latest_brew_build(default=None, el_target=el_ver)
                    if not latest_build:
                        raise IOError(
                            f'RPM {rpm_meta.distgit_key} claims to have a rhel-{el_ver} build target, but no build was detected'
                        )
                    assembly_rpm_dicts[rpm_meta.distgit_key] = latest_build
                else:
                    # The RPM does not claim to build for this rhel version, so return None as a value.
                    assembly_rpm_dicts[rpm_meta.distgit_key] = None
            self._rpm_build_cache[el_ver] = assembly_rpm_dicts

        return self._rpm_build_cache[el_ver]

    def _is_installed_rpm_in_tag(self, installed_rpm: Optional[Dict], tag: str) -> bool:
        """Check if an installed RPM build is tagged in the given Brew tag.
        :param installed_rpm: installed package build dict (must have 'id' key), or None
        :param tag: Brew tag name to check
        :return: True if the installed RPM is tagged in the given tag
        """
        if not installed_rpm:
            return False
        tag_names = {
            t["name"] for t in self.brew_session.listTags(brew.KojiWrapperOpts(caching=True), build=installed_rpm["id"])
        }
        return tag in tag_names

    def get_external_rpm_build_dicts(self):
        """Get external rpm build dicts from rhaos candidate Brew tags.
        :return: a dict. key is Brew tag name, value is another (component_name, rpm_build) dict
        """
        et_data = self.runtime.get_errata_config()
        tag_pv_map = cast(Optional[Dict[str, str]], et_data.get('brew_tag_product_version_mapping'))
        if not tag_pv_map:
            return {}
        cache = self._external_rpm_build_cache
        member_rpm_names = {meta.rpm_name for meta in self.runtime.rpm_map.values()}
        with self.runtime.pooled_koji_client_session() as koji_api:
            builder = PlashetBuilder(koji_api, logger=self.runtime.logger)
            for tag in tag_pv_map.keys():
                if tag in cache:
                    continue
                # Get tagged rpm builds in rhaos tag
                component_builds: Dict[str, Dict] = builder.from_tag(
                    tag, inherit=True, assembly=self.runtime.assembly, event=self.runtime.brew_event
                )
                el_version = artutil.isolate_el_version_in_brew_tag(tag)
                if not el_version:
                    continue
                # Remove member rpms
                for rpm_name in member_rpm_names:
                    if rpm_name in component_builds:
                        component_builds.pop(rpm_name)
                # Honor group dependencies
                group_deps = builder.from_group_deps(el_version, self.runtime.group_config, self.runtime.rpm_map)
                component_builds.update(group_deps)
                cache[tag] = component_builds
        return cache

    def _get_rhcos_sibling_pullspec(self, container, pullspec: str, brew_arch: str, registry_config: str = None) -> str:
        """
        Resolve another architecture from the exact RHCOS build selected by the x86_64 reference.
        """
        image_info = artutil.oc_image_info_for_arch(pullspec, 'amd64', registry_config=registry_config)
        labels = image_info['config']['config'].get('Labels') or {}
        configured_index = container.rhcos_index_tag
        if not isinstance(configured_index, str):
            raise ValueError(f'No rhcos_index_tag configured for {container.name}')
        repository, separator, floating_tag = configured_index.rpartition(':')
        if not repository or not separator or '/' in floating_tag:
            raise ValueError(f'Invalid rhcos_index_tag for {container.name}: {configured_index}')
        manifest_tag = labels.get('coreos.build.manifest-list-tag')
        if not manifest_tag:
            timestamp = re.match(r'^(\d{12})\.', labels.get('release', ''))
            prefix, marker, extension = floating_tag.partition('-node-image')
            if not timestamp or not marker or extension not in ('', '-extensions'):
                raise ValueError(f'Cannot determine the timestamped RHCOS tag for {container.name}: {pullspec}')
            manifest_tag = f'{prefix}-{timestamp[1]}{marker}{extension}'
        index_pullspec = f'{repository}:{manifest_tag}'
        reference_info = artutil.oc_image_info_for_arch(index_pullspec, 'amd64', registry_config=registry_config)
        if reference_info['digest'] != pullspec.rsplit('@', 1)[-1]:
            raise ValueError(f'RHCOS index {index_pullspec} does not match reference image {pullspec}')
        index_digest = reference_info.get('listDigest')
        if not index_digest:
            raise ValueError(f'RHCOS index {index_pullspec} has no manifest list digest')
        sibling_info = artutil.oc_image_info_for_arch(
            f'{repository}@{index_digest}', go_arch_for_brew_arch(brew_arch), registry_config=registry_config
        )
        return f"{repository}@{sibling_info['digest']}"

    def _get_reference_rhcos_pullspecs(self, brew_arch: str, registry_config: str = None) -> Dict[str, str]:
        """
        Read RHCOS images from a named assembly's reference nightly.

        Cache the whole release per pullspec and registry configuration to select
        all configured tags from the same snapshot across lookups. When this
        architecture has no reference nightly, use the matching sibling images
        from the x86_64 reference's timestamped builds.
        """
        basis = assembly_basis(self.runtime.releases_config, self.runtime.assembly)
        nightly = basis.reference_releases[brew_arch]
        resolve_siblings = not nightly
        if resolve_siblings:
            nightly = basis.reference_releases.x86_64
        if not nightly:
            raise ValueError(f'Assembly {self.runtime.assembly} has no reference release for {brew_arch}')
        pullspec = get_nightly_pullspec(nightly, self.runtime.build_system)
        cache_key = (pullspec, registry_config)
        if cache_key not in self._reference_release_cache:
            self.runtime.logger.info('Reading RHCOS images from reference release %s', pullspec)
            cmd = ['oc', 'adm', 'release', 'info', pullspec, '-o=json']
            if registry_config:
                cmd.append(f'--registry-config={registry_config}')

            @retry(
                reraise=True,
                retry=retry_if_exception_type(ChildProcessError),
                stop=stop_after_attempt(3),
                wait=wait_fixed(10),
            )
            def _read_release_info() -> Dict[str, Any]:
                stdout, _ = exectools.cmd_assert(cmd)
                return json.loads(stdout)

            self._reference_release_cache[cache_key] = _read_release_info()
        release_info = self._reference_release_cache[cache_key]
        container_names = {container.name for container in get_container_configs(self.runtime)}
        pullspecs = {
            tag['name']: tag['from']['name']
            for tag in release_info['references']['spec']['tags']
            if tag['name'] in container_names
        }
        for tag, image in pullspecs.items():
            if '@sha256:' not in image:
                raise ValueError(f'Reference release {nightly} has no digest pullspec for {tag}: {image}')
        if resolve_siblings:
            for container in get_container_configs(self.runtime):
                if container.name in pullspecs and not self.assembly_rhcos_config[container.name].images[brew_arch]:
                    pullspecs[container.name] = self._get_rhcos_sibling_pullspec(
                        container, pullspecs[container.name], brew_arch, registry_config
                    )
        return pullspecs

    def get_rhcos_build(
        self, arch: str, private: bool = False, custom: bool = False, registry_config: str = None
    ) -> RHCOSBuildInspector:
        """
        :param arch: The CPU architecture of the build to retrieve.
        :param private: If this should be a private build (NOT CURRENTLY SUPPORTED)
        :param custom: If this is a custom RHCOS build (see https://gitlab.cee.redhat.com/openshift-art/rhcos-upshift/-/blob/fdad7917ebdd9c8b47d952010e56e511394ed348/Jenkinsfile#L30).
        :return: Returns an RHCOSBuildInspector for the specified arch. For non-STREAM assemblies, this will be the RHCOS builds
                 pinned in the assembly definition. When rhcos.from_art is enabled, missing non-STREAM pins are
                 resolved from the architecture's reference nightly. STREAM assemblies use the latest configured
                 RHCOS source.
        """
        runtime = self.runtime
        brew_arch = brew_arch_for_go_arch(arch)
        build_id = None
        runtime.logger.info(f"Getting latest RHCOS source for {brew_arch}...")

        # See if this assembly has assembly.rhcos.*.images populated for this architecture.
        pullspec_for_tag = dict()
        unpinned_pullspecs = None
        for container_conf in get_container_configs(runtime):
            # first we look at the assembly definition as the source of truth for RHCOS containers
            assembly_rhcos_arch_pullspec = self.assembly_rhcos_config[container_conf.name].images[brew_arch]
            if assembly_rhcos_arch_pullspec:
                pullspec_for_tag[container_conf.name] = assembly_rhcos_arch_pullspec
                continue

            # for non-stream assemblies we expect explicit config for RHCOS
            if self.runtime.assembly_type != AssemblyTypes.STREAM:
                if is_rhcos_from_art(runtime.group_config):
                    if unpinned_pullspecs is None:
                        unpinned_pullspecs = self._get_reference_rhcos_pullspecs(brew_arch, registry_config)
                    pullspec = unpinned_pullspecs.get(container_conf.name)
                    if pullspec:
                        pullspec_for_tag[container_conf.name] = pullspec
                    elif container_conf.primary:
                        raise RhcosMissingContainerException(
                            f'No {container_conf.name} image in the RHCOS source for assembly {runtime.assembly}, {brew_arch}'
                        )
                    continue
                if container_conf.primary:
                    raise Exception(
                        f'Assembly {runtime.assembly} is not type STREAM but no assembly.rhcos.{container_conf.name} image data for {brew_arch}; all RHCOS image data must be populated for this assembly to be valid'
                    )
                # require the primary container at least to be specified, but
                # allow the edge case where we add an RHCOS container type and
                # previous assemblies don't specify it
                continue

            try:
                version = self.runtime.get_minor_version()
                build_id, pullspec = RHCOSBuildFinder(
                    runtime,
                    version,
                    brew_arch,
                    private,
                    custom=custom,
                    registry_config=registry_config,
                ).latest_container(container_conf)
                if not pullspec:
                    raise IOError(f"No RHCOS latest found for {version} / {brew_arch}")
                pullspec_for_tag[container_conf.name] = pullspec
            except RhcosMissingContainerException:
                if container_conf.primary:
                    # accommodate RHCOS build metadata not specifying all expected containers, but require primary.
                    # their absence will be noted when generating payloads anyway.
                    raise

        return RHCOSBuildInspector(runtime, pullspec_for_tag, brew_arch, build_id, registry_config=registry_config)
