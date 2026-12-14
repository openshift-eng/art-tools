import asyncio
import hashlib
import json
import pathlib
import re
from collections import OrderedDict
from copy import deepcopy
from multiprocessing import Event
from typing import Any, Dict, List, Optional, Set, Tuple, cast

from artcommonlib import util as artlib_util
from artcommonlib.constants import GOLANG_BUILDER_IMAGE_NAME
from artcommonlib.konflux.konflux_build_record import ArtifactType, Engine, KonfluxBuildOutcome, KonfluxBuildRecord
from artcommonlib.model import Missing, Model
from artcommonlib.product_catalog import find_product_config
from artcommonlib.pushd import Dir
from artcommonlib.rpm_utils import parse_nvr, to_nevra
from artcommonlib.util import deep_merge
from artcommonlib.variants import BuildVariant
from dockerfile_parse import DockerfileParser

import doozerlib
from doozerlib import brew, coverity, util
from doozerlib.build_info import BrewBuildRecordInspector
from doozerlib.distgit import pull_image
from doozerlib.lockfile_prototype.models import RpmInventory
from doozerlib.metadata import Metadata, RebuildHint, RebuildHintCode
from doozerlib.source_resolver import SourceResolver


def extract_golang_version_from_pullspec(pullspec: str) -> Optional[Tuple[int, int]]:
    """
    Extract golang version from a container image pullspec tag.

    Parses the tag portion of the pullspec for golang version patterns.
    Does NOT fall back to oc image info - returns None if not found in tag.

    Args:
        pullspec: Full image pullspec (e.g., registry.ci.openshift.org/ocp/builder:rhel-9-golang-1.21)

    Returns:
        Tuple of (major, minor) or None (e.g., (1, 21) or None)

    Examples:
        >>> extract_golang_version_from_pullspec("registry.ci.openshift.org/ocp/builder:rhel-9-golang-1.21")
        (1, 21)
        >>> extract_golang_version_from_pullspec("registry.ci.openshift.org/ocp/builder:rhel-9-golang-1.21.3")
        (1, 21)
        >>> extract_golang_version_from_pullspec("registry.ci.openshift.org/ocp/builder:base-rhel9")
        None
    """
    if ':' not in pullspec:
        return None

    # Strip digest (@sha256:...) if present before extracting tag
    pullspec_without_digest = pullspec.split('@')[0]
    tag = pullspec_without_digest.split(':')[-1]

    # Extract golang version from tag (e.g., golang-1.21 or golang-1.21.3)
    golang_match = re.search(r'golang-?(\d+)\.(\d+)', tag)
    if golang_match:
        return (int(golang_match.group(1)), int(golang_match.group(2)))

    return None


def extract_builder_info_from_pullspec(
    pullspec: str,
    registry_config: Optional[str] = None,
) -> tuple[int | None, tuple[int, int] | None]:
    """
    Extract RHEL version and golang version from a container image pullspec.

    First attempts to extract versions from the pullspec tag.
    Does NOT fall back to oc image info (deprecated behavior removed).

    Args:
        pullspec: Full image pullspec (e.g., registry.ci.openshift.org/ocp/builder:rhel-9-golang-1.21)
        registry_config: Optional path to registry auth config file (UNUSED - kept for compatibility)

    Returns:
        Tuple of (rhel_version, golang_version) where:
        - rhel_version: int or None (e.g., 9)
        - golang_version: tuple of (major, minor) or None (e.g., (1, 21))

    Note:
        This function is deprecated for canonical_builders logic but kept for rebaser compatibility.
        For new code, use extract_golang_version_from_pullspec() directly.
    """
    rhel_version = None
    golang_version = None

    if ':' in pullspec:
        # Strip digest (@sha256:...) if present before extracting tag
        pullspec_without_digest = pullspec.split('@')[0]
        tag = pullspec_without_digest.split(':')[-1]

        # Extract RHEL version from patterns like rhel-9, rhel9, ubi-9, ubi9, centos-9, centos9
        match = re.search(r'(?:rhel|ubi|centos|scos)-?(\d+)', tag)
        if match:
            rhel_version = int(match.group(1))

        # Extract golang version
        golang_version = extract_golang_version_from_pullspec(pullspec)

    return rhel_version, golang_version


class ImageMetadata(Metadata):
    kind = "image"

    def __init__(
        self,
        runtime: "doozerlib.Runtime",
        data_obj: Dict,
        commitish: Optional[str] = None,
        clone_source: Optional[bool] = False,
        prevent_cloning: Optional[bool] = False,
        process_dependents: Optional[bool] = True,
    ):
        super(ImageMetadata, self).__init__('image', runtime, data_obj, commitish, prevent_cloning=prevent_cloning)
        # OKD scan and rebase must hash the same assembly-adjusted metadata,
        # before source resolution and rebase apply their runtime overrides.
        if runtime.variant == BuildVariant.OKD:
            self._okd_config_for_digest = deepcopy(self.config.primitive())
        self.required = self.config.get('required', False)
        self.parent = None
        self.children = []  # list of ImageMetadata which use this image as a parent.
        self.dependencies: Set[str] = set()
        dependents = self.config.get('dependents', [])

        # Only process dependents if this image is being added to image_map for building.
        # When loading an image just to query its latest build (process_dependents=False),
        # we should not add its dependents to image_map as a side effect.
        # This prevents unwanted circular dependencies and incorrect CSV image references.
        if process_dependents:
            for d in dependents:
                dependent = self.runtime.late_resolve_image(d, add=True, required=False)
                if not dependent:
                    continue
                dependent.dependencies.add(self.distgit_key)
                self.children.append(dependent)
        self.rebase_event = Event()
        """ Event that is set when this image is being rebased. """
        self.rebase_status = False
        """ True if this image has been successfully rebased. """
        self.lockfile_packages: list[str] = []
        """ Resolved RPM package names from lockfile, used by child images for conflict detection. """
        self.lockfile_no_update_arches: dict[int, set[str]] = {}
        self.lockfile_inherited_rpms: RpmInventory = {}
        self.build_event = Event()
        """ Event that is set when this image is being built. """
        self.build_status = False
        """ True if this image has been successfully built. """

        # Validate upstream builder stream if canonical builders is enabled
        # This clones source to read the Dockerfile and check golang versions
        if self.canonical_builders_enabled:
            if prevent_cloning:
                self.logger.warning(
                    '[%s] canonical_builders_from_upstream is enabled but prevent_cloning=True. '
                    'Skipping upstream builder validation.',
                    self.distgit_key,
                )
            else:
                if not clone_source:
                    self.logger.info(
                        '[%s] canonical_builders_from_upstream is enabled but clone_source=False. '
                        'Source will be cloned anyway to validate upstream builder.',
                        self.distgit_key,
                    )
                # When canonical_builders_from_upstream is enabled, validate that upstream's
                # golang builder version exists in our streams.yml. This will clone source.
                self._validate_upstream_builder_stream()
        elif clone_source:
            # Normal case: clone source if requested (and canonical builders not enabled)
            runtime.source_resolver.resolve_source(self)

        self.installed_rpms = None

    @property
    def image_name(self):
        return self.config.name

    @property
    def image_name_short(self):
        return self.config.name.split('/')[-1]

    @property
    def is_olm_operator(self):
        """Returns whether this image is an OLM operator."""
        return self.config['update-csv'] is not Missing

    def get_olm_bundle_brew_component_name(self):
        """Returns the Brew component name of the OLM bundle for this OLM operator.

        :return: The Brew component name.
        :raises IOError: If the image is not an OLM operator.
        """
        if not self.is_olm_operator:
            raise IOError(f"[{self.distgit_key}] No update-csv config found in the image's metadata")
        return str(
            self.config.distgit.bundle_component
            or self.get_component_name().replace('-container', '-metadata-container')
        )

    def get_olm_bundle_short_name(self):
        """Returns the short name of the OLM bundle for this OLM operator.

        If the top-level `bundle_name_override` config field is set, it is used
        instead of the default `{distgit_key}-bundle` derivation.

        :return: The short name of the OLM bundle for this OLM operator.
        :raises IOError: If the image is not an OLM operator.
        """
        if not self.is_olm_operator:
            raise IOError(f"[{self.distgit_key}] No update-csv config found in the image's metadata")
        override = self.config.bundle_name_override
        if override is not Missing and override:
            return str(override)
        return f"{self.distgit_key}-bundle"

    def get_olm_bundle_image_name(self):
        """Returns the image name of the OLM bundle for this OLM operator.
        This is to be used in the "name" label of the OLM bundle.

        :return: The image name of the OLM bundle for this OLM operator.
        :raises IOError: If the image is not an OLM operator.
        """
        short_name = self.get_olm_bundle_short_name()

        # Use product name as the namespace prefix
        product = self.runtime.group_config.product if self.runtime.group_config.product else "openshift"

        # Only add "ose-" prefix for OpenShift products
        if product == "openshift" and not short_name.startswith('ose-'):
            short_name = 'ose-' + short_name

        return f"{product}/{short_name}"

    def get_olm_bundle_delivery_repo_name(self):
        """Returns the delivery repository name for the OLM bundle of this OLM operator.

        If delivery.delivery_repo_name_override is true, the first entry from delivery.delivery_repo_names
        is used as the delivery repo name. Exactly one entry must be present in that case.

        :return: The delivery repository name for the OLM bundle.
        :raises IOError: If the image is not an OLM operator, or if the delivery repo name cannot be determined.
        """
        if not self.is_olm_operator:
            raise IOError(f"[{self.distgit_key}] No update-csv config found in the image's metadata")
        if self.config.delivery.delivery_repo_name_override:
            delivery_repo_names = self.config.delivery.delivery_repo_names
            if delivery_repo_names is Missing or not delivery_repo_names:
                raise IOError(
                    f"[{self.distgit_key}] delivery_repo_name_override is set but delivery.delivery_repo_names is empty"
                )
            if len(delivery_repo_names) != 1:
                raise IOError(
                    f"[{self.distgit_key}] delivery_repo_name_override is set but delivery.delivery_repo_names has "
                    f"{len(delivery_repo_names)} entries (expected exactly 1)"
                )
            return cast(str, delivery_repo_names[0])
        repo_name = self.config.delivery.bundle_delivery_repo_name
        if repo_name is Missing:
            raise IOError(
                f"[{self.distgit_key}] No delivery.bundle_delivery_repo_name config found in the image's metadata"
            )
        return cast(str, repo_name)

    def get_assembly_rpm_package_dependencies(self, el_ver: int) -> Tuple[Dict[str, str], Dict[str, str]]:
        """
        An assembly can define RPMs which should be installed into a given member
        image. Those dependencies can be specified at either the individual member
        (higher priority) or at the group level. This method computes a
        Dict[package_name] -> nvr for any package that should be installed due to
        these overrides.
        :param el_ver: Which version of RHEL to check
        :return: Returns a tuple with two Dict[package_name] -> nvr for any assembly induced overrides.
                 The first entry in the Tuple are dependencies directly specified in the member.
                 The second entry are dependencies specified in the group and member.
        """
        direct_member_deps: Dict[str, str] = dict()  # Map package_name -> nvr
        aggregate_deps: Dict[str, str] = dict()  # Map package_name -> nvr
        eltag = f'el{el_ver}'
        group_deps = self.runtime.get_group_config().dependencies.rpms or []
        member_deps = self.config.dependencies.rpms or []

        for rpm_entry in group_deps:
            if eltag in rpm_entry:  # This entry has something for the requested RHEL version
                nvr = rpm_entry[eltag]
                package_name = parse_nvr(nvr)['name']
                aggregate_deps[package_name] = nvr

        # Perform the same process, but only for dependencies directly listed for the member
        for rpm_entry in member_deps:
            if eltag in rpm_entry:  # This entry has something for the requested RHEL version
                nvr = rpm_entry[eltag]
                package_name = parse_nvr(nvr)['name']
                direct_member_deps[package_name] = nvr
                aggregate_deps[package_name] = nvr  # Override anything at the group level

        return direct_member_deps, aggregate_deps

    def is_ancestor(self, image):
        """
        :param image: A Metadata object or a distgit_key to check.
        :return: Returns whether the specified image is an ancestor of this image (eg. a parent, or parent's parent...)
        """
        if isinstance(image, Metadata):
            image = image.distgit_key

        parent = self.parent
        while parent:
            if parent.distgit_key == image:
                return True
            parent = parent.parent

        return False

    def get_descendants(self):
        """
        :return: Returns a set of children imagemetadata and their children, ..etc.
        """
        descendants = set()
        for child in self.children:
            descendants.add(child)
            descendants.update(child.get_descendants())

        return descendants

    def resolve_parent(self):
        """
        :return: Resolves and returns imagemeta.parent attribute for this image's parent image OR None if no parent is defined.
        """
        if 'from' in self.config:
            if 'member' in self.config['from']:
                base = self.config['from']['member']
                try:
                    self.parent = self.runtime.resolve_image(base)
                except:
                    self.parent = None

                if self.parent:
                    self.parent.add_child(self)
        return self.parent

    def add_child(self, child):
        """
        Adds a child imagemetadata to this list of children for this image.
        :param child:
        :return:
        """
        self.children.append(child)

    @property
    def base_only(self):
        """
        Some images are marked base-only.  Return the flag from the config file
        if present.
        """
        return self.config.base_only

    @property
    def is_payload(self):
        val = self.config.get('for_payload', False)
        if val and self.base_only:
            raise ValueError(f'{self.distgit_key} claims to be for_payload and base_only')
        return val

    @property
    def for_release(self):
        val = self.config.get('for_release', True)
        if val and self.base_only:
            raise ValueError(f'{self.distgit_key} claims to be for_release and base_only')
        return val

    def get_payload_tag_info(self) -> str:
        """
        If this image is destined for the OpenShift release payload, it will have a tag name
        associated within it within the release payload's originating imagestream.
        :return: Returns the tag name to use for this image in an OpenShift release imagestream.
        """
        if not self.is_payload:
            raise ValueError('Attempted to derive payload name for non-payload image: ' + self.distgit_key)

        payload_name = self.config.get("payload_name")
        if not payload_name:
            raise ValueError(f'{self.distgit_key} is for_payload but does not declare a payload_name')
        return payload_name

    def get_brew_image_name_short(self):
        # Get image name in the Brew pullspec. e.g. openshift3/ose-ansible --> openshift3-ose-ansible
        return self.image_name.replace("/", "-")

    def pull_url(self):
        """
        Get the pullspec for the latest build of this image.

        Returns the pullspec from Konflux if build_system is 'konflux',
        otherwise returns the Brew pullspec.
        """
        if self.runtime.build_system == 'konflux':
            # Bind Konflux DB if not already bound
            if not hasattr(self.runtime, '_konflux_db_bound'):
                self.runtime.konflux_db.bind(KonfluxBuildRecord)
                self.runtime._konflux_db_bound = True

            # Get the latest Konflux build synchronously
            async def get_latest_konflux_build():
                return await self.runtime.konflux_db.get_latest_build(
                    name=self.distgit_key,
                    group=self.runtime.group,
                    assembly=self.runtime.assembly,
                    artifact_type=ArtifactType.IMAGE,
                    engine=Engine.KONFLUX,
                    outcome=KonfluxBuildOutcome.SUCCESS,
                    exclude_large_columns=True,
                )

            build = asyncio.run(get_latest_konflux_build())
            if not build:
                raise IOError(f'No Konflux build found for {self.distgit_key} in group {self.runtime.group}')
            self.logger.info('Selected Konflux build %s', build.nvr)
            return build.image_pullspec
        else:
            # Brew build system (existing behavior)
            # Don't trust what is the Dockerfile for version & release. This field may not even be present.
            # Query brew to find the most recently built release for this component version.
            _, version, release = self.get_latest_build_info(el_target=self.branch_el_target())

            # we need to pull images from proxy if 'brew_image_namespace' is enabled:
            # https://source.redhat.com/groups/public/container-build-system/container_build_system_wiki/pulling_pre_quay_switch_over_osbs_built_container_images_using_the_osbs_registry_proxy
            if self.runtime.group_config.urls.brew_image_namespace is not Missing:
                name = self.runtime.group_config.urls.brew_image_namespace + '/' + self.config.name.replace('/', '-')
            else:
                name = self.config.name

            return "{host}/{name}:{version}-{release}".format(
                host=self.runtime.group_config.urls.brew_image_host, name=name, version=version, release=release
            )

    def pull_image(self):
        pull_image(self.pull_url())

    def get_default_push_tags(self, version, release):
        push_tags = [
            "%s-%s" % (version, release),  # e.g. "v3.7.0-0.114.0.0"
            "%s" % version,  # e.g. "v3.7.0"
        ]

        # it's possible but rare that an image will have an alternate
        # tags along with the regular ones
        # append those to the tag list.
        if self.config.push.additional_tags is not Missing:
            push_tags.extend(self.config.push.additional_tags)

        # In v3.7, we use the last .0 in the release as a bump field to differentiate
        # image refreshes. Strip this off since OCP will have no knowledge of it when reaching
        # out for its node image.
        if "." in release:
            # Strip off the last field; "0.114.0.0" -> "0.114.0"
            push_tags.append("%s-%s" % (version, release.rsplit(".", 1)[0]))

        # Push as v3.X; "v3.7.0" -> "v3.7"
        push_tags.append("%s" % (version.rsplit(".", 1)[0]))
        return push_tags

    def get_default_repos(self):
        """
        :return: Returns a list of ['ns/repo', 'ns/repo'] found in the image config yaml specified for default pushes.
        """
        # Repos default to just the name of the image (e.g. 'openshift3/node')
        default_repos = [self.config.name]

        # Unless overridden in the config.yml
        if self.config.push.repos is not Missing:
            default_repos = self.config.push.repos.primitive()

        return default_repos

    def get_default_push_names(self):
        """
        :return: Returns a list of push names that should be pushed to for registries defined in
        group.yml and for additional repos defined in image config yaml.
        (e.g. ['registry/ns/repo', 'registry/ns/repo', ...]).
        """

        # Will be built to include a list of 'registry/ns/repo'
        push_names = []

        default_repos = self.get_default_repos()  # Get a list of [ ns/repo, ns/repo, ...]

        default_registries = []
        if self.runtime.group_config.push.registries is not Missing:
            default_registries = self.runtime.group_config.push.registries.primitive()

        for registry in default_registries:
            registry = registry.rstrip("/")  # Remove any trailing slash to avoid mistaking it for a namespace
            for repo in default_repos:
                namespace, repo_name = repo.split('/')
                if '/' in registry:  # If registry overrides namespace
                    registry, namespace = registry.split('/')
                push_names.append('{}/{}/{}'.format(registry, namespace, repo_name))

        # image config can contain fully qualified image names to push to (registry/ns/repo)
        if self.config.push.also is not Missing:
            push_names.extend(self.config.push.also)

        return push_names

    def get_additional_push_names(self, additional_registries):
        """
        :return: Returns a list of push names based on a list of additional registries that
        need to be pushed to (e.g. ['registry/ns/repo', 'registry/ns/repo', ...]).
        """

        if not additional_registries:
            return []

        # Will be built to include a list of 'registry/ns/repo'
        push_names = []

        default_repos = self.get_default_repos()  # Get a list of [ ns/repo, ns/repo, ...]

        for registry in additional_registries:
            registry = registry.rstrip("/")  # Remove any trailing slash to avoid mistaking it for a namespace
            for repo in default_repos:
                namespace, repo_name = repo.split('/')
                if '/' in registry:  # If registry overrides namespace
                    registry, namespace = registry.split('/')
                push_names.append('{}/{}/{}'.format(registry, namespace, repo_name))

        return push_names

    # Class methods to speed up computation of does_image_need_change if multiple
    # images will be assessed.
    # Mapping of brew pullspec => most recent brew build dict.
    builder_image_builds = dict()

    async def does_image_need_change(
        self, changing_rpm_packages=None, buildroot_tag=None, newest_image_event_ts=None, oldest_image_event_ts=None
    ) -> Tuple[Metadata, RebuildHint]:
        """
        Answers the question of whether the latest built image needs to be rebuilt based on
        the packages (and therefore RPMs) it is dependent on might have changed in tags
        relevant to the image. A check is also made if the image depends on a package
        we know is changing because we are about to rebuild it.
        :param changing_rpm_packages: A list of package names that are about to change.
        :param buildroot_tag: The build root for this image
        :param newest_image_event_ts: The build timestamp of the most recently built image in this group.
        :param oldest_image_event_ts: The build timestamp of the oldest build in this group from getLatestBuild of each component.
        :return: (meta, RebuildHint).
        """

        if not changing_rpm_packages:
            changing_rpm_packages = []

        dgk = self.distgit_key
        runtime = self.runtime

        with runtime.pooled_koji_client_session() as koji_api:
            image_build = self.get_latest_brew_build(default='')
            if not image_build:
                # Seems this have never been built. Mark it as needing change.
                return self, RebuildHint(RebuildHintCode.NO_LATEST_BUILD, 'Image has never been built before')

            image_nvr = image_build['nvr']
            self.logger.debug(f'Image {dgk} latest is {image_nvr}')

            image_build_event_id = image_build['creation_event_id']  # the brew event that created this build
            self.logger.info(f'Running a change assessment on {image_nvr} built at event {image_build_event_id}')

            # Very rarely, an image might need to pull a package that is not actually installed in the
            # builder image or in the final image.
            # e.g. https://github.com/openshift/ironic-ipa-downloader/blob/999c80f17472d5dbbd4775d901e1be026b239652/Dockerfile.ocp#L11-L14
            # This is programmatically undetectable through koji queries. So we allow extra scan-sources hints to
            # be placed in the image metadata.
            if self.config.scan_sources.extra_packages is not Missing:
                for package_details in self.config.scan_sources.extra_packages:
                    extra_package_name = package_details.name
                    extra_package_brew_tag = package_details.tag
                    # Example of queryHistory: https://gist.github.com/jupierce/943b845c07defe784522fd9fd76f4ab0
                    extra_latest_tagging_infos = koji_api.queryHistory(
                        table='tag_listing', tag=extra_package_brew_tag, package=extra_package_name, active=True
                    )['tag_listing']

                    if extra_latest_tagging_infos:
                        extra_latest_tagging_infos.sort(key=lambda event: event['create_event'])
                        # We have information about the most recent time this package was tagged into the
                        # relevant tag. Why the tagging event and not the build time? Well, the build could have been
                        # made long ago, but only tagged into the relevant tag recently.
                        extra_latest_tagging_event = extra_latest_tagging_infos[-1]['create_event']
                        self.logger.debug(
                            f'Checking image creation time against extra_packages {extra_package_name} in tag {extra_package_brew_tag} @ tagging event {extra_latest_tagging_event}'
                        )
                        if extra_latest_tagging_event > image_build_event_id:
                            return self, RebuildHint(
                                RebuildHintCode.PACKAGE_CHANGE,
                                f'Image {dgk} is sensitive to extra_packages {extra_package_name} which changed at event {extra_latest_tagging_event}',
                            )
                    else:
                        self.logger.warning(
                            f'{dgk} unable to find tagging event for for extra_packages {extra_package_name} in tag {extra_package_brew_tag} ; Possible metadata error.'
                        )

            # Collect build times from any parent/builder images used to create this image
            builders = list(self.config['from'].builder) or []
            builders.append(self.config['from'])  # Add the parent image to the builders
            for builder in builders:
                if builder.member:
                    # We can't determine if images are about to change. Defer to scan-sources.
                    continue

                if builder.image:
                    builder_image_name = builder.image
                elif builder.stream:
                    builder_image_name = runtime.resolve_stream(builder.stream).image
                else:
                    raise IOError(f'Unable to determine builder or parent image pullspec from {builder}')

                if "." in builder_image_name.split('/', 2)[0]:
                    # looks like full pullspec with domain name; e.g. "registry.redhat.io/ubi8/nodejs-12:1-45"
                    builder_image_url = builder_image_name
                else:
                    # Assume this is a org/repo name relative to brew; e.g. "openshift/ose-base:ubi8"
                    builder_image_url = self.runtime.resolve_brew_image_url(builder_image_name)

                builder_brew_build = ImageMetadata.builder_image_builds.get(builder_image_url, None)

                if not builder_brew_build:
                    latest_builder_image_info = Model(util.oc_image_info_for_arch(builder_image_url))
                    builder_info_labels = latest_builder_image_info.config.config.Labels
                    builder_nvr_list = [
                        builder_info_labels['com.redhat.component'],
                        builder_info_labels['version'],
                        builder_info_labels['release'],
                    ]

                    if not all(builder_nvr_list):
                        raise IOError(f'Unable to find nvr in {builder_info_labels}')

                    builder_image_nvr = '-'.join(builder_nvr_list)
                    builder_brew_build = koji_api.getBuild(builder_image_nvr)
                    ImageMetadata.builder_image_builds[builder_image_url] = builder_brew_build
                    self.logger.debug(
                        f'Found that builder or parent image {builder_image_url} has event {builder_brew_build["creation_event_id"]}'
                    )

                if image_build_event_id < builder_brew_build['creation_event_id']:
                    self.logger.info(f'will be rebuilt because a builder or parent image changed: {builder_image_name}')
                    return self, RebuildHint(
                        RebuildHintCode.BUILDER_CHANGING,
                        f'A builder or parent image {builder_image_name} has changed since {image_nvr} was built',
                    )

            self.logger.info("Getting RPMs contained in %s", image_nvr)
            bbii = BrewBuildRecordInspector(self.runtime, image_build)

            arch_archives = bbii.get_arch_archives()
            build_arches = set(arch_archives.keys())
            target_arches = set(self.get_arches())
            if target_arches != build_arches:
                # The latest brew build does not exactly match the required arches as specified in group.yml
                return self, RebuildHint(
                    RebuildHintCode.ARCHES_CHANGE,
                    f'Arches of {image_nvr}: ({build_arches}) does not match target arches {target_arches}',
                )

            # Build up a map of RPMs built by this group. It is the 'latest' builds of these RPMs
            # relative to the current assembly that matter in the forthcoming search -- not
            # necessarily the true-latest. i.e. if we are checking for changes in a 'stream' image,
            # we do not want to react because of an RPM build in the 'test' assembly.
            group_rpm_builds_nvrs: Dict[str, str] = dict()  # Maps package name to latest brew build nvr
            for rpm_meta in self.runtime.rpm_metas():
                latest_rpm_build = rpm_meta.get_latest_brew_build(default=None)
                if latest_rpm_build:
                    group_rpm_builds_nvrs[rpm_meta.get_package_name()] = latest_rpm_build['nvr']

            # Populate all rpms contained in the image build
            arch_rpms: Dict[str, List[Dict]] = {}  # arch => list of rpm dicts to check for updates in configured repos
            for arch, archive_inspector in arch_archives.items():
                # Example results of listing RPMs in an given imageID:
                # https://gist.github.com/jupierce/a8798858104dcf6dfa4bd1d6dd99d2d8
                rpm_entries = archive_inspector.get_installed_rpm_dicts()
                for rpm_entry in rpm_entries:
                    is_exempt, pattern = self.is_rpm_exempt(rpm_entry["name"])
                    if is_exempt:
                        self.logger.info(f"{to_nevra(rpm_entry)} is exempt from rpm change detection by '{pattern}'")
                        continue

                    build_id = rpm_entry['build_id']
                    build = koji_api.getBuild(build_id, brew.KojiWrapperOpts(caching=True))
                    package_name = build['package_name']
                    if package_name in changing_rpm_packages:
                        return self, RebuildHint(
                            RebuildHintCode.PACKAGE_CHANGE,
                            f'Image includes {package_name} which is also about to change',
                        )

                    latest_assembly_build_nvr = group_rpm_builds_nvrs.get(package_name, None)
                    if latest_assembly_build_nvr and latest_assembly_build_nvr == build['nvr']:
                        # The latest RPM build for this assembly is already installed and we know the RPM
                        # is not about to change. Ignore the installed package.
                        self.logger.debug(
                            f'Found latest assembly specific build ({latest_assembly_build_nvr}) for group package {package_name} is already installed in {dgk} archive; no tagging change search will occur'
                        )
                        continue
                    # Add this rpm_entry to arch_rpms in order to chech whether it is latest in repos
                    if arch not in arch_rpms:
                        arch_rpms[arch] = []
                    arch_rpms[arch].append(rpm_entry)

        if arch_rpms:
            self.logger.info('Checking whether any of the installed rpms is outdated')
            non_latest_rpms = await bbii.find_non_latest_rpms(arch_rpms)
            rebuild_hints = [
                f"Outdated RPM {installed_rpm} installed in {image_nvr} ({arch}) when {latest_rpm} was available in repo {repo}"
                for arch, non_latest in non_latest_rpms.items()
                for installed_rpm, latest_rpm, repo in non_latest
            ]
            if rebuild_hints:
                return self, RebuildHint(
                    RebuildHintCode.PACKAGE_CHANGE,
                    ";\n".join(rebuild_hints),
                )
        return self, RebuildHint(RebuildHintCode.BUILD_IS_UP_TO_DATE, 'No change detected')

    def covscan(self, cc: coverity.CoverityContext) -> bool:
        self.logger.info('Setting up for coverity scan')
        dgr = self.distgit_repo()
        with Dir(dgr.distgit_dir):
            if coverity.run_covscan(cc):
                cc.mark_results_done()
                return True
            else:
                self.logger.error('Error computing coverity results for this image')
                return False

    def calculate_config_digest(self, group_config, streams):
        """Fingerprint declared metadata for OKD and the current configuration for OCP."""
        is_okd = self.runtime.variant == BuildVariant.OKD
        ignore_keys = [
            "owners",
            "okd",
            "scan_sources",
            "content.source.ci_alignment",
            "content.source.git",
            "external_scanners",
            "delivery",
        ]  # list of keys that shouldn't be involved in config digest calculation
        # Use deepcopy to get a fully independent dict tree. Without this,
        # Model.primitive() returns non-lazy-loaded raw dict values as shared
        # references with self.config, and the `del p[seg]` loop below would
        # corrupt the original config by deleting keys from shared dicts.
        # See: https://redhat.atlassian.net/browse/ART-24592
        if is_okd:
            image_config: Dict[str, Any] = deepcopy(self._okd_config_for_digest)
            # OKD overrides are build inputs even though they have not been
            # merged into the declared configuration used for this digest.
            ignore_keys.remove('okd')
        else:
            image_config = deepcopy(self.config.primitive())

        # If there is a konflux stanza in the image config, merge it with the main config
        if 'konflux' in image_config:
            image_config = deep_merge(image_config, image_config['konflux'])

        group_config: Dict[str, Any] = group_config.primitive()
        streams: Dict[str, Any] = streams.primitive()

        # Remove image_config fields specified in ignore_keys
        for key in ignore_keys:
            c = image_config
            seg = None
            p = None
            for seg in key.split("."):
                if seg not in c:
                    p = None
                    break
                p = c
                c = c[seg]
            if p and seg:
                del p[seg]

        message = {
            "config": image_config,
        }

        repos = set(image_config.get("enabled_repos", []) + image_config.get("non_shipping_repos", []))
        okd_config = image_config.get('okd', {})
        if is_okd:
            repos.update(okd_config.get('enabled_repos', []) + okd_config.get('non_shipping_repos', []))
        if repos:
            # Use runtime.repos which handles both old-style and new-style configurations
            message["repos"] = {repo: self.runtime.repos[repo].to_dict() for repo in repos}

        builders = image_config.get("from", {}).get("builder", [])
        from_stream = image_config.get("from", {}).get("stream")
        referred_streams = {builder.get("stream") for builder in builders if builder.get("stream")}
        if from_stream:
            referred_streams.add(from_stream)
        if is_okd:
            okd_from = okd_config.get('from', {})
            referred_streams.update(
                builder['stream'] for builder in okd_from.get('builder', []) if builder.get('stream')
            )
            if okd_from.get('stream'):
                referred_streams.add(okd_from['stream'])
        if referred_streams:
            message["streams"] = {
                stream: self.runtime.resolve_stream(stream).get('image') for stream in referred_streams
            }

        # Avoid non serializable objects. Known to occur for PosixPath objects in content.source.modifications.
        def default(o):
            return f"<<non-serializable: {type(o).__qualname__}>>"

        digest = hashlib.sha256(json.dumps(message, sort_keys=True, default=default).encode("utf-8")).hexdigest()
        return "sha256:" + digest

    @property
    def canonical_builders_enabled(self) -> bool:
        """Returns whether canonical_builders is enabled for this image."""
        # canonical_builders_from_upstream can be overridden by every single image; if it's not, use the global one
        if self.config.canonical_builders_from_upstream is not Missing:
            canonical_builders_from_upstream = self.config.canonical_builders_from_upstream
        else:
            canonical_builders_from_upstream = self.runtime.group_config.canonical_builders_from_upstream

        if not isinstance(canonical_builders_from_upstream, bool):
            self.logger.warning(
                'Invalid value provided for "canonical_builders_from_upstream": %s, defaulting to False',
                canonical_builders_from_upstream,
            )
            return False
        return canonical_builders_from_upstream

    def get_konflux_build_attempts(self) -> int:
        """
        Returns the number of build attempts to use for Konflux builds.

        Checks configuration in the following order:
        1. Image metadata configuration (konflux.build_attempts)
        2. Group configuration (konflux.build_attempts)
        3. Default value (3 attempts)

        Returns:
            int: Number of build attempts
        """
        DEFAULT_BUILD_ATTEMPTS = 3

        # Check component-level override first
        if (component_override := self.config.konflux.build_attempts) not in [Missing, None]:
            attempts = int(component_override)
            source = "metadata config"
        # Check group-level override
        elif (group_override := self.runtime.group_config.konflux.build_attempts) not in [Missing, None]:
            attempts = int(group_override)
            source = "group config"
        else:
            attempts = DEFAULT_BUILD_ATTEMPTS
            source = "default"

        self.logger.info("Using %d Konflux build attempts for %s (source: %s)", attempts, self.distgit_key, source)

        return attempts

    def get_konflux_image_repo(self, default: str) -> str:
        """
        Returns the Konflux image repository for this image's builds.

        Checks configuration in the following order:
        1. Image metadata configuration (konflux.image_repo)
        2. Group configuration (konflux.image_repo)
        3. Provided default value (typically the CLI --image-repo option)

        Args:
            default: Fallback image repo if no override is configured

        Returns:
            str: The Konflux image repository URL
        """
        if (override := self.config.konflux.image_repo) not in [Missing, None] and str(override).strip():
            self.logger.info("Using per-image Konflux image repo for %s: %s", self.distgit_key, override)
            return str(override).strip()
        if (group_override := self.runtime.group_config.konflux.image_repo) not in [Missing, None] and str(
            group_override
        ).strip():
            return str(group_override).strip()
        return default

    def get_konflux_component_name(self, app_name: str) -> str:
        """Returns the Konflux Component resource name for regular image builds.

        Checks for an override in konflux.component.name_override first. If not set,
        falls back to the auto-generated name from util.konflux_image_component_name().
        Raises ValueError if the resulting name exceeds the Kubernetes 63-char limit.
        """
        override = self.config.konflux.component.name_override
        if override is not Missing and override:
            return str(override)
        name = util.konflux_image_component_name(app_name, self.distgit_key)
        if len(name) > 63:
            raise ValueError(
                f"[{self.distgit_key}] Konflux component name '{name}' is {len(name)} chars, "
                f"exceeding the 63-char limit. Set 'konflux.component.name_override' in the image config."
            )
        return name

    def get_konflux_bundle_component_name(self, app_name: str) -> str:
        """Returns the Konflux Component resource name for OLM bundle builds.

        Checks for an override in konflux.component.bundle_name_override first. If not set,
        falls back to the auto-generated name using the bundle short name.
        Raises ValueError if the resulting name exceeds the Kubernetes 63-char limit.
        """
        override = self.config.konflux.component.bundle_name_override
        if override is not Missing and override:
            return str(override)
        bundle_name = self.get_olm_bundle_short_name()
        name = util.konflux_image_component_name(app_name, bundle_name)
        if len(name) > 63:
            raise ValueError(
                f"[{self.distgit_key}] Konflux bundle component name '{name}' is {len(name)} chars, "
                f"exceeding the 63-char limit. Set 'konflux.component.bundle_name_override' in the image config."
            )
        return name

    def _validate_upstream_builder_stream(self) -> None:
        """
        When canonical_builders_from_upstream is enabled, validate that the upstream golang builder
        version has a corresponding stream defined in streams.yml.

        This validation happens early in initialization. If the upstream builder is not in our streams,
        a warning is logged and the default builder from metadata config will be used.

        The actual FROM replacement happens during rebase, which uses the stream pullspec if available.
        """
        # Check if this image has upstream source
        if not self.has_source():
            self.logger.warning(
                '[%s] canonical_builders_from_upstream is enabled but image does not have upstream source.',
                self.distgit_key,
            )
            return

        # Get the source resolution - this clones the source if not already cloned
        try:
            source_resolution = self.runtime.source_resolver.resolve_source(self)
        except (IOError, Exception) as e:
            # Source resolution can fail for various reasons (missing branch, network issues, etc.)
            # Log warning and continue - the build will use default builder
            error_msg = str(e)

            # Check if the error is due to unsubstituted template variables
            if '{MAJOR}' in error_msg or '{MINOR}' in error_msg:
                self.logger.warning(
                    '[%s] canonical_builders_from_upstream is enabled but source branch has unsubstituted '
                    'template variables: %s. This indicates a metadata template substitution issue. '
                    'Will use default builder from metadata config.',
                    self.distgit_key,
                    e,
                )
            else:
                self.logger.warning(
                    '[%s] canonical_builders_from_upstream is enabled but source could not be resolved: %s. '
                    'Will use default builder from metadata config.',
                    self.distgit_key,
                    e,
                )
            return

        if not source_resolution:
            self.logger.warning(
                '[%s] canonical_builders_from_upstream is enabled but source could not be resolved.',
                self.distgit_key,
            )
            return

        # Get the source directory
        source_dir = SourceResolver.get_source_dir(source_resolution, self)

        # Determine upstream's intended golang version from Dockerfile
        upstream_golang_version = self._determine_upstream_golang_version(source_dir)

        if not upstream_golang_version:
            # No golang version found in upstream Dockerfile
            # This is OK - upstream may be using a non-golang builder or image stream tags
            self.logger.info(
                '[%s] No golang version found in upstream Dockerfile. Will use default builder from metadata config.',
                self.distgit_key,
            )
            return

        # Check if we have a stream for this golang version
        # Stream names follow pattern: rhel-{el_version}-golang-{major}.{minor}
        # This can be a direct stream name OR an alias (e.g., rhel-9-golang-{GO_LATEST} -> rhel-9-golang-1.26)
        el_version = self.branch_el_target()
        stream_name = f'rhel-{el_version}-golang-{upstream_golang_version[0]}.{upstream_golang_version[1]}'

        # Use resolve_stream() to check if stream exists (handles both direct names and aliases)
        try:
            stream_config = self.runtime.resolve_stream(stream_name)
            # Stream found - log success
            # The rebase process will handle FROM replacement using this stream's pullspec
            stream_image = stream_config.image
            self.logger.info(
                '[%s] Upstream golang %s.%s matches stream "%s" -> %s',
                self.distgit_key,
                upstream_golang_version[0],
                upstream_golang_version[1],
                stream_name,
                stream_image,
            )
        except IOError:
            # Stream not found - log warning and continue with default
            self.logger.warning(
                '[%s] Upstream wants golang %s.%s but stream "%s" not found in streams.yml. '
                'Will use default builder from metadata config. '
                'If this golang version should be supported, add it to streams.yml.',
                self.distgit_key,
                upstream_golang_version[0],
                upstream_golang_version[1],
                stream_name,
            )

    def _determine_upstream_golang_version(self, source_dir: pathlib.Path) -> Optional[Tuple[int, int]]:
        """
        Determine the upstream intended golang version from builder images in the upstream Dockerfile.

        Parses the Dockerfile FROM clauses and extracts golang version from pullspec tags.
        Checks builder images before the final base image.

        Args:
            source_dir: Path to the upstream source directory (already includes content.source.path if applicable)

        Returns:
            Tuple of (major, minor) or None (e.g., (1, 21) or None)
        """
        df_name = self.config.content.source.dockerfile
        if not df_name:
            df_name = 'Dockerfile'

        df_path = source_dir.joinpath(df_name)

        try:
            with open(df_path) as f:
                dfp = DockerfileParser(fileobj=f)
                parent_images = dfp.parent_images

            # Check builder images first (everything except the last parent, which is the base)
            # Builders are more likely to have explicit golang version in their tags
            # e.g., FROM registry.ci.openshift.org/ocp/builder:rhel-9-golang-1.21 AS builder
            for pullspec in parent_images[:-1]:
                golang_version = extract_golang_version_from_pullspec(pullspec)
                if golang_version:
                    self.logger.info(
                        '[%s] Found upstream golang version %s.%s from builder: %s',
                        self.distgit_key,
                        golang_version[0],
                        golang_version[1],
                        pullspec,
                    )
                    return golang_version

            # If no builders have golang version, check the final base image
            if parent_images:
                golang_version = extract_golang_version_from_pullspec(parent_images[-1])
                if golang_version:
                    self.logger.info(
                        '[%s] Found upstream golang version %s.%s from base image: %s',
                        self.distgit_key,
                        golang_version[0],
                        golang_version[1],
                        parent_images[-1],
                    )
                    return golang_version

        except Exception as e:
            self.logger.warning('[%s] Failed determining upstream golang version: %s', self.distgit_key, e)
            return None

        self.logger.debug('[%s] Could not determine golang version from upstream Dockerfile', self.distgit_key)
        return None

    def _default_brew_target(self):
        """Returns derived brew target name from the distgit branch name"""
        return f"{self.branch()}-containers-candidate"

    @property
    def image_build_method(self):
        return self.config.image_build_method or self.runtime.group_config.default_image_build_method or "osbs2"

    def get_parent_members(self) -> "OrderedDict[str, Optional[ImageMetadata]]":
        """Get the dict of parent members for the given image metadata.
        If a parent is not loaded, its value will be None.
        """
        parent_members = OrderedDict()
        image_from = self.config.get('from', {})
        for parent in image_from.get("builder", []) + [image_from]:
            member_name = parent.get("member")
            if not member_name:
                continue
            member = self.runtime.resolve_image(member_name, required=False)
            if member is None:
                self.logger.warning(f"Parent member {member_name} not loaded for {self.distgit_key}")
            parent_members[member_name] = member
        return parent_members

    def get_okd_config(self) -> Model:
        """
        Return image configuration with OKD overrides applied for rebase and build.

        Clear OCP repositories before merging and replace an explicit OKD parent
        configuration in full, so OCP builder or member references cannot leak in.
        """
        base_config = self.config.primitive()
        base_config['enabled_repos'] = []
        if self.config.okd is Missing:
            return Model(base_config)

        self.logger.info('Merging OKD configuration into image configuration for %s', self.distgit_key)
        okd_config = self.config.okd.primitive()
        merged_config = deep_merge(base_config, okd_config)
        if 'from' in okd_config:
            merged_config['from'] = okd_config['from']
        return Model(merged_config)

    def is_cachi2_enabled(self):
        """
        Determine if cachi2 is enabled or not
        image config override > group config override > fallback to cachito config
        """

        cachi2_config_override = self.config.konflux.cachi2.enabled
        cachi2_group_override = self.runtime.group_config.konflux.cachi2.enabled

        if cachi2_config_override not in [Missing, None]:
            # If cachi2 override is defined in image metadata
            cachi2_enabled = cachi2_config_override
            source = "metadata config"

        elif cachi2_group_override not in [Missing, None]:
            # If cachi2 override is defined in group metadata
            cachi2_enabled = cachi2_group_override
            source = "group config"

        else:
            # Enable cachi2 based on cachito config
            cachi2_enabled = artlib_util.is_cachito_enabled(
                metadata=self, group_config=self.runtime.group_config, logger=self.logger
            )
            source = "cachito config"

        self.logger.info("cachi2 %s from %s", "enabled" if cachi2_enabled else "disabled", source)
        return cachi2_enabled

    def is_lockfile_generation_enabled(self) -> bool:
        """
        Determines whether lockfile generation is enabled for the current image configuration.

        The method checks preconditions in the following order:
        1. Network mode must be "hermetic" (lockfiles only for hermetic builds)
        2. Cachi2 feature must be enabled
        3. enabled_repos must be defined and not empty
        4. Lockfile generation overrides:
           - Image metadata configuration (`self.config.konflux.cachi2.lockfile.enabled`)
           - Group configuration (`self.runtime.group_config.konflux.cachi2.lockfile.enabled`)
        If no override is set, lockfile generation defaults to enabled.

        Returns:
            bool: True if lockfile generation is enabled, False otherwise.
        """
        # Early network mode check - lockfiles only for hermetic builds
        network_mode = self.get_konflux_network_mode()
        if network_mode != "hermetic":
            self.logger.info(f"Lockfile generation disabled: network mode is '{network_mode}' (requires 'hermetic')")
            return False

        lockfile_enabled = True

        # First check: cachi2 must be enabled
        cachi2_enabled = self.is_cachi2_enabled()
        if not cachi2_enabled:
            return False

        # Second check: enabled_repos must exist and not be empty
        enabled_repos = self.config.get("enabled_repos", [])
        if not enabled_repos:
            self.logger.info("Lockfile generation disabled: enabled_repos is empty or not defined")
            return False

        # Third check: lockfile-specific overrides
        source = None
        lockfile_config_override = self.config.konflux.cachi2.lockfile.enabled

        if lockfile_config_override not in [Missing, None]:
            lockfile_enabled = bool(lockfile_config_override)
            source = "metadata config"

        elif (lockfile_group_override := self.runtime.group_config.konflux.cachi2.lockfile.enabled) not in [
            Missing,
            None,
        ]:
            lockfile_enabled = bool(lockfile_group_override)
            source = "group config"

        self.logger.info(f"Lockfile generation set from {source} {lockfile_enabled}")

        return lockfile_enabled

    def get_lockfile_backend(self) -> str:
        """
        Determine the lockfile backend to use.

        Checks in order:
            1. Image config: konflux.cachi2.lockfile.backend
            2. Group config: konflux.cachi2.lockfile.backend
            3. Default: "rpm-lockfile-prototype"

        Return Value(s):
            str: The lockfile backend name.
        """
        image_backend = self.config.konflux.cachi2.lockfile.get("backend")
        group_backend = self.runtime.group_config.konflux.cachi2.lockfile.get("backend")

        backend = image_backend or group_backend or "rpm-lockfile-prototype"

        self.logger.info(f"Lockfile backend: {backend}")
        return backend

    def is_dnf_modules_enable_enabled(self) -> bool:
        """
        Determines whether DNF module enablement command injection is enabled.

        Checks configuration in the following order:
        1. Image metadata configuration (konflux.cachi2.lockfile.dnf_modules_enable)
        2. Group configuration (runtime.group_config.konflux.cachi2.lockfile.dnf_modules_enable)

        If neither is set, DNF modules enablement defaults to enabled (True).

        Returns:
            bool: True if DNF module enablement injection is enabled, False otherwise.
        """
        dnf_modules_enable_config_override = self.config.konflux.cachi2.lockfile.dnf_modules_enable
        if dnf_modules_enable_config_override not in [Missing, None]:
            dnf_modules_enable = bool(dnf_modules_enable_config_override)
            self.logger.info(f"DNF modules enablement set from metadata config: {dnf_modules_enable}")
            return dnf_modules_enable

        dnf_modules_enable_group_override = self.runtime.group_config.konflux.cachi2.lockfile.dnf_modules_enable
        if dnf_modules_enable_group_override not in [Missing, None]:
            dnf_modules_enable = bool(dnf_modules_enable_group_override)
            self.logger.info(f"DNF modules enablement set from group config: {dnf_modules_enable}")
            return dnf_modules_enable

        return True

    def is_cross_arch_enabled(self) -> bool:
        """
        Determines whether cross-architecture lockfile inclusion is enabled.

        Checks configuration in the following order:
        1. Image metadata configuration (konflux.cachi2.lockfile.cross_arch)
        2. Group configuration (runtime.group_config.konflux.cachi2.lockfile.cross_arch)

        If neither is set, cross-architecture inclusion defaults to disabled (False).

        Returns:
            bool: True if cross-architecture lockfile inclusion is enabled, False otherwise.
        """
        cross_arch_config_override = self.config.konflux.cachi2.lockfile.cross_arch
        if cross_arch_config_override not in [Missing, None]:
            cross_arch = bool(cross_arch_config_override)
            self.logger.info(f"Cross-architecture lockfile inclusion set from metadata config: {cross_arch}")
            return cross_arch

        cross_arch_group_override = self.runtime.group_config.konflux.cachi2.lockfile.cross_arch
        if cross_arch_group_override not in [Missing, None]:
            cross_arch = bool(cross_arch_group_override)
            self.logger.info(f"Cross-architecture lockfile inclusion set from group config: {cross_arch}")
            return cross_arch

        return False

    async def fetch_rpms_from_build(self) -> set[str]:
        """
        Fetch RPM packages from database installed_rpms field.

        Returns either the full image RPM set or difference from parent packages,
        based on the inspect_parent configuration. Caches result in installed_rpms attribute.

        When resolving the latest build, uses the latest successful
        Konflux build (outcome SUCCESS), including base/golang images after inline snapshot→release.

        Returns:
            set[str]: Source RPM package names - full set if inspect_parent=False,
                     otherwise difference between this image's packages and parent packages
        """
        if hasattr(self, 'installed_rpms') and self.installed_rpms is not None:
            self.logger.debug(f"Using cached installed_rpms for {self.distgit_key}: {len(self.installed_rpms)} RPMs")
            return set(self.installed_rpms)

        try:
            base_search_params = {
                'group': self.runtime.group,
                'engine': self.runtime.build_system,
                'name': self.distgit_key,
                'assembly': self.runtime.assembly,
            }
            build = await self.runtime.konflux_db.get_latest_build(
                **base_search_params, outcome=KonfluxBuildOutcome.SUCCESS
            )

            if not build:
                self.logger.debug(f"No build record found for {self.distgit_key}/{self.runtime.group}")
                self.installed_rpms = []
                return set()

            rpms = set(build.installed_rpms or [])

            if not rpms:
                self.logger.debug(
                    f"Build record for {self.distgit_key} has no installed_rpms, skipping parent calculation"
                )
                self.installed_rpms = []
                return set()

            self.installed_rpms = list(rpms)
            return rpms

        except Exception as e:
            self.logger.error(f"Failed to fetch RPMs for {self.distgit_key}/{self.runtime.group}: {e}")
            self.installed_rpms = []
            return set()

    async def get_lockfile_rpms_to_install(self) -> set[str]:
        """
        Get the union of RPMs from build and lockfile configuration for lockfile generation.

        This method returns the union of RPMs from two sources:
        1. RPMs from the build database (via fetch_rpms_from_build)
        2. RPMs defined in meta.config.konflux.cachi2.lockfile.rpms

        The method follows the same pattern as other lockfile-related methods,
        checking if lockfile generation is enabled before proceeding.

        Returns:
            set[str]: Union of RPM package names from both sources, or empty set if
                     lockfile generation is not enabled
        """

        # Get RPMs from build
        rpms_from_build = await self.fetch_rpms_from_build()

        # Get RPMs from lockfile config
        rpms_from_config = set()
        lockfile_rpms = self.config.konflux.cachi2.lockfile.get('rpms', [])
        if lockfile_rpms not in [Missing, None]:
            rpms_from_config = set(lockfile_rpms)
            if rpms_from_config:  # Only log if there are actually RPMs
                self.logger.info(f'{self.distgit_key} adding {len(rpms_from_config)} RPMs from lockfile config')

        # Return union of both sources
        return rpms_from_build.union(rpms_from_config)

    def get_lockfile_modules_to_install(self) -> set[str]:
        """
        Get module names for lockfile generation from configuration.

        Follows the same pattern as get_lockfile_rpms_to_install() for consistency.
        Configuration path: konflux.cachi2.lockfile.modules

        Returns:
            set[str]: Module names specified in lockfile configuration
        """
        modules_from_config = set()
        lockfile_modules = self.config.konflux.cachi2.lockfile.get('modules', [])

        if lockfile_modules not in [Missing, None]:
            modules_from_config = set(lockfile_modules)
            if modules_from_config:
                self.logger.info(f'{self.distgit_key} adding {len(modules_from_config)} modules from lockfile config')

        return modules_from_config

    def get_enabled_repos(self) -> set[str]:
        """
        Get enabled repositories for lockfile generation.

        A repo is considered enabled only if it is BOTH:
        1. Enabled in group.yml (Repo.enabled == True)
        2. Listed in this image's enabled_repos config

        Returns:
            set[str]: Repository names enabled for this image
        """
        image_enabled_repos = set(self.config.get("enabled_repos", []))
        if not image_enabled_repos:
            return set()

        # Get globally enabled repos from group config
        globally_enabled = {r.name for r in self.runtime.repos.values() if r.enabled}

        # Return intersection - repos must be enabled in BOTH places
        return globally_enabled & image_enabled_repos

    def is_artifact_lockfile_enabled(self) -> bool:
        """
        Determines whether artifact lockfile generation is enabled for the current image configuration.

        The method checks preconditions in the following order:
        1. Cachi2 feature must be enabled
        2. Artifact resources must be defined and not empty
        3. Artifact lockfile generation overrides:
           - Image metadata configuration (`self.config.konflux.cachi2.artifact_lockfile.enabled`)
           - Group configuration (`self.runtime.group_config.konflux.cachi2.artifact_lockfile.enabled`)
        If no override is set, artifact lockfile generation defaults to enabled.

        Returns:
            bool: True if artifact lockfile generation is enabled, False otherwise.
        """
        artifact_lockfile_enabled = True

        # First check: cachi2 must be enabled
        cachi2_enabled = self.is_cachi2_enabled()
        if not cachi2_enabled:
            return False

        # Second check: artifact resources must exist and not be empty
        artifact_resources = self.config.konflux.cachi2.artifact_lockfile.resources
        if artifact_resources in [Missing, None] or not artifact_resources:
            self.logger.info("Artifact lockfile generation disabled: artifact resources not defined")
            return False

        # Third check: artifact lockfile-specific overrides
        artifact_lockfile_config_override = self.config.konflux.cachi2.artifact_lockfile.enabled
        if artifact_lockfile_config_override not in [Missing, None]:
            artifact_lockfile_enabled = bool(artifact_lockfile_config_override)
            self.logger.info(f"Artifact lockfile generation set from metadata config {artifact_lockfile_enabled}")
        else:
            artifact_lockfile_group_override = self.runtime.group_config.konflux.cachi2.artifact_lockfile.enabled
            if artifact_lockfile_group_override not in [Missing, None]:
                artifact_lockfile_enabled = bool(artifact_lockfile_group_override)
                self.logger.info(f"Artifact lockfile generation set from group config {artifact_lockfile_enabled}")

        return artifact_lockfile_enabled

    def is_base_image(self) -> bool:
        """
        Determines whether this image is configured as a base image.

        Base images are identified by the base_only: true configuration field.
        These images require special snapshot-to-release workflow processing
        to generate dual URLs for streams.yml updates.

        Returns:
            bool: True if this is a base image (base_only: true), False otherwise
        """
        base_only_config = self.config.base_only
        if base_only_config not in [Missing, None]:
            return bool(base_only_config)
        return False

    def is_golang_builder(self) -> bool:
        """
        Determines whether this image is a golang builder image.

        Returns:
            bool: True if this is a golang builder image, False otherwise
        """
        if not hasattr(self.config, 'name'):
            return False

        image_name = self.config.name
        return image_name == GOLANG_BUILDER_IMAGE_NAME or image_name == 'openshift/golang-builder'

    def should_trigger_base_image_release(self) -> bool:
        """
        Determines whether this image should trigger the base image release workflow.

        The method checks preconditions in the following order:
        0. OKD never uses RH base-image snapshot→release
        1. For ``test`` assemblies, skip core OCP and products without a base-image release target
        2. Image metadata ``base_image_release.force`` set to true enables workflow
        3. Image must be ``base_only`` (golang builders are excluded — they use the shipment MR path)
        4. Base image release enabled override:
           - Image metadata configuration (``self.config.base_image_release.enabled``)
           - Group configuration (``self.runtime.group_config.base_image_release.enabled``)
           If no override is set for step 4, the enabled flag defaults to True.

        Returns:
            bool: True if base image release workflow should be triggered, False otherwise.
        """
        if self.runtime.variant is BuildVariant.OKD:
            return False

        if self.runtime.assembly == "test":
            product_config = find_product_config(self.runtime.product)
            if self.runtime.variant is BuildVariant.OCP or not product_config or not product_config.base_image_release:
                self.logger.info("Skipping base image release for test assembly of %s", self.runtime.product)
                return False

        base_image_release_force_override = self.config.base_image_release.force
        if base_image_release_force_override not in [Missing, None] and bool(base_image_release_force_override):
            self.logger.info("Base image release force enabled from metadata config True")
            return True

        if not self.is_base_image():
            return False

        source = None
        base_image_release_enabled = True
        base_image_release_config_override = self.config.base_image_release.enabled

        if base_image_release_config_override not in [Missing, None]:
            base_image_release_enabled = bool(base_image_release_config_override)
            source = "metadata config"
        else:
            base_image_release_group_override = self.runtime.group_config.base_image_release.enabled
            if base_image_release_group_override not in [Missing, None]:
                base_image_release_enabled = bool(base_image_release_group_override)
                source = "group config"

        self.logger.info(f"Base image release enabled set from {source} {base_image_release_enabled}")
        return base_image_release_enabled

    def should_create_golang_builder_shipment(self) -> bool:
        """
        Whether to create an ocp-shipment-data MR after a successful golang builder build.

        Gates (in order):
        0. Variant must be OCP — OKD never uses RH registry releases
        1. Assembly must not be ``test``
        2. Image must be a golang builder
        3. Respects ``base_image_release.enabled`` at image or group level (defaults True)

        Returns:
            bool: True if a golang builder shipment MR should be created, False otherwise.
        """
        if self.runtime.variant is BuildVariant.OKD:
            return False

        if self.runtime.assembly == "test":
            self.logger.info("Skipping golang builder shipment for test assembly")
            return False

        if not self.is_golang_builder():
            return False

        enabled = True
        source = None
        config_override = self.config.base_image_release.enabled
        if config_override not in [Missing, None]:
            enabled = bool(config_override)
            source = "metadata config"
        else:
            group_override = self.runtime.group_config.base_image_release.enabled
            if group_override not in [Missing, None]:
                enabled = bool(group_override)
                source = "group config"

        self.logger.info(f"Golang builder shipment enabled set from {source} {enabled}")
        return enabled

    def is_base_image_release_quay_fallback_enabled(self) -> bool:
        """
        When False and ``should_trigger_base_image_release()`` applies, late parent resolve
        must not fall back to Konflux ``image_pullspec`` if the ``registry.redhat.io`` delivery mirror
        (``openshift/golang-builder`` for golang builders, ``openshift/art-images-base`` for other base_only images)
        is unreachable (rebase fails instead).

        Image ``base_image_release.quay_fallback`` overrides group; default True
        (same pattern as ``konflux.cachi2.lockfile.enabled``).
        """
        base_image_release_quay_fallback_config_override = self.config.base_image_release.quay_fallback
        if base_image_release_quay_fallback_config_override not in [Missing, None]:
            return bool(base_image_release_quay_fallback_config_override)
        else:
            base_image_release_quay_fallback_group_override = self.runtime.group_config.base_image_release.quay_fallback
            if base_image_release_quay_fallback_group_override not in [Missing, None]:
                return bool(base_image_release_quay_fallback_group_override)

        return True

    def get_required_artifacts(self) -> list:
        """
        Get list of required artifacts from image config.

        Returns:
            list[dict]: List of generic URL resources or Maven artifact resources.
        """
        if not self.is_artifact_lockfile_enabled():
            return []

        resources = self.config.konflux.cachi2.artifact_lockfile.resources
        if resources in [Missing, None]:
            return []

        # Normalize to list of dicts
        normalized = []
        for resource in resources:
            if isinstance(resource, str):
                # Simple URL string - filename will be extracted from URL
                normalized.append({'url': resource, 'filename': None})
            elif isinstance(resource, dict):
                if resource.get('type') == 'maven':
                    normalized.append(
                        {
                            'type': 'maven',
                            'filename': resource.get('filename', None),
                            'attributes': dict(resource['attributes']),
                        }
                    )
                else:
                    # Object format with url and optional filename
                    normalized.append({'url': resource['url'], 'filename': resource.get('filename', None)})

        return normalized
