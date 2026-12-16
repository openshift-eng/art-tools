import json

from artcommonlib import logutil
from artcommonlib.arch_util import go_arch_for_brew_arch
from artcommonlib.model import ListModel, Model
from artcommonlib.oc_image_info import oc_image_info__cached
from artcommonlib.runtime import GroupRuntime

# Historically the only RHCOS container was 'machine-os-content'; see
# https://github.com/openshift/machine-config-operator/blob/master/docs/OSUpgrades.md
# But with OCP 4.12 this changed, see
# https://github.com/coreos/enhancements/blob/main/os/coreos-layering.md
default_primary_container = dict(name="machine-os-content", build_metadata_key="oscontainer", primary=True)

logger = logutil.get_logger(__name__)


class RhcosMissingContainerException(Exception):
    """
    Thrown when group.yml configuration expects an RHCOS container but it is
    not available as specified in the RHCOS metadata.
    """

    pass


def is_rhcos_from_art(group_config: Model | dict) -> bool:
    """
    Return whether RHCOS builds come from ART rather than the RHCOS team.

    This source flag is independent of rhcos.mirror_to_release_dev, which controls
    payload mirroring. Existing groups default to the RHCOS team's release flow.
    """
    return group_config.get('rhcos', {}).get('from_art', False)


def get_container_configs(runtime: GroupRuntime):
    """
    look up the group.yml configuration for RHCOS container(s) for this group, or create if missing.
    @return ListModel with Model entries like ^^ default_primary_container
    """
    return runtime.group_config.rhcos.payload_tags or ListModel([default_primary_container])


def get_container_names(runtime: GroupRuntime):
    """
    look up the payload tags of the group.yml-configured RHCOS container(s) for this group
    @return list of container names
    """
    return {tag.name for tag in get_container_configs(runtime)}


def get_primary_container_conf(runtime: GroupRuntime):
    """
    look up the group.yml-configured primary RHCOS container for this group.
    @return Model with entries for name and build_metadata_key
    """
    for tag in get_container_configs(runtime):
        if tag.primary:
            return tag
    raise Exception("Need to provide a group.yml rhcos.payload_tags entry with primary=true")


def get_primary_container_name(runtime: GroupRuntime):
    """
    convenience method to retrieve configured primary RHCOS container name
    @return primary container name (used in payload tag)
    """
    return get_primary_container_conf(runtime).name


def get_container_pullspec(build_meta: dict, container_conf: Model) -> str:
    """
    determine the container pullspec from the RHCOS build meta and config
    @return full container pullspec string (registry/repo@sha256:...)
    """
    key = container_conf.build_metadata_key
    if key not in build_meta:
        raise RhcosMissingContainerException(
            f"RHCOS build {build_meta['buildid']} has no '{key}' attribute in its metadata"
        )

    container = build_meta[key]

    if 'digest' in container:
        # "oscontainer": {
        #   "digest": "sha256:04b54950ce2...",
        #   "image": "quay.io/openshift-release-dev/ocp-v4.0-art-dev"
        # },
        return container['image'] + "@" + container['digest']

    # "base-oscontainer": {
    #     "image": "registry.ci.openshift.org/rhcos/rhel-coreos@sha256:b8e1064cae637f..."
    # },
    return container['image']


def get_build_id_from_rhcos_pullspec(pullspec, registry_config: str = None) -> str:
    """
    Extract the RHCOS build ID from an image pullspec.
    - Starting from 4.16, the version is extracted from a new label "org.opencontainers.image.version". Prefer this if present and fall back to the "version" label if not.
    - Starting with 4.19, we also support layered RHCOS images, which have a label "coreos.build.manifest-list-tag" that contains the build ID for the image. The base rhel layer buildID is preserved in the "org.opencontainers.image.version" label.

    :param pullspec: The image pullspec to extract the build ID from.
    :param registry_config: Optional path to registry auth config file.

    :return: The extracted build ID as a string.

    :raises:
    - ChildProcessError if the `oc image info` command fails to fetch the build info.
    - Exception if the required labels are not found in the image info.
    """

    logger.info(f"Looking up BuildID from RHCOS pullspec: {pullspec}")

    image_info_str = oc_image_info__cached(pullspec, registry_config=registry_config)
    image_info = Model(json.loads(image_info_str))
    labels = image_info.config.config.Labels

    # only layered rhcos will have coreos.build.manifest-list-tag
    manifest_tag_label = labels.get('coreos.build.manifest-list-tag')
    image_version_label = labels.get('org.opencontainers.image.version')
    if manifest_tag_label and "node-image" in manifest_tag_label:
        # Layered RHCOS (node image or extensions) has manifest-list-tag like:
        #   node image:  4.21-9.6-202602041851-node-image
        #   extensions:  4.19-9.6-202505081313-node-image-extensions
        # Parse into OCP ystream build_id: 4.21.9.6.202602041851-0
        list_tag = manifest_tag_label.split('-')
        build_id = f"{list_tag[0]}.{list_tag[1]}.{list_tag[2]}-0"
    elif image_version_label:
        # for non-layered rhcos, org.opencontainers.image.version contains the build_id directly
        build_id = image_version_label
    else:
        # for 4.12 old build labels looks like version=412.86.202511191939-0
        build_id = labels.version

    if not build_id:
        raise Exception(f'Unable to determine build_id from: {pullspec}. Retrieved image info: {image_info_str}')
    logger.info(f"Found BuildID: {build_id}")
    return build_id


def get_latest_layered_rhcos_build(container_conf: Model, arch: str, registry_config: str = None):
    """
    Get the latest Layered RHCOS build ID and pullspec for the specified rhcos container configuration.

    :param container_conf: Payload tag config Model from group.yml (exposes rhel_build_id_index, rhcos_index_tag, etc.)
    :param arch: Brew architecture (e.g., 'x86_64', 'aarch64')
    :param registry_config: Optional path to registry auth config file
    :return: Tuple of (build_id, pullspec)
    """
    brew_arch = go_arch_for_brew_arch(arch)

    # Get build_id from rhel_build_id_index
    rhel_info_str = oc_image_info__cached(
        container_conf.rhel_build_id_index, f'--filter-by-os={brew_arch}', registry_config=registry_config
    )
    rhel_info = json.loads(rhel_info_str)
    build_id = rhel_info['config']['config']['Labels']["org.opencontainers.image.version"]

    if container_conf.rhel_build_id_index == container_conf.rhcos_index_tag:
        digest = rhel_info['digest']
    else:
        rhcos_info_str = oc_image_info__cached(
            container_conf.rhcos_index_tag, f'--filter-by-os={brew_arch}', registry_config=registry_config
        )
        digest = json.loads(rhcos_info_str)['digest']

    # Pin the digest against the same repository the index tag was resolved from, so the
    # resulting pullspec is always retrievable. RHCOS images are published only to the repo
    # referenced in config (e.g. ocp-v4.0-art-dev); reconstructing a different repo can yield
    # a pullspec whose manifest does not exist there.
    repo = container_conf.rhcos_index_tag.split('@', 1)[0].rsplit(':', 1)[0]
    pullspec = f"{repo}@{digest}"
    return build_id, pullspec
