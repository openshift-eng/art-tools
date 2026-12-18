"""Resolve RHCOS security tracker aliases against ART image metadata and builds."""

from typing import TYPE_CHECKING

from artcommonlib import arch_util
from artcommonlib.release_util import isolate_el_version_in_release
from artcommonlib.rhcos import is_rhcos_from_art
from artcommonlib.rpm_utils import parse_nvr

from elliottlib.bzutil import is_rhcos_pscomponent

if TYPE_CHECKING:
    from elliottlib.imagecfg import ImageMetadata
    from elliottlib.runtime import Runtime


def get_rhcos_image_metas(runtime: 'Runtime', pscomponent: str) -> list['ImageMetadata']:
    """Resolve generic or RHEL-specific RHCOS aliases to ART image metadata."""
    if not is_rhcos_pscomponent(pscomponent) or not is_rhcos_from_art(runtime.group_config):
        return []
    el_target = None if pscomponent == 'rhcos' else int(pscomponent.rsplit('-', 1)[1])
    return [
        image
        for image in runtime.image_metas()
        if image.config.konflux.post_build == 'rhcos_node_image'
        and (el_target is None or image.branch_el_target() == el_target)
    ]


def rhcos_tracker_matches_builds(runtime: 'Runtime', pscomponent: str, nvrs: list[str]) -> bool:
    """Match RHCOS aliases to Brew builds or ART builds of the requested RHEL version."""
    if not is_rhcos_pscomponent(pscomponent):
        return False
    builds = [parse_nvr(nvr) for nvr in nvrs]
    if not is_rhcos_from_art(runtime.group_config):
        return any(build['name'] in arch_util.RHCOS_BREW_COMPONENTS for build in builds)
    components = {
        (image.get_component_name(), image.branch_el_target()) for image in get_rhcos_image_metas(runtime, pscomponent)
    }
    return any((build['name'], isolate_el_version_in_release(build['release'])) in components for build in builds)
