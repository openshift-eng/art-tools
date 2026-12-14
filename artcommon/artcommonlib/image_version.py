"""Version resolution and ordering for fixed-version layered-product images."""

import re
from collections.abc import Mapping
from datetime import datetime

from artcommonlib.release_util import split_el_suffix_in_release
from artcommonlib.rpm_utils import NVR, compare_nvr
from artcommonlib.util import product_version_from_group_name


def resolve_build_version(group: str, version: str) -> str:
    """Resolve auto to the group's MAJOR.MINOR.0; preserve explicit versions."""
    if version != 'auto':
        return version
    group_version = product_version_from_group_name(group)
    if group_version is None:
        raise ValueError(
            f"Cannot resolve version '{version}' for group {group}: expected a group ending in MAJOR.MINOR"
        )
    return f'{group_version[0]}.{group_version[1]}.0'


def get_image_build_ordering(group: str, group_config: Mapping) -> str:
    """Validate the independent group policy, defaulting to ordinary NVR ordering."""
    ordering = group_config.get('image_build_ordering', 'nvr')
    if ordering not in ('nvr', 'timestamp'):
        raise ValueError('image_build_ordering must be nvr or timestamp')
    if ordering == 'timestamp':
        if not isinstance(group, str) or group.startswith(('openshift-', 'okd-')):
            raise ValueError('timestamp image_build_ordering is only supported for layered products')
        if group_config.get('version') != 'auto':
            raise ValueError('timestamp image_build_ordering requires version: auto')
        resolve_build_version(group, 'auto')
    return ordering


def image_build_target(release: str) -> str:
    """Match the major-only target persisted in Konflux, preserving el/scos."""
    suffix = split_el_suffix_in_release(release)[1]
    if suffix is None:
        raise ValueError('timestamp ordering requires a RHEL target and variant in the release')
    return re.sub(r'_\d+$', '', suffix)


def _build_timestamp(nvr: NVR) -> datetime:
    release = nvr['release'] or ''
    match = re.match(r'^(\d{14}|\d{12})(?=\.|$)', release)
    if match:
        timestamp = match.group(1)
        try:
            return datetime.strptime(timestamp, '%Y%m%d%H%M%S' if len(timestamp) == 14 else '%Y%m%d%H%M')
        except ValueError:
            pass
    raise ValueError(f"timestamp ordering requires a valid leading build timestamp in release '{release}'")


def validate_timestamp_nvr(nvr: NVR, group: str) -> None:
    """Require normalized incoming image versions and a valid build timestamp."""
    get_image_build_ordering(group, {'version': 'auto', 'image_build_ordering': 'timestamp'})
    expected = resolve_build_version(group, 'auto')
    if (nvr['version'] or '').lstrip('v') != expected:
        raise ValueError(f"timestamp ordering requires image version {expected} for {group}; got {nvr['version']}")
    _build_timestamp(nvr)
    image_build_target(nvr['release'] or '')


def compare_image_nvr(
    incoming: NVR,
    previous: NVR,
    *,
    group: str,
    image_build_ordering: str = 'nvr',
    ignore_name: bool = False,
) -> int:
    """Use timestamps when opted in; retain ordinary NVR ordering otherwise.

    Callers must scope both builds to the same group and variant. Historical
    nonzero patches are accepted only for the previous build, on the same train
    and RHEL target. Equal timestamps identify a valid reuse only for an exact NVR.
    """
    if image_build_ordering == 'nvr':
        return compare_nvr(incoming, previous, ignore_name=ignore_name)
    if image_build_ordering != 'timestamp':
        raise ValueError('image_build_ordering must be nvr or timestamp')

    validate_timestamp_nvr(incoming, group)
    train = product_version_from_group_name(group)
    previous_version = re.fullmatch(r'v?(\d+)\.(\d+)(?:\.\d+)?', previous['version'] or '')
    if (
        incoming['name'] != previous['name']
        or not previous_version
        or tuple(map(int, previous_version.groups())) != train
    ):
        raise ValueError('timestamp ordering requires the same image component and major/minor train')
    if image_build_target(incoming['release'] or '') != image_build_target(previous['release'] or ''):
        raise ValueError('timestamp ordering requires the same RHEL target and variant')
    incoming_time, previous_time = _build_timestamp(incoming), _build_timestamp(previous)
    if incoming_time == previous_time and incoming != previous:
        raise ValueError('timestamp ordering cannot order different image NVRs with the same build timestamp')
    return (incoming_time > previous_time) - (incoming_time < previous_time)
