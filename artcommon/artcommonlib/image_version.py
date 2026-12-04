"""Version resolution and ordering for fixed-version layered-product images."""

import re
from datetime import datetime

from artcommonlib.release_util import split_el_suffix_in_release
from artcommonlib.rpm_utils import NVR, compare_nvr
from artcommonlib.util import product_version_from_group_name

AUTO_VERSION_MODES = ('auto', 'auto-force')


def resolve_build_version(group: str, version: str) -> str:
    """Resolve automatic versions to the group's MAJOR.MINOR.0."""
    if version not in AUTO_VERSION_MODES:
        return version
    if version == 'auto-force' and group.startswith(('openshift-', 'okd-')):
        raise ValueError('auto-force is only supported for layered products')
    group_version = product_version_from_group_name(group)
    if group_version is None:
        raise ValueError(
            f"Cannot resolve version '{version}' for group {group}: expected a group ending in MAJOR.MINOR"
        )
    return f'{group_version[0]}.{group_version[1]}.0'


def _build_timestamp(nvr: NVR) -> datetime:
    release = nvr['release'] or ''
    match = re.match(r'^(\d{14}|\d{12})(?=\.|$)', release)
    if match:
        timestamp = match.group(1)
        try:
            return datetime.strptime(timestamp, '%Y%m%d%H%M%S' if len(timestamp) == 14 else '%Y%m%d%H%M')
        except ValueError:
            pass
    raise ValueError(f"auto-force requires a valid leading build timestamp in release '{release}'")


def validate_auto_force_nvr(nvr: NVR, group: str) -> None:
    """Require normalized incoming image versions and a valid build timestamp."""
    expected = resolve_build_version(group, 'auto-force')
    if (nvr['version'] or '').lstrip('v') != expected:
        raise ValueError(f"auto-force requires image version {expected} for {group}; got {nvr['version']}")
    _build_timestamp(nvr)


def compare_image_nvr(
    incoming: NVR,
    previous: NVR,
    *,
    group: str,
    version_policy: str | None = None,
    ignore_name: bool = False,
) -> int:
    """Use timestamps for auto-force images; retain ordinary NVR ordering otherwise.

    Callers must scope both builds to the same group and variant. Historical
    nonzero patches are accepted only for the previous build, on the same train
    and RHEL target. Equal timestamps identify a valid reuse only for an exact NVR.
    """
    if version_policy != 'auto-force':
        return compare_nvr(incoming, previous, ignore_name=ignore_name)

    validate_auto_force_nvr(incoming, group)
    train = product_version_from_group_name(group)
    previous_version = re.fullmatch(r'v?(\d+)\.(\d+)\.\d+', previous['version'] or '')
    if (
        incoming['name'] != previous['name']
        or not previous_version
        or tuple(map(int, previous_version.groups())) != train
    ):
        raise ValueError('auto-force requires the same image component and major/minor train')
    incoming_el = split_el_suffix_in_release(incoming['release'] or '')[1]
    previous_el = split_el_suffix_in_release(previous['release'] or '')[1]
    # Match the major-only el_target stored in Konflux build records.
    if incoming_el is not None:
        incoming_el = re.sub(r'_\d+$', '', incoming_el)
    if previous_el is not None:
        previous_el = re.sub(r'_\d+$', '', previous_el)
    if incoming_el is None or incoming_el != previous_el:
        raise ValueError('auto-force requires the same RHEL target and variant')
    incoming_time, previous_time = _build_timestamp(incoming), _build_timestamp(previous)
    if incoming_time == previous_time and incoming != previous:
        raise ValueError('auto-force cannot order different image NVRs with the same build timestamp')
    return (incoming_time > previous_time) - (incoming_time < previous_time)
