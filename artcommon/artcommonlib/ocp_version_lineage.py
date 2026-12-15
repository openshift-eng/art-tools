"""
Scoped OCP version relationship helpers.

Different features need different "next/previous" semantics (standard train,
bridge siblings, release schedules, bug workflow). Use the feature-specific
helpers in this module rather than generic version arithmetic.
"""

import semver
from artcommonlib.constants import LAST_OCP_MINOR_VERSION, OCP5_BRIDGE_MINOR_BASE


def is_ocp5_bridge_group(major: int, minor: int) -> bool:
    """Return True for OCP 5.x compat bridge groups (e.g. openshift-4.23)."""
    return major == 4 and minor >= OCP5_BRIDGE_MINOR_BASE


def get_ocp5_basis_release(bridge_major: int, bridge_minor: int) -> tuple[int, int]:
    """Return the OCP 5.x basis release for a bridge group (e.g. 4.23 -> 5.0)."""
    if not is_ocp5_bridge_group(bridge_major, bridge_minor):
        raise ValueError(
            f"OCP {bridge_major}.{bridge_minor} is not an OCP 5.x bridge release "
            f"(bridge minors start at 4.{OCP5_BRIDGE_MINOR_BASE})"
        )
    return 5, bridge_minor - OCP5_BRIDGE_MINOR_BASE


def _bridge_release_for_basis_minor(basis_minor: int) -> tuple[int, int]:
    if basis_minor < 0:
        raise ValueError(f"Invalid OCP 5.x basis minor version: {basis_minor}")
    return 4, OCP5_BRIDGE_MINOR_BASE + basis_minor


def get_ocp5_bridge_train_next(bridge_major: int, bridge_minor: int) -> tuple[int, int]:
    """
    Next release on the OCP 5.x compat bridge track (e.g. 4.23 -> 4.24).

    Follows the basis release's standard train-next (5.0 -> 5.1 maps to 4.23 -> 4.24).
    """
    basis_major, basis_minor = get_ocp5_basis_release(bridge_major, bridge_minor)
    next_basis_major, next_basis_minor = get_standard_train_next(basis_major, basis_minor)
    if next_basis_major != 5:
        raise ValueError(
            f"Unexpected basis train-next for bridge OCP {bridge_major}.{bridge_minor}: "
            f"{next_basis_major}.{next_basis_minor}"
        )
    return _bridge_release_for_basis_minor(next_basis_minor)


def get_ocp5_bridge_train_previous(bridge_major: int, bridge_minor: int) -> tuple[int, int]:
    """
    Previous release on the OCP 5.x compat bridge track (e.g. 4.24 -> 4.23).

    The first bridge (4.23) steps back to the last standard 4.x (4.22), not another bridge.
    """
    basis_major, basis_minor = get_ocp5_basis_release(bridge_major, bridge_minor)
    if basis_minor == 0:
        last_standard = LAST_OCP_MINOR_VERSION[4]
        if last_standard is None:
            raise ValueError("LAST_OCP_MINOR_VERSION[4] is not set")
        return 4, last_standard
    return _bridge_release_for_basis_minor(basis_minor - 1)


def group_from_version(major: int, minor: int) -> str:
    return f"openshift-{major}.{minor}"


def get_standard_train_previous(major: int, minor: int) -> tuple[int, int]:
    """
    Previous release on the standard OCP train (excludes bridge groups).

    Examples: 5.0 -> 4.22, 4.22 -> 4.21, 5.1 -> 5.0.
    """
    if is_ocp5_bridge_group(major, minor):
        raise ValueError(
            f"OCP {major}.{minor} is a bridge release; use a scoped helper instead of get_standard_train_previous"
        )

    if minor > 0:
        return major, minor - 1

    prev_major = major - 1
    prev_max = LAST_OCP_MINOR_VERSION.get(prev_major)
    if prev_max is None:
        raise ValueError(
            f"Cannot determine previous version of OCP {major}.0: "
            f"OCP {prev_major}.x maximum minor version is not set in LAST_OCP_MINOR_VERSION."
        )
    return prev_major, prev_max


def get_standard_train_next(major: int, minor: int) -> tuple[int, int]:
    """
    Next release on the standard OCP train (excludes bridge groups).

    Examples: 4.22 -> 5.0, 4.21 -> 4.22, 5.0 -> 5.1.
    """
    if is_ocp5_bridge_group(major, minor):
        raise ValueError(
            f"OCP {major}.{minor} is a bridge release; use a scoped helper instead of get_standard_train_next"
        )

    max_minor = LAST_OCP_MINOR_VERSION.get(major)
    if max_minor is None:
        return major, minor + 1

    if minor >= max_minor:
        next_major = major + 1
        if next_major not in LAST_OCP_MINOR_VERSION:
            raise ValueError(
                f"OCP {major}.{minor} is at or beyond maximum known version ({major}.{max_minor}). "
                f"Cannot determine next version: OCP {next_major}.x is not defined in LAST_OCP_MINOR_VERSION."
            )
        return next_major, 0

    return major, minor + 1


def resolve_inflight_schedule_group(major: int, minor: int) -> str:
    """
    Group whose Product Pages schedule is used to detect concurrent in-flight releases.

    Bridge groups use get_ocp5_bridge_train_previous (4.23 -> 4.22, 4.24 -> 4.23).
    """
    if is_ocp5_bridge_group(major, minor):
        prev_major, prev_minor = get_ocp5_bridge_train_previous(major, minor)
        return group_from_version(prev_major, prev_minor)

    prev_major, prev_minor = get_standard_train_previous(major, minor)
    return group_from_version(prev_major, prev_minor)


def validate_inflight_upgrade_source(value: str, major: int, minor: int) -> None:
    """
    Require 'none' or an X.Y.Z release from the target's previous release line.

    Use the schedule lineage so major transitions and bridge releases agree
    with automatic in-flight detection. A planned release need not exist yet.
    """
    if value == "none":
        return
    try:
        source = semver.VersionInfo.parse(value)
    except ValueError as exc:
        raise ValueError("In-flight upgrade source must be 'none' or an X.Y.Z release (e.g. 4.21.47)") from exc
    if source.prerelease or source.build:
        raise ValueError("In-flight upgrade source must be an X.Y.Z release without prerelease or build metadata")
    expected_group = resolve_inflight_schedule_group(major, minor)
    if group_from_version(source.major, source.minor) != expected_group:
        raise ValueError(
            f"In-flight upgrade source {value} must belong to {expected_group}, "
            f"the previous release line for openshift-{major}.{minor}"
        )


def get_second_fix_reference_version(major: int, minor: int) -> tuple[int, int]:
    """Prior release cited when closing a non-first-fix CVE tracker in pre-release."""
    if is_ocp5_bridge_group(major, minor):
        last_standard = LAST_OCP_MINOR_VERSION[4]
        if last_standard is None:
            raise ValueError("LAST_OCP_MINOR_VERSION[4] is not set")
        return 4, last_standard
    return get_standard_train_previous(major, minor)


def get_regression_check_gate_version(major: int, minor: int) -> str:
    """
    Next GA lifecycle gate for blocking-bug regression checks.

    Bridge groups gate on the basis release's train-next (4.23 -> 5.1).
    """
    if is_ocp5_bridge_group(major, minor):
        basis_major, basis_minor = get_ocp5_basis_release(major, minor)
        next_major, next_minor = get_standard_train_next(basis_major, basis_minor)
    else:
        next_major, next_minor = get_standard_train_next(major, minor)
    return f"{next_major}.{next_minor}"


def get_blocking_bug_target_version(major: int, minor: int) -> tuple[int, int]:
    """Target major.minor for blocking bugs (X.Y.z target release matching)."""
    if is_ocp5_bridge_group(major, minor):
        return get_ocp5_basis_release(major, minor)
    return get_standard_train_next(major, minor)


def get_next_scheduled_release_group(major: int, minor: int) -> str:
    """Group used for is_release_next_week schedule checks on blocker advisories."""
    if is_ocp5_bridge_group(major, minor):
        basis_major, basis_minor = get_ocp5_basis_release(major, minor)
        return group_from_version(basis_major, basis_minor)
    next_major, next_minor = get_standard_train_next(major, minor)
    return group_from_version(next_major, next_minor)


def get_reconciliation_depend_version(major: int, minor: int) -> tuple[int, int]:
    """Next minor for ART reconciliation JIRA depend links (Update X.Y {image}...)."""
    if is_ocp5_bridge_group(major, minor):
        basis_major, basis_minor = get_ocp5_basis_release(major, minor)
        return get_standard_train_next(basis_major, basis_minor)
    return get_standard_train_next(major, minor)
