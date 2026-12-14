import re
from enum import Enum
from typing import List, Optional

from artcommonlib.constants import KONFLUX_PRIVATE_FBC_REPO

# from doozerlib.util import isolate_pflag_in_release


class BuildVisibility(Enum):
    PUBLIC = 0
    PRIVATE = 1


VISIBILITY_SUFFIX = {
    'brew': {
        BuildVisibility.PUBLIC: 'p0',
        BuildVisibility.PRIVATE: 'p1',
    },
    'konflux': {
        BuildVisibility.PUBLIC: 'p2',
        BuildVisibility.PRIVATE: 'p3',
    },
}

# A dot-separated field other than a visibility marker. Keep these patterns
# compatible with both BigQuery's RE2 and the local build cache's Python regex.
_NON_VISIBILITY_FIELD = r"(?:[^p.][^.]*|p(?:[^0-3?.][^.]*|[0-3?][^.]+)?)"
KONFLUX_PUBLIC_IMAGE_PATTERNS = {
    "version": rf"^[^.]*(?:\.{_NON_VISIBILITY_FIELD})*$",
    "release": rf"^(?:{_NON_VISIBILITY_FIELD}\.)*p2(?:\.{_NON_VISIBILITY_FIELD})*$",
}


def get_build_system(visibility_suffix: str) -> str:
    """
    Get the build system from the visibility suffix.
    E.g. 'p0' -> 'brew', 'p3' -> 'konflux'
    """
    for build_system, visibility_map in VISIBILITY_SUFFIX.items():
        if visibility_suffix in visibility_map.values():
            return build_system
    raise ValueError(f"Unknown visibility suffix: {visibility_suffix}")


def is_release_embargoed(release: str, build_system: str, default=True) -> bool:
    """
    Get the embargo status from the visibility suffix.
    E.g. 'p0' -> False, 'p3' -> True
    """
    pflag = isolate_pflag_in_release(release)
    if pflag == VISIBILITY_SUFFIX[build_system][BuildVisibility.PRIVATE]:
        return True
    elif pflag == VISIBILITY_SUFFIX[build_system][BuildVisibility.PUBLIC]:
        return False

    # If in doubt (e.g. the p? information is missing) mark the build as embargoed
    return default


def is_nvr_embargoed(nvr: str, build_system: str = 'konflux') -> bool:
    """
    Determine embargo status directly from an NVR string.
    E.g. 'foo-1.0-1.p3' -> True (konflux, private), 'foo-1.0-1.p2' -> False (konflux, public)

    Note: this deliberately searches the *entire* NVR string for a visibility suffix rather
    than isolating the release field first. Not all NVR shapes put the p-flag in the release
    field: e.g. OLM bundle "metadata-container" NVRs embed the referenced operator's full
    release string (including its p-flag) in the *version* field instead
    (bundle_version = f'{operator_version}.{operator_release}' in konflux_olm_bundler.py),
    while the bundle's own release is just a trivial build counter like "1". Searching the
    whole NVR finds the p-flag wherever it actually lives.

    Because the whole NVR is in scope, a p-flag-shaped token could theoretically turn up more
    than once (e.g. an embedded operator release plus something else that happens to match).
    Rather than silently trusting whichever match comes first, treat that as ambiguous and
    raise, since we can't be sure which one (if any) reflects the actual embargo status.
    """
    pflags = find_all_pflags_in_release(nvr)
    if len(pflags) > 1:
        raise ValueError(
            f"NVR {nvr!r} contains multiple visibility-suffix matches {pflags!r}; refusing to "
            "guess which one reflects the actual embargo status."
        )
    return is_release_embargoed(nvr, build_system)


def get_visibility_suffix(build_system: str, visibility: BuildVisibility) -> str:
    """
    Get the p? flag based on the visibility status and the build system. E.g.:
    - 'brew', PUBLIC -> 'p0'
    - 'konflux', PRIVATE -> 'p3'
    """
    return VISIBILITY_SUFFIX[build_system][visibility]


def get_all_visibility_suffixes() -> List[str]:
    """
    Return all valid visibility suffixes, for all build systems and visibility statuses
    """
    return [suffix for d in VISIBILITY_SUFFIX.values() for suffix in d.values()]


def find_all_pflags_in_release(release: str) -> List[str]:
    """
    Given a release (or NVR) string, return every visibility-suffix match found in it (e.g.
    'p0', 'p1', 'p2', 'p3', or the wildcard 'p?'), in order of appearance. Usually 0 or 1
    matches; more than one means the string is ambiguous.
    """
    suffixes = get_all_visibility_suffixes() + ['p?']
    suffix_pattern = '|'.join(re.escape(suffix) for suffix in suffixes)
    pattern = rf'\.({suffix_pattern})(?=\.|$)'
    return re.findall(pattern, release)


def isolate_pflag_in_release(release: str) -> Optional[str]:
    """
    Given a release field, determines whether it contains any of the visibility suffixes.
    If it does, it returns the matched suffix (e.g., 'p0', 'p1', 'p2', 'p3').
    If not found, returns None.
    """
    pflags = find_all_pflags_in_release(release)
    return pflags[0] if pflags else None


def get_konflux_nvr_visibility(nvr: str) -> BuildVisibility:
    """Require one explicit Konflux visibility marker in the version or release."""
    _name, version, release = nvr.rsplit("-", 2)
    flags = find_all_pflags_in_release(f"{version}.{release}")
    for visibility, flag in VISIBILITY_SUFFIX["konflux"].items():
        if flags == [flag]:
            return visibility
    raise ValueError(f"Cannot determine Konflux visibility for {nvr!r}: found {flags!r}")


def bundle_matches_stream_visibility(
    bundle_nvr: str, operator_nvr: str, operand_nvrs: list[str], visibility: BuildVisibility
) -> bool:
    """Match stream bundle and input visibility independently of their image repository.

    Named assemblies may explicitly pin private inputs in otherwise public bundles;
    callers must only apply this policy to stream selection.
    """
    try:
        if get_konflux_nvr_visibility(bundle_nvr) is not visibility:
            return False
        inputs = [operator_nvr, *(nvr for nvr in operand_nvrs if nvr != "external")]
        has_private_input = BuildVisibility.PRIVATE in {get_konflux_nvr_visibility(nvr) for nvr in inputs}
    except ValueError:
        return False
    return has_private_input == (visibility is BuildVisibility.PRIVATE)


def is_private_fix_pullspec(pullspec: str | None) -> bool:
    """Recognize FBCs in the dedicated private catalog image repository."""
    return bool(
        pullspec
        and pullspec.removeprefix("docker://").startswith(
            (f"{KONFLUX_PRIVATE_FBC_REPO}:", f"{KONFLUX_PRIVATE_FBC_REPO}@")
        )
    )
