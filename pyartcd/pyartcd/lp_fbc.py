"""Persist and read assembly-pinned inputs for unified layered-product catalogs."""

import re
from io import StringIO

from artcommonlib.assembly import assembly_image_pins
from artcommonlib.model import Model
from artcommonlib.rpm_utils import parse_nvr
from artcommonlib.util import extract_ocp_version_from_fbc_nvr, new_roundtrip_yaml_handler

from pyartcd.fbc_util import validate_layered_product_fbc_nvrs
from pyartcd.git import GitRepository
from pyartcd.lp_assembly import merge_assembly_pr


def assembly_fbc_records(
    assembly: str,
    nvrs: list[str],
    pullspecs: list[str],
    operand_nvrs: list[str],
    *,
    ignore_patch_version: bool = False,
    skip_nvr_version_check: bool = False,
    require_operand_pins: bool = True,
) -> dict:
    """Index a complete, validated build result by OCP target and operator.

    Args:
        assembly: Layered-product release version.
        nvrs: FBC build NVRs to record.
        pullspecs: Corresponding immutable catalog pullspecs.
        operand_nvrs: Effective assembly image pins.
        ignore_patch_version: Group policy allowing different patches on the same release train.
        skip_nvr_version_check: Whether the group uses automatic build versions.
        require_operand_pins: Require image pins for explicit unified input preparation.

    Returns:
        FBC records grouped by OCP target and operator.

    Raises:
        ValueError: If build results are incomplete, inconsistent, or violate the version policy.
    """
    if not nvrs or len(nvrs) != len(pullspecs) or (require_operand_pins and not operand_nvrs):
        raise ValueError('Recording FBCs requires complete NVRs, pullspecs, and operand pins')
    if not skip_nvr_version_check:
        validate_layered_product_fbc_nvrs(assembly, nvrs, ignore_patch_version=ignore_patch_version)
    records = {}
    for nvr, pullspec in zip(nvrs, pullspecs):
        target = extract_ocp_version_from_fbc_nvr(nvr)
        name = parse_nvr(nvr)['name']
        if not target or not name.endswith('-fbc'):
            raise ValueError(f'Cannot identify FBC target and operator for {nvr}')
        if not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', pullspec):
            raise ValueError(f'FBC {nvr} requires an immutable pullspec')
        operator = name.removesuffix('-fbc')
        entries = records.setdefault(target, {})
        if operator in entries:
            raise ValueError(f'Duplicate FBC for {operator} on OCP {target}')
        entries[operator] = {'nvr': nvr, 'pullspec': pullspec, 'operand_nvrs': sorted(set(operand_nvrs))}
    if len({tuple(sorted(entries)) for entries in records.values()}) != 1:
        raise ValueError('FBC targets contain different operator sets')
    return records


def recorded_assembly_fbcs(
    releases: dict,
    assembly: str,
    target: str,
    *,
    ignore_patch_version: bool = False,
    skip_nvr_version_check: bool = False,
) -> dict:
    """Read this assembly's FBC records and validate them against its current pins.

    Args:
        releases: Build-data releases mapping.
        assembly: Layered-product release version.
        target: Requested OCP major/minor version.
        ignore_patch_version: Version policy from the effective group configuration.
        skip_nvr_version_check: Whether the group uses automatic build versions.

    Returns:
        Validated FBC records keyed by operator.

    Raises:
        ValueError: If records are missing, stale, inconsistent, or violate the version policy.
    """
    definition = releases.get('releases', {}).get(assembly)
    if not isinstance(definition, dict):
        raise ValueError(f'Assembly {assembly} is missing from releases.yml')
    group = definition.get('assembly', {}).get('group', {})
    entries = group.get('fbc_builds!', group.get('fbc_builds', {})).get(target)
    if not isinstance(entries, dict) or not entries:
        raise ValueError(
            f'Assembly {assembly} has no recorded FBCs for OCP {target}; run prepare-release-lp --unified-fbc'
        )
    pins = sorted(set(assembly_image_pins(Model(releases), assembly).values()))
    if not pins:
        raise ValueError(f'Assembly {assembly} has no effective image pins; prepare images before unified consumption')
    nvrs, pullspecs = [], []
    for operator, record in entries.items():
        if not isinstance(record, dict) or record.get('operand_nvrs') != pins:
            raise ValueError(f'Assembly {assembly} has stale or incomplete FBC pins for {operator}')
        nvr = record.get('nvr')
        pullspec = record.get('pullspec')
        if not isinstance(nvr, str) or not isinstance(pullspec, str):
            raise ValueError(f'Assembly {assembly} has an invalid FBC record for {operator}')
        if parse_nvr(nvr)['name'] != f'{operator}-fbc' or extract_ocp_version_from_fbc_nvr(nvr) != target:
            raise ValueError(f'Assembly {assembly} has an FBC for the wrong operator or target: {nvr}')
        nvrs.append(nvr)
        pullspecs.append(pullspec)
    return assembly_fbc_records(
        assembly,
        nvrs,
        pullspecs,
        pins,
        ignore_patch_version=ignore_patch_version,
        skip_nvr_version_check=skip_nvr_version_check,
    )[target]


async def update_assembly_fbcs(
    repo: GitRepository, group: str, assembly: str, records: dict, expected: dict, *, repo_url: str
) -> bool:
    """Publish FBC records through a PR, guarding against changes to pins or records."""
    await repo.fetch_switch_branch(group, remote='origin')
    yaml = new_roundtrip_yaml_handler()
    releases = yaml.load(await repo.read_file('releases.yml')) or {}
    previous = expected.get('releases', {}).get(assembly)
    if previous is None:
        raise ValueError(f'Assembly {assembly} must already exist before recording FBCs')
    expected_pins = assembly_image_pins(Model(expected), assembly)
    record_keys = ('fbc_builds', 'fbc_builds!', 'fbc_builds?', 'fbc_builds-')
    previous_group = previous.get('assembly', {}).get('group', {})
    record_key = 'fbc_builds!' if 'fbc_builds!' in previous_group else 'fbc_builds'
    expected_records = {key: previous_group[key] for key in record_keys if key in previous_group}
    desired_records = {record_key: records}

    def validate_base(base: dict) -> None:
        current = base.get('releases', {}).get(assembly)
        if current is None:
            raise ValueError(f'Assembly {assembly} must already exist before recording FBCs')
        if assembly_image_pins(Model(base), assembly) != expected_pins:
            raise RuntimeError(f'Assembly {assembly} operand pins changed while building FBCs; rerun preparation')
        current_group = current.get('assembly', {}).get('group', {})
        current_records = {key: current_group[key] for key in record_keys if key in current_group}
        if current_records not in (expected_records, desired_records):
            raise RuntimeError(f'Assembly {assembly} FBC records changed concurrently; rerun preparation')

    validate_base(releases)
    config = releases['releases'][assembly].setdefault('assembly', {}).setdefault('group', {})
    if {key: config[key] for key in record_keys if key in config} == desired_records:
        return False
    for key in record_keys:
        config.pop(key, None)
    config[record_key] = records
    output = StringIO()
    yaml.dump(releases, output)
    await repo.write_file('releases.yml', output.getvalue())
    return await merge_assembly_pr(
        repo,
        group,
        assembly,
        repo_url=repo_url,
        title=f'Record FBC builds for {group} assembly {assembly}',
        details='Record validated FBC builds and their operand pins for unified catalogs.',
        validate_base=validate_base,
    )
