"""Independent group rollout controls for OpenShift overlay assemblies."""

import re
from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class OverlayAssemblyConfig:
    enabled: bool = False
    public_source_enabled: bool = False

    def require_enabled(self) -> None:
        """Guard overlay entry points independently of the public-source cutover."""
        if not self.enabled:
            raise ValueError('Overlay assemblies require overlay_assemblies.enabled: true in group.yml')


def get_overlay_assembly_config(group: str | None, group_config: Mapping) -> OverlayAssemblyConfig:
    """Validate rollout flags without treating strings or other values as booleans.

    Both missing flags default to false. Public source remains independently
    enabled when overlay execution is disabled. Individual overlay activation
    and the restricted Jira gate are additional checks for overlay callers.
    """
    config = group_config.get('overlay_assemblies', {})
    if not isinstance(config, Mapping):
        raise ValueError('overlay_assemblies must be a mapping')
    fields = ('enabled', 'public_source_enabled')
    if set(config) - set(fields):
        raise ValueError('overlay_assemblies only supports enabled and public_source_enabled')
    for field in fields:
        if type(config.get(field, False)) is not bool:
            raise ValueError(f'overlay_assemblies.{field} must be a boolean')
    result = OverlayAssemblyConfig(**config)
    if (result.enabled or result.public_source_enabled) and (
        not isinstance(group, str)
        or re.fullmatch(r'openshift-\d+\.\d+', group) is None
        or group_config.get('product', 'ocp') != 'ocp'
    ):
        raise ValueError('overlay_assemblies flags may only be enabled for OpenShift groups')
    return result


SHIPPING_FIELDS = frozenset(
    {'advisories', 'shipment', 'release_jira', 'release_date', 'upgrades', 'microshift_bootc_shipment'}
)


def overlay_chain(releases: Mapping, assembly: str) -> list[str]:
    """Return overlay ancestors in source-selection order; reject invalid bases and cycles."""
    chain = []
    definitions = releases.get('releases', {})
    current = assembly
    visited = set()
    while current in definitions:
        if current in visited:
            raise ValueError(f'Overlay basis cycle involving {current}')
        visited.add(current)
        current = definitions[current].get('assembly', {}).get('basis', {}).get('assembly')
    current = assembly
    while current in definitions:
        if current in chain:
            raise ValueError(f'Overlay basis cycle involving {current}')
        definition = definitions[current].get('assembly', {})
        if definition.get('type') != 'overlay':
            break
        allowed_fields = {
            'type',
            'active',
            'visibility',
            'basis',
            'overlay',
            'group',
            'members',
            'rhcos',
            'streams',
            'permits',
            'prerelease_permits',
            'issues',
        }
        if set(definition) - allowed_fields:
            raise ValueError(f'{current}: unsupported overlay assembly fields')
        if not re.fullmatch(r'art[0-9]+', current):
            raise ValueError(f'Invalid overlay name {current!r}; expected art followed by digits')
        if type(definition.get('active', True)) is not bool:
            raise ValueError(f'{current}: active must be a boolean')
        if definition.get('visibility', 'private') != 'private':
            raise ValueError(f'{current}: only private overlays are supported')
        options = definition.get('overlay', {})
        if not isinstance(options, Mapping) or set(options) - {
            'branch_suffix',
            'fork_point',
            'upgrade_from',
            'release_controller',
        }:
            raise ValueError(f'{current}: unsupported overlay options')
        if options.get('fork_point', 'head') not in ('head', 'base'):
            raise ValueError(f'{current}: fork_point must be head or base')
        suffix = options.get('branch_suffix', '--' + current)
        if not isinstance(suffix, str) or not re.fullmatch(r'--[A-Za-z0-9_.-]+', suffix):
            raise ValueError(f'{current}: invalid overlay branch suffix')
        group = definition.get('group', {})
        forbidden = {key.rstrip('!?-') for key in group} & SHIPPING_FIELDS
        if forbidden or 'issues' in definition:
            raise ValueError(f'{current}: overlays cannot define release shipping metadata')
        basis = definition.get('basis', {})
        if any(key.rstrip('!?-') == 'reference_releases' for key in basis):
            raise ValueError(f'{current}: overlays cannot define basis.reference_releases')
        parent = basis.get('assembly')
        if not isinstance(parent, str) or not parent:
            raise ValueError(f'{current}: an explicit basis.assembly is required')
        if parent != 'stream' and parent not in definitions:
            raise ValueError(f'{current}: unknown basis assembly {parent!r}')
        chain.append(current)
        current = parent
    return chain


def merge_private_overlays(releases: dict, config_file: str | None = None) -> dict:
    """Merge a mounted private overlay file without replacing public release definitions.

    ART_OVERLAY_CONFIG is supplied by the runner's private credential binding.
    ART_OVERLAY_CONFIG_SHA256 can pin the same private data revision across jobs.
    """
    import copy
    import hashlib
    import os
    from pathlib import Path

    import yaml
    from artcommonlib.assembly import _merger

    config_file = config_file or os.environ.get('ART_OVERLAY_CONFIG')
    if not config_file:
        if os.environ.get('ART_OVERLAY_CONFIG_SHA256'):
            raise ValueError('A pinned private overlay configuration must be mounted through ART_OVERLAY_CONFIG')
        return releases
    content = Path(config_file).read_bytes()
    expected = os.environ.get('ART_OVERLAY_CONFIG_SHA256')
    if expected and hashlib.sha256(content).hexdigest() != expected:
        raise ValueError('Private overlay configuration revision does not match ART_OVERLAY_CONFIG_SHA256')
    private = yaml.safe_load(content)
    if not isinstance(private, dict) or set(private) != {'releases'} or not isinstance(private['releases'], dict):
        raise ValueError('Private overlay configuration must contain a releases mapping')
    result = copy.deepcopy(releases)
    for name, entry in private['releases'].items():
        if not isinstance(entry, dict) or entry.get('assembly', {}).get('type') != 'overlay':
            raise ValueError('Private overlay configuration may only contain explicit overlay assemblies')
        existing = result.setdefault('releases', {}).get(name)
        if existing and existing.get('assembly', {}).get('type') != 'overlay':
            raise ValueError(f'Private overlay configuration cannot replace release {name}')
        result['releases'][name] = _merger(entry, existing or {})
    for name in private['releases']:
        overlay_chain(result, name)
    return result


def verify_overlay_jira(releases: Mapping, assembly: str, client, security_levels=None) -> None:
    """Require an allow-listed restricted security-level ID on every overlay in the chain."""
    import os

    if security_levels is None:
        security_levels = os.environ.get('ART_OVERLAY_JIRA_SECURITY_LEVELS', '').split(',')
    allowed = {str(level).strip() for level in security_levels if str(level).strip()}
    if not allowed:
        raise ValueError('ART_OVERLAY_JIRA_SECURITY_LEVELS must list approved restricted security-level IDs')
    for name in overlay_chain(releases, assembly):
        issue = client.issue(f'ART-{name[3:]}', fields='security')
        security = issue.raw.get('fields', {}).get('security')
        if not isinstance(security, dict) or str(security.get('id', '')) not in allowed:
            raise ValueError(f'{name}: Jira tracker must have an approved restricted Security Level')
