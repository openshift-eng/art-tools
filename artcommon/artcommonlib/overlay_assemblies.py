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
