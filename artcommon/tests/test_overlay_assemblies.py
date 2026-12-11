import pytest
from artcommonlib.model import Model
from artcommonlib.overlay_assemblies import OverlayAssemblyConfig, get_overlay_assembly_config


@pytest.mark.parametrize('factory', [dict, Model])
@pytest.mark.parametrize('config', [{}, {'overlay_assemblies': {}}])
def test_missing_flags_preserve_legacy_behavior(factory, config):
    assert get_overlay_assembly_config('openshift-4.12', factory(config)) == OverlayAssemblyConfig()


@pytest.mark.parametrize('enabled', [False, True])
@pytest.mark.parametrize('public_source_enabled', [False, True])
def test_rollout_controls_are_independent(enabled, public_source_enabled):
    flags = {'enabled': enabled, 'public_source_enabled': public_source_enabled}
    config = get_overlay_assembly_config('openshift-4.12', {'overlay_assemblies': flags})
    assert config == OverlayAssemblyConfig(**flags)
    if enabled:
        config.require_enabled()
    else:
        with pytest.raises(ValueError, match='overlay_assemblies.enabled: true'):
            config.require_enabled()


@pytest.mark.parametrize('field', ['enabled', 'public_source_enabled'])
def test_unspecified_control_stays_disabled(field):
    config = get_overlay_assembly_config('openshift-4.12', {'overlay_assemblies': {field: True}})
    assert getattr(config, field) is True
    other = 'public_source_enabled' if field == 'enabled' else 'enabled'
    assert getattr(config, other) is False


@pytest.mark.parametrize('field', ['enabled', 'public_source_enabled'])
@pytest.mark.parametrize('value', ['true', 'false', 0, 1, None, [], {}])
def test_malformed_flags_fail_closed(field, value):
    with pytest.raises(ValueError, match='must be a boolean'):
        get_overlay_assembly_config('openshift-4.12', {'overlay_assemblies': {field: value}})


@pytest.mark.parametrize('value', [None, False, [], 'enabled'])
def test_block_requires_a_mapping(value):
    with pytest.raises(ValueError, match='must be a mapping'):
        get_overlay_assembly_config('openshift-4.12', {'overlay_assemblies': value})


def test_unknown_control_is_rejected():
    with pytest.raises(ValueError, match='only supports'):
        get_overlay_assembly_config('openshift-4.12', {'overlay_assemblies': {'enable': True}})


@pytest.mark.parametrize('group', ['logging-6.5', 'okd-4.12', 'openshift-4.12-extra', None])
@pytest.mark.parametrize('field', ['enabled', 'public_source_enabled'])
def test_other_products_cannot_opt_in(group, field):
    assert get_overlay_assembly_config(group, {}) == OverlayAssemblyConfig()
    with pytest.raises(ValueError, match='only be enabled for OpenShift'):
        get_overlay_assembly_config(group, {'overlay_assemblies': {field: True}})


def test_okd_variant_cannot_opt_in_through_an_openshift_group():
    with pytest.raises(ValueError, match='only be enabled for OpenShift'):
        get_overlay_assembly_config('openshift-4.12', {'product': 'okd', 'overlay_assemblies': {'enabled': True}})
