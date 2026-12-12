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


def overlay_releases(**overrides):
    return {
        'releases': {
            'art27474': {
                'assembly': {
                    'type': 'overlay',
                    'basis': {'assembly': 'stream'},
                    **overrides,
                }
            },
            'stream': {'assembly': {'type': 'stream'}},
        }
    }


def test_overlay_model_defaults_and_privacy():
    from artcommonlib.assembly import AssemblyTypes, assembly_field, assembly_is_private, assembly_type

    data = overlay_releases()
    assert assembly_type(Model(data), 'art27474') is AssemblyTypes.OVERLAY
    assert assembly_is_private(data, 'art27474') is True
    assert assembly_field(data, 'art27474', 'active', None) is True
    assert assembly_field(data, 'art27474', 'visibility', None) == 'private'
    with pytest.raises(TypeError):
        assembly_is_private(None, 'art27474')


@pytest.mark.parametrize(
    'overrides',
    [
        {'visibility': 'public'},
        {'active': 'true'},
        {'basis': {}},
        {'basis': {'assembly': 'missing'}},
        {'basis': {'assembly': 'art27474'}},
        {'group': {'shipment!': {}}},
        {'issues': {}},
        {'basis': {'assembly': 'stream', 'reference_releases!': {}}},
    ],
)
def test_overlay_definition_rejects_unsafe_configuration(overrides):
    from artcommonlib.overlay_assemblies import overlay_chain

    with pytest.raises(ValueError):
        overlay_chain(overlay_releases(**overrides), 'art27474')


def test_overlay_inherits_content_without_shipping_metadata():
    from artcommonlib.assembly import assembly_field

    data = overlay_releases(basis={'assembly': '4.12.105'})
    data['releases']['4.12.105'] = {
        'assembly': {
            'type': 'standard',
            'group': {
                'shipment': {'url': 'private'},
                'advisories': {'image': 1},
                'dependencies': {'rpms': [{'el8': 'example-1-1'}]},
            },
            'issues': {'include': [{'id': 'EXAMPLE-1'}]},
        }
    }
    group = assembly_field(data, 'art27474', 'group', {})
    assert group == {'dependencies': {'rpms': [{'el8': 'example-1-1'}]}}
    assert assembly_field(data, 'art27474', 'issues', {}) == {}


def test_private_config_merge_and_revision(tmp_path, monkeypatch):
    import hashlib

    import yaml
    from artcommonlib.overlay_assemblies import merge_private_overlays

    path = tmp_path / 'private.yml'
    path.write_text(yaml.safe_dump(overlay_releases()['releases']['art27474']))
    with pytest.raises(ValueError, match='releases mapping'):
        merge_private_overlays({}, str(path))
    data = overlay_releases()
    data['releases'].pop('stream')
    path.write_text(yaml.safe_dump(data))
    original = {'releases': {'stream': {'assembly': {'type': 'stream'}}}}
    monkeypatch.setenv('ART_OVERLAY_CONFIG_SHA256', hashlib.sha256(path.read_bytes()).hexdigest())
    merged = merge_private_overlays(original, str(path))
    assert 'art27474' in merged['releases'] and 'art27474' not in original['releases']
    monkeypatch.setenv('ART_OVERLAY_CONFIG_SHA256', 'invalid')
    with pytest.raises(ValueError, match='revision'):
        merge_private_overlays(original, str(path))


def test_jira_gate_requires_approved_restricted_level_on_each_run():
    from types import SimpleNamespace
    from unittest.mock import Mock

    from artcommonlib.overlay_assemblies import verify_overlay_jira

    client = Mock()
    data = overlay_releases()
    client.issue.return_value = SimpleNamespace(raw={'fields': {'security': {'id': '123'}}})
    verify_overlay_jira(data, 'art27474', client, ['123'])
    verify_overlay_jira(data, 'art27474', client, ['123'])
    assert client.issue.call_count == 2
    client.issue.assert_called_with('ART-27474', fields='security')
    for security in (None, {'id': 'unapproved'}, {}):
        client.issue.return_value.raw['fields']['security'] = security
        with pytest.raises(ValueError, match='restricted Security Level'):
            verify_overlay_jira(data, 'art27474', client, ['123'])
    client.issue.side_effect = RuntimeError('API unavailable')
    with pytest.raises(RuntimeError, match='API unavailable'):
        verify_overlay_jira(data, 'art27474', client, ['123'])
    with pytest.raises(ValueError, match='SECURITY_LEVELS'):
        verify_overlay_jira(data, 'art27474', client, [])


def test_pinned_private_configuration_cannot_silently_disappear(monkeypatch):
    from artcommonlib.overlay_assemblies import merge_private_overlays

    monkeypatch.delenv('ART_OVERLAY_CONFIG', raising=False)
    monkeypatch.setenv('ART_OVERLAY_CONFIG_SHA256', 'a' * 64)
    with pytest.raises(ValueError, match='must be mounted'):
        merge_private_overlays({})


def test_typo_in_activation_cannot_enable_an_overlay():
    from artcommonlib.overlay_assemblies import overlay_chain

    with pytest.raises(ValueError, match='unsupported overlay assembly fields'):
        overlay_chain(overlay_releases(acive=False), 'art27474')
