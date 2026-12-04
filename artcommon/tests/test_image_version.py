import pytest
from artcommonlib.image_version import (
    compare_image_nvr,
    get_image_build_ordering,
    resolve_build_version,
    validate_timestamp_nvr,
)
from artcommonlib.rpm_utils import parse_nvr


def image(version='6.5.0', release='202612051611.p2.gabc.assembly.stream.el9', name='operator-container'):
    return parse_nvr(f'{name}-{version}-{release}')


def test_resolve_auto_version():
    assert resolve_build_version('logging-6.5', 'auto') == '6.5.0'
    assert resolve_build_version('openshift-4.22', 'auto') == '4.22.0'
    assert resolve_build_version('logging-6.5', '6.5.6') == '6.5.6'
    with pytest.raises(ValueError, match='expected a group ending in MAJOR.MINOR'):
        resolve_build_version('logging', 'auto')


@pytest.mark.parametrize('group', ['logging-6.5', 'openshift-4.22', 'okd-4.22'])
def test_default_nvr_ordering_is_unchanged(group):
    assert get_image_build_ordering(group, {}) == 'nvr'
    assert get_image_build_ordering(group, {'version': 'auto'}) == 'nvr'


@pytest.mark.parametrize(
    'group,config,message',
    [
        (
            'openshift-4.22',
            {'version': 'auto', 'image_build_ordering': 'timestamp'},
            'only supported for layered products',
        ),
        ('okd-4.22', {'version': 'auto', 'image_build_ordering': 'timestamp'}, 'only supported for layered products'),
        ('logging-6.5', {'version': '6.5.6', 'image_build_ordering': 'timestamp'}, 'requires version: auto'),
        ('logging-6.5', {'image_build_ordering': 'timestamp'}, 'requires version: auto'),
        ('logging-6.5', {'version': 'auto', 'image_build_ordering': 'invalid'}, 'must be nvr or timestamp'),
        ('logging-6.5', {'version': 'auto', 'image_build_ordering': None}, 'must be nvr or timestamp'),
        ('logging', {'version': 'auto', 'image_build_ordering': 'timestamp'}, 'expected a group ending in MAJOR.MINOR'),
    ],
)
def test_reject_invalid_ordering_config(group, config, message):
    with pytest.raises(ValueError, match=message):
        get_image_build_ordering(group, config)


@pytest.mark.parametrize('ordering,expected', [('nvr', -1), ('timestamp', 1)])
@pytest.mark.parametrize('previous_suffix', ['el9', 'el9_6'])
def test_patch_reset_requires_timestamp_ordering(ordering, expected, previous_suffix):
    assert (
        compare_image_nvr(
            image(),
            image('6.5.6', f'202612041611.p2.{previous_suffix}'),
            group='logging-6.5',
            image_build_ordering=ordering,
        )
        == expected
    )


@pytest.mark.parametrize('previous_version', ['6.5', 'v6.5', '6.5.0', '6.5.6'])
@pytest.mark.parametrize('timestamp,expected', [('202612031611', -1), ('202612051611', 1)])
def test_timestamp_ordering_supports_historical_versions(previous_version, timestamp, expected):
    assert (
        compare_image_nvr(
            image(release=f'{timestamp}.p2.el9'),
            image(previous_version, '202612041611.p2.el9'),
            group='logging-6.5',
            image_build_ordering='timestamp',
        )
        == expected
    )


@pytest.mark.parametrize(
    'incoming_suffix,previous_suffix', [('el9', 'el9_6'), ('el9_6', 'el9'), ('el9_7', 'el9_6'), ('el10_1', 'el10')]
)
@pytest.mark.parametrize('timestamp,expected', [('202612031611', -1), ('202612051611', 1)])
def test_timestamp_ordering_handles_rhel_minor_suffixes(incoming_suffix, previous_suffix, timestamp, expected):
    assert (
        compare_image_nvr(
            image(release=f'{timestamp}.p2.{incoming_suffix}'),
            image('6.5.6', f'202612041611.p2.{previous_suffix}'),
            group='logging-6.5',
            image_build_ordering='timestamp',
        )
        == expected
    )


def test_timestamp_ordering_allows_exact_reuse():
    assert compare_image_nvr(image(), image(), group='logging-6.5', image_build_ordering='timestamp') == 0


@pytest.mark.parametrize(
    'incoming,previous,message',
    [
        (image('6.5.6'), image(), 'requires image version 6.5.0'),
        (image('6.6.0'), image(), 'requires image version 6.5.0'),
        (image(), image('6.6'), 'same image component and major/minor'),
        (image(), image('6.6.6'), 'same image component and major/minor'),
        (image(), image('6'), 'same image component and major/minor'),
        (image(), image(name='other-container'), 'same image component'),
        (image(), image(release='202612041611.p2.el8'), 'same RHEL target'),
        (image(), image(release='202612041611.p2.el8_10'), 'same RHEL target'),
        (image(), image(release='202612041611.p2.scos9'), 'same RHEL target'),
        (image(), image(release='202612041611.p2.scos9_6'), 'same RHEL target'),
        (image(), image(release='202612041611.p2'), 'requires a RHEL target'),
        (image(), image('6.5.6'), 'same build timestamp'),
        (image(), image(release='202612051611.p2.el9_6'), 'same build timestamp'),
        (image(), image(release='202612051611.p3.gdef.assembly.stream.el9'), 'same build timestamp'),
        (image(release='202602301611.p2.el9'), image(), 'valid leading build timestamp'),
        (image(), image(release='202602301611.p2.el9'), 'valid leading build timestamp'),
        (image(), image('6.5', '1.p2.el9'), 'valid leading build timestamp'),
        (image(release='1.202612051611.p2.el9'), image(), 'valid leading build timestamp'),
    ],
)
def test_timestamp_ordering_rejects_unsafe_comparisons(incoming, previous, message):
    with pytest.raises(ValueError, match=message):
        compare_image_nvr(incoming, previous, group='logging-6.5', image_build_ordering='timestamp')


@pytest.mark.parametrize('release', ['1.el9', '202613011611.p2.el9', '202612051661.p2.el9', '20261205161199.p2.el9'])
def test_timestamp_ordering_validates_first_build_timestamp(release):
    with pytest.raises(ValueError, match='valid leading build timestamp'):
        validate_timestamp_nvr(image(release=release), 'logging-6.5')
