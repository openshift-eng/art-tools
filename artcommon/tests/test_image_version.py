import pytest
from artcommonlib.image_version import compare_image_nvr, resolve_build_version, validate_auto_force_nvr
from artcommonlib.rpm_utils import parse_nvr


def image(version='6.5.0', release='202612051611.p2.gabc.assembly.stream.el9', name='operator-container'):
    return parse_nvr(f'{name}-{version}-{release}')


@pytest.mark.parametrize('policy', ['auto', 'auto-force'])
def test_resolve_automatic_version(policy):
    assert resolve_build_version('logging-6.5', policy) == '6.5.0'
    with pytest.raises(ValueError, match='expected a group ending in MAJOR.MINOR'):
        resolve_build_version('logging', policy)


def test_preserve_explicit_version():
    assert resolve_build_version('logging-6.5', '6.5.6') == '6.5.6'


@pytest.mark.parametrize('group', ['openshift-4.22', 'okd-4.22'])
def test_auto_force_is_lp_only(group):
    with pytest.raises(ValueError, match='only supported for layered products'):
        resolve_build_version(group, 'auto-force')
    assert resolve_build_version(group, 'auto') == '4.22.0'


@pytest.mark.parametrize('policy, expected', [('auto', -1), (None, -1), ('6.5.6', -1), ('auto-force', 1)])
@pytest.mark.parametrize('previous_suffix', ['el9', 'el9_6'])
def test_patch_reset_requires_auto_force(policy, expected, previous_suffix):
    assert (
        compare_image_nvr(
            image(), image('6.5.6', f'202612041611.p2.{previous_suffix}'), group='logging-6.5', version_policy=policy
        )
        == expected
    )


@pytest.mark.parametrize(
    'incoming_suffix, previous_suffix',
    [('el9', 'el9_6'), ('el9_6', 'el9'), ('el9_7', 'el9_6'), ('el10_1', 'el10')],
)
@pytest.mark.parametrize('timestamp, expected', [('202612031611', -1), ('202612051611', 1)])
def test_auto_force_compares_timestamps_across_rhel_minor_suffixes(
    incoming_suffix, previous_suffix, timestamp, expected
):
    assert (
        compare_image_nvr(
            image(release=f'{timestamp}.p2.{incoming_suffix}'),
            image('6.5.6', f'202612041611.p2.{previous_suffix}'),
            group='logging-6.5',
            version_policy='auto-force',
        )
        == expected
    )


@pytest.mark.parametrize(
    'release, expected',
    [('202612051610.p2.el9', -1), ('202612051612.p2.el9', 1), ('20261205161101.p2.el9', 1)],
)
def test_auto_force_orders_by_timestamp(release, expected):
    assert (
        compare_image_nvr(image(release=release), image(), group='logging-6.5', version_policy='auto-force') == expected
    )


def test_auto_force_allows_exact_reuse():
    assert compare_image_nvr(image(), image(), group='logging-6.5', version_policy='auto-force') == 0


@pytest.mark.parametrize(
    'incoming, previous, message',
    [
        (image('6.5.6'), image(), 'requires image version 6.5.0'),
        (image('6.6.0'), image(), 'requires image version 6.5.0'),
        (image(), image('6.6.6'), 'same image component and major/minor'),
        (image(), image(name='other-container'), 'same image component'),
        (image(), image(release='202612041611.p2.el8'), 'same RHEL target'),
        (image(), image(release='202612041611.p2.el8_10'), 'same RHEL target'),
        (image(), image(release='202612041611.p2.scos9'), 'same RHEL target'),
        (image(), image(release='202612041611.p2.scos9_6'), 'same RHEL target'),
        (image(), image(release='202612041611.p2'), 'same RHEL target'),
        (image(), image('6.5.6'), 'same build timestamp'),
        (image(), image(release='202612051611.p2.el9_6'), 'same build timestamp'),
        (image(), image(release='202612051611.p3.gdef.assembly.stream.el9'), 'same build timestamp'),
        (image(release='202602301611.p2.el9'), image(), 'valid leading build timestamp'),
        (image(), image(release='202602301611.p2.el9'), 'valid leading build timestamp'),
        (image(release='1.202612051611.p2.el9'), image(), 'valid leading build timestamp'),
    ],
)
def test_auto_force_rejects_unsafe_comparisons(incoming, previous, message):
    with pytest.raises(ValueError, match=message):
        compare_image_nvr(incoming, previous, group='logging-6.5', version_policy='auto-force')


@pytest.mark.parametrize('release', ['1.el9', '202613011611.p2.el9', '202612051661.p2.el9', '20261205161199.p2.el9'])
def test_auto_force_validates_first_build_timestamp(release):
    with pytest.raises(ValueError, match='valid leading build timestamp'):
        validate_auto_force_nvr(image(release=release), 'logging-6.5')
