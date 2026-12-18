"""Exercise RHCOS tracker routing and CVE associations with dual-RHEL image metadata."""

import asyncio
from unittest.mock import AsyncMock, Mock, patch

import pytest
from artcommonlib.model import Model
from elliottlib.cli.attach_cve_flaws_cli import AttachCveFlaws
from elliottlib.cli.find_bugs_sweep_cli import categorize_bugs_by_type, filter_art_managed_jira_trackers
from elliottlib.cli.verify_cve_trackers_cli import verify_cve_trackers
from elliottlib.imagecfg import ImageMetadata
from elliottlib.shipment_model import Issue, Issues, ReleaseNotes, Snapshot, SnapshotSpec


@pytest.fixture
def runtime():
    runtime = Mock(group='openshift-5.1', assembly='5.1.0', group_config=Model({'rhcos': {'from_art': True}}))
    runtime.get_default_advisories.return_value = {}
    images = []
    for el_target in (9, 10):
        for kind in ('image', 'extensions'):
            key = f'rhcos-node-{kind}'
            image = object.__new__(ImageMetadata)
            image.distgit_key = key if el_target == 9 else f'{key}-rhel10'
            image._component_name = f'{key}-container'
            image.config = Model(
                {
                    'el_target': el_target,
                    'for_payload': True,
                    'for_release': True,
                    'konflux': {'post_build': 'rhcos_node_image'},
                    'delivery': {
                        'delivery_repo_names': [
                            f'openshift5/ose-rhel-coreos{"-extensions" if kind == "extensions" else ""}-rhel{el_target}'
                        ],
                    },
                }
            )
            images.append(image)
    runtime.image_metas.return_value = images
    return runtime


def _tracker(pscomponent):
    bug = Mock(id='OCPBUGS-1', whiteboard_component=pscomponent, component='', sub_component='')
    bug.is_tracker_bug.return_value = True
    bug.has_valid_target_version_in_summary.return_value = True
    return bug


def _builds(el_targets=(9, 10)):
    return [f'rhcos-node-image-container-5.1.0-202612170000.p0.el{el_target}' for el_target in el_targets]


@pytest.mark.parametrize(
    'pscomponent',
    [
        'rhcos',
        'openshift/ose-rhel-coreos-9',
        'openshift/ose-rhel-coreos-10',
        'openshift5/ose-rhel-coreos-rhel9',
        'openshift5/ose-rhel-coreos-rhel10',
    ],
)
def test_trackers_survive_filtering_and_match_image_shipment(runtime, pscomponent):
    tracker = _tracker(pscomponent)
    bugs = filter_art_managed_jira_trackers(runtime, [tracker])
    result, issues = categorize_bugs_by_type(runtime, bugs, {'image': _builds()}, 5, 1)
    assert result['image'] == {tracker}
    assert issues == []
    assert 'rhcos' not in result


def test_rhel10_tracker_does_not_match_rhel9_build(runtime):
    with pytest.raises(ValueError, match='No attached builds found'):
        categorize_bugs_by_type(runtime, [_tracker('openshift/ose-rhel-coreos-10')], {'image': _builds((9,))}, 5, 1)


def test_legacy_source_keeps_brew_advisory_routing(runtime):
    runtime.group_config = Model({'rhcos': {'from_art': False}})
    runtime.get_default_advisories.return_value = {'rhcos': 123}
    tracker = _tracker('rhcos')
    result, issues = categorize_bugs_by_type(runtime, [tracker], {'rhcos': ['rhcos-x86_64-5.1.0-1']}, 5, 1)
    assert result['rhcos'] == {tracker}
    assert result['image'] == set()
    assert issues == []


@pytest.mark.parametrize(
    ('pscomponent', 'keys'),
    [
        (
            'rhcos',
            {'rhcos-node-image', 'rhcos-node-image-rhel10', 'rhcos-node-extensions', 'rhcos-node-extensions-rhel10'},
        ),
        ('openshift/ose-rhel-coreos-9', {'rhcos-node-image', 'rhcos-node-extensions'}),
        ('openshift/ose-rhel-coreos-10', {'rhcos-node-image-rhel10', 'rhcos-node-extensions-rhel10'}),
        ('rhcos-node-image-container', {'rhcos-node-image', 'rhcos-node-image-rhel10'}),
        ('openshift5/ose-rhel-coreos-rhel10', {'rhcos-node-image-rhel10'}),
    ],
)
def test_cve_mapping_resolves_all_applicable_shipment_components(runtime, pscomponent, keys):
    attached = {f'ose-5-1-{image.distgit_key}' for image in runtime.image_metas()}
    result = AttachCveFlaws.get_cve_component_mapping(
        runtime,
        [Mock(id=101, alias=['CVE-2026-12345'])],
        [_tracker(pscomponent)],
        {'OCPBUGS-1': [101]},
        attached,
        konflux=True,
    )
    assert result == {'CVE-2026-12345': {f'ose-5-1-{key}' for key in keys}}


def test_cve_mapping_uses_only_components_present_in_shipment(runtime):
    attached = {'ose-5-1-rhcos-node-image-rhel10'}
    result = AttachCveFlaws.get_cve_component_mapping(
        runtime,
        [Mock(id=101, alias=['CVE-2026-12345'])],
        [_tracker('rhcos-node-image-container')],
        {'OCPBUGS-1': [101]},
        attached,
        konflux=True,
    )
    assert result == {'CVE-2026-12345': attached}


@pytest.mark.parametrize('attached', [set(), {'ose-5-1-rhcos-node-image-rhel10'}])
def test_rhel9_cve_mapping_rejects_shipment_without_rhel9(runtime, attached):
    with pytest.raises(ValueError, match='not present in the shipment'):
        AttachCveFlaws.get_cve_component_mapping(
            runtime,
            [Mock(id=101, alias=['CVE-2026-12345'])],
            [_tracker('openshift/ose-rhel-coreos-9')],
            {'OCPBUGS-1': [101]},
            attached,
            konflux=True,
        )


@pytest.mark.parametrize('attached', [set(), {'OCPBUGS-1'}])
def test_verify_checks_art_trackers_in_shipment_and_skips_rhcos_et(runtime, attached):
    runtime.get_releases_config.return_value = Model(
        {
            'releases': {
                '5.1.0': {
                    'assembly': {
                        'group': {
                            'advisories': {'rhcos': 123},
                            'shipment': {'url': 'https://gitlab.example.com/mr/1', 'advisories': [{'kind': 'image'}]},
                        }
                    }
                }
            }
        }
    )
    with (
        patch('elliottlib.cli.verify_cve_trackers_cli.find_cve_tracker_bugs', new_callable=AsyncMock) as find,
        patch('elliottlib.cli.verify_cve_trackers_cli.get_shipment_jira_issues', return_value=attached),
        patch('elliottlib.cli.verify_cve_trackers_cli.errata') as errata,
    ):
        find.return_value = {'image': [_tracker('rhcos')]}
        result = asyncio.run(verify_cve_trackers(runtime))
    assert result.ok == bool(attached)
    assert [tracker.kind for tracker in result.missed_trackers] == ([] if attached else ['image'])
    errata.get_raw_erratum.assert_not_called()


@pytest.mark.parametrize('builds', [{}, {'image': []}, {'rpm': ['rpm-1-1']}, {'image': _builds((9,))}])
@pytest.mark.parametrize('pscomponent', ['openshift/ose-rhel-coreos-10', 'openshift5/ose-rhel-coreos-rhel10'])
def test_verify_fails_for_unmatched_rhcos_trackers_even_when_permissive(runtime, builds, pscomponent):
    runtime.get_major_minor.return_value = (5, 1)
    with (
        patch(
            'elliottlib.cli.verify_cve_trackers_cli.get_bugs_sweep',
            new=AsyncMock(return_value=[_tracker(pscomponent)]),
        ),
        patch('elliottlib.cli.verify_cve_trackers_cli.get_builds_by_advisory_kind', return_value=builds),
        pytest.raises(ValueError, match='No attached builds found.*OCPBUGS-1'),
    ):
        asyncio.run(verify_cve_trackers(runtime))


def test_tracker_repository_without_exact_metadata_cannot_fall_back_to_shared_package(runtime):
    runtime.image_metas.return_value = [image for image in runtime.image_metas() if image.branch_el_target() == 9]
    with pytest.raises(ValueError, match='No attached builds found.*OCPBUGS-1'):
        categorize_bugs_by_type(
            runtime,
            [_tracker('openshift5/ose-rhel-coreos-rhel10')],
            {'image': _builds((9,))},
            5,
            1,
            require_tracker_builds=True,
        )


@pytest.mark.parametrize('has_snapshot', [False, True])
def test_cve_attachment_distinguishes_missing_and_empty_snapshots(runtime, has_snapshot):
    runtime.get_errata_config.return_value = {}
    runtime.get_major_minor_patch.return_value = (5, 1, 0)
    runtime.get_releases_config.return_value = Model(
        {
            'releases': {
                '5.1.0': {
                    'assembly': {
                        'group': {
                            'shipment': {'url': 'https://gitlab.example.com/mr/1', 'advisories': [{'kind': 'image'}]}
                        }
                    }
                }
            }
        }
    )
    notes = ReleaseNotes(
        type='RHBA',
        synopsis='Original synopsis',
        topic='Original topic',
        description='Original description',
        solution='Original solution',
        issues=Issues(fixed=[Issue(id='OCPBUGS-1', source='redhat.atlassian.net')]),
    )
    snapshot = (
        Snapshot(spec=SnapshotSpec(application='openshift-5-1', components=[]), nvrs=[]) if has_snapshot else None
    )
    shipment = Mock(shipment=Mock(snapshot=snapshot, data=Mock(releaseNotes=notes)))
    pipeline = AttachCveFlaws(runtime, 0, False, 'image', 'json', False)
    pipeline.get_attached_trackers = Mock(return_value=[_tracker('rhcos-node-image-container')])
    flaw = Mock(id=101, alias=['CVE-2026-12345'], severity='high', summary='CVE-2026-12345 example flaw')
    boilerplate = {
        'synopsis': 'Security update',
        'topic': 'Security fixes',
        'description': 'Details',
        'solution': 'Update',
    }
    with (
        patch('elliottlib.cli.attach_cve_flaws_cli.get_shipment_config_from_mr', return_value=shipment),
        patch('elliottlib.cli.attach_cve_flaws_cli.get_flaws', return_value=({'OCPBUGS-1': [101]}, [flaw])),
        patch.object(pipeline, '_fail_on_vulnerability_draft_flaws'),
        patch('elliottlib.cli.attach_cve_flaws_cli.get_advisory_boilerplate', return_value=boilerplate),
    ):
        if has_snapshot:
            with pytest.raises(ValueError, match='not present in the shipment'):
                asyncio.run(pipeline.handle_konflux_cve_flaws())
        else:
            updated = asyncio.run(pipeline.handle_konflux_cve_flaws())
            assert {(cve.key, cve.component) for cve in updated.cves} == {
                ('CVE-2026-12345', 'ose-5-1-rhcos-node-image'),
                ('CVE-2026-12345', 'ose-5-1-rhcos-node-image-rhel10'),
            }
