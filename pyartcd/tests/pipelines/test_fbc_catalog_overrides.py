"""Verify serialized catalog replacements through inheritance, persistence, and consumers."""

import asyncio
from copy import deepcopy
from unittest.mock import AsyncMock, MagicMock

import pytest
from artcommonlib.assembly import assembly_basis, assembly_group_config, assembly_image_pins
from artcommonlib.model import Model
from elliottlib.shipment_model import Snapshot, SnapshotSpec
from elliottlib.unified_shipment import effective_inputs
from pyartcd.lp_assembly import persist_direct_assembly
from pyartcd.lp_fbc import recorded_assembly_fbcs
from pyartcd.pipelines.prepare_release_lp import PrepareReleaseLPPipeline
from pyartcd.pipelines.release_from_fbc import ReleaseFromFbcPipeline
from validator.schema.releases_schema import validate
from yaml import safe_dump, safe_load

ASSEMBLY = '3.18.5'
PIN = 'quay-operator-container-3.18.5-1.p2'
SPEC = 'quay.io/test/catalog@sha256:' + 'a' * 64
SOURCE = 'quay-operator-fbc-3.18.5-1.ocp4.22'
MERGED = 'quay-fbc-unified-4.22-1.ocp4.22'
MERGED_SPEC = 'quay.io/test/merged@sha256:' + 'b' * 64
MR = 'https://gitlab.example/art/data/-/merge_requests/123'


def original_releases(inherited, order):
    basis = {'brew_event': 10}
    group = {'shipment': {'mr': MR}, 'OCP_TARGET_VERSIONS': ['4.22']}
    fields = {
        'plain-first': [('', '4.21'), ('!', '4.20')],
        'override-first': [('!', '4.20'), ('', '4.21')],
        'override-only': [('!', '4.20')],
        'parent-only': [],
    }
    for suffix, target in fields[order]:
        basis['fbc_pullspecs' + suffix] = {target: SPEC}
        group['fbc_builds' + suffix] = {
            target: {
                'old-operator': {
                    'nvr': f'old-operator-fbc-3.18.5-1.ocp{target}',
                    'pullspec': SPEC,
                    'operand_nvrs': [PIN],
                }
            }
        }
    child = {
        'type': 'standard',
        'basis': basis,
        'group': group,
        'members': {
            'images': [
                {'distgit_key': 'quay-operator', 'why': 'Selected release pin', 'metadata': {'is': {'nvr': PIN}}},
            ]
        },
    }
    releases = {'releases': {ASSEMBLY: {'assembly': child}}}
    if inherited:
        basis['assembly'] = '3.18.4'
        releases['releases']['3.18.4'] = {
            'assembly': {
                'type': 'standard',
                'basis': {
                    'fbc_pullspecs': {'4.19': SPEC},
                },
                'group': {
                    'fbc_builds': {
                        '4.22': {
                            'parent-operator': {
                                'nvr': 'parent-operator-fbc-3.18.4-1.ocp4.22',
                                'pullspec': SPEC,
                                'operand_nvrs': [PIN],
                            }
                        }
                    }
                },
            }
        }
    return releases


def snapshot(nvr, spec):
    return Snapshot(
        nvrs=[nvr],
        spec=SnapshotSpec(
            application='quay-fbc-unified',
            components=[
                {
                    'name': 'quay-fbc-unified-4-22',
                    'containerImage': spec,
                    'source': {'git': {'url': 'https://github.com/example/art-fbc', 'revision': 'a' * 40}},
                }
            ],
        ),
    )


@pytest.mark.parametrize('producer', ['prepare', 'release'])
@pytest.mark.parametrize('order', ['plain-first', 'override-first', 'override-only', 'parent-only'])
@pytest.mark.parametrize('inherited', [False, True])
def test_catalog_replacements_survive_key_order_inheritance_and_publication(
    tmp_path, monkeypatch, producer, order, inherited
):
    original = original_releases(inherited, order)
    before = deepcopy(original)
    runtime = MagicMock(working_dir=tmp_path, dry_run=False, config={})
    snapshots = {MERGED: snapshot(MERGED, MERGED_SPEC)}
    if producer == 'prepare':
        pipeline = PrepareReleaseLPPipeline(runtime, 'quay-3.18', ASSEMBLY)
        pipeline._releases_config = original
        pipeline._prepare_catalog_assembly(snapshots, [(SOURCE, SPEC)], [PIN])
    else:
        pipeline = ReleaseFromFbcPipeline(runtime, 'quay-3.18', ASSEMBLY, [SPEC])
        pipeline._releases_config = original
        pipeline._component_doozer_keys = {'quay-operator-container': 'quay-operator'}
        pipeline._load_component_doozer_keys = AsyncMock(return_value=pipeline._component_doozer_keys)
        pipeline._source_fbc_inputs = [(SOURCE, SPEC)]
        asyncio.run(pipeline._prepare_assembly([PIN], snapshots))
    assert original == before
    written = safe_load((tmp_path / 'assembly.yml').read_text())['releases'][ASSEMBLY]['assembly']
    records = {'4.22': {'quay-operator': {'nvr': SOURCE, 'pullspec': SPEC, 'operand_nvrs': [PIN]}}}
    suffix = '!' if inherited else ''
    assert written['basis']['fbc_pullspecs' + suffix] == {'4.22': MERGED_SPEC}
    assert written['group']['fbc_builds' + suffix] == records
    assert [k for k in written['basis'] if k.startswith('fbc_pullspecs')] == ['fbc_pullspecs' + suffix]
    assert [k for k in written['group'] if k.startswith('fbc_builds')] == ['fbc_builds' + suffix]
    assert written['basis']['brew_event'] == 10
    assert written['group']['OCP_TARGET_VERSIONS'] == ['4.22']

    def assert_effective(document):
        assert validate('releases.yml', document) is None
        model = Model(document)
        assert assembly_basis(model, ASSEMBLY).fbc_pullspecs.primitive() == {'4.22': MERGED_SPEC}
        assert assembly_group_config(model, ASSEMBLY, Model({})).fbc_builds.primitive() == records
        assert assembly_image_pins(model, ASSEMBLY) == {'quay-operator': PIN}
        assert recorded_assembly_fbcs(document, ASSEMBLY, '4.22') == records['4.22']
        assert effective_inputs(document, ASSEMBLY, '4.22')['fbcs'] == {
            'quay-operator': {'nvr': SOURCE, 'pullspec': SPEC},
        }
        for target in ('4.19', '4.20', '4.21'):
            with pytest.raises(ValueError, match='no recorded FBCs'):
                recorded_assembly_fbcs(document, ASSEMBLY, target)

    published = deepcopy(original)
    published['releases'][ASSEMBLY]['assembly'] = written
    assert_effective(published)
    checkout = tmp_path / 'build-data'
    checkout.mkdir()
    path = checkout / 'releases.yml'
    path.write_text(safe_dump(original, sort_keys=False))
    repo = MagicMock(_directory=checkout, fetch_switch_branch=AsyncMock())
    monkeypatch.setattr('pyartcd.lp_assembly.merge_assembly_pr', AsyncMock(return_value=True))
    assert asyncio.run(
        persist_direct_assembly(
            repo, 'quay-3.18', ASSEMBLY, written, original, MR, repo_url='https://github.com/example/build-data'
        )
    )
    saved = safe_load(path.read_text())
    assert_effective(saved)
    if inherited:
        assert saved['releases']['3.18.4'] == original['releases']['3.18.4']
    assert not asyncio.run(
        persist_direct_assembly(
            repo, 'quay-3.18', ASSEMBLY, written, saved, MR, repo_url='https://github.com/example/build-data'
        )
    )


def test_explicit_unified_inheritance_retains_existing_plain_keys(tmp_path):
    original = original_releases(True, 'plain-first')
    # The explicit workflow's existing plain-key output is outside automatic combination.
    original['releases'][ASSEMBLY]['assembly']['basis'].pop('fbc_pullspecs!')
    original['releases'][ASSEMBLY]['assembly']['group'].pop('fbc_builds!')
    pipeline = ReleaseFromFbcPipeline(
        MagicMock(working_dir=tmp_path, dry_run=False, config={}), 'quay-3.18', ASSEMBLY, [SPEC], unified_fbc=True
    )
    pipeline._releases_config = original
    pipeline._component_doozer_keys = {'quay-operator-container': 'quay-operator'}
    pipeline._load_component_doozer_keys = AsyncMock(return_value=pipeline._component_doozer_keys)
    asyncio.run(pipeline._prepare_assembly([PIN], {SOURCE: snapshot(SOURCE, SPEC)}))
    written = safe_load((tmp_path / 'assembly.yml').read_text())['releases'][ASSEMBLY]['assembly']
    assert 'fbc_pullspecs' in written['basis'] and 'fbc_pullspecs!' not in written['basis']
    assert 'fbc_builds' in written['group'] and 'fbc_builds!' not in written['group']


def test_concurrent_override_record_changes_block_publication(tmp_path, monkeypatch):
    original = original_releases(True, 'override-first')
    current = deepcopy(original)
    current['releases'][ASSEMBLY]['assembly']['group']['fbc_builds!']['4.20']['old-operator']['pullspec'] = MERGED_SPEC
    path = tmp_path / 'releases.yml'
    path.write_text(safe_dump(current, sort_keys=False))
    repo = MagicMock(_directory=tmp_path, fetch_switch_branch=AsyncMock())
    merge = AsyncMock()
    monkeypatch.setattr('pyartcd.lp_assembly.merge_assembly_pr', merge)
    before = path.read_text()
    with pytest.raises(RuntimeError, match='changed concurrently'):
        asyncio.run(
            persist_direct_assembly(
                repo,
                'quay-3.18',
                ASSEMBLY,
                original['releases'][ASSEMBLY]['assembly'],
                original,
                MR,
                repo_url='https://github.com/example/build-data',
            )
        )
    assert path.read_text() == before
    merge.assert_not_awaited()
