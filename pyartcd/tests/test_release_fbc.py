"""Validate merge selection and provenance recovery independently of build orchestration."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from artcommonlib.assembly import assembly_group_config
from artcommonlib.model import Model
from pyartcd.lp_fbc import assembly_fbc_records, recorded_assembly_fbcs
from pyartcd.release_fbc import (
    FbcMergeContext,
    fbc_merge_targets,
    merge_fbc_catalogs,
    original_fbc_inputs,
    resolve_fbc_merge_context,
    source_fbc_records,
    unified_fbc_application,
    validate_fbc_merge_context,
    validated_fbc_record,
)

GROUP = 'quay-3.18'
NVR = 'quay-operator-fbc-3.18.5-1.ocp4.22'
SPEC = 'quay.io/test/fbc@sha256:' + 'a' * 64
MERGED = 'quay-fbc-unified-4.22-2.ocp4.22'


def test_merge_selection_requires_distinct_operators_on_the_same_target():
    other_target = NVR.replace('ocp4.22', 'ocp4.21')
    assert fbc_merge_targets([NVR, other_target], [SPEC, SPEC]) == {}
    other_operator = NVR.replace('quay-operator', 'quay-bridge-operator')
    assert fbc_merge_targets([NVR, other_operator, other_target], [SPEC] * 3) == {
        '4.22': [(NVR, SPEC), (other_operator, SPEC)]
    }


@pytest.mark.parametrize(
    'nvrs,specs',
    [([NVR], []), ([NVR, NVR], [SPEC, SPEC]), ([NVR.replace('.ocp4.22', '')], [SPEC]), ([MERGED], [SPEC])],
)
def test_ambiguous_merge_selections_are_rejected(nvrs, specs):
    with pytest.raises(ValueError):
        fbc_merge_targets(nvrs, specs)


def test_unified_application_uses_configured_product_prefix():
    assert unified_fbc_application('cluster-observability-operator') == 'coo-fbc-unified'
    assert unified_fbc_application('quay') == 'quay-fbc-unified'


@pytest.mark.parametrize('bad_field', [None, 'group', 'outcome', 'digest', 'image_pullspec'])
def test_source_record_requires_group_success_and_matching_digest(monkeypatch, bad_field):
    record = SimpleNamespace(nvr=NVR, group=GROUP, outcome='success', image_pullspec=SPEC)
    info = {'listDigest': 'sha256:' + 'a' * 64}
    if bad_field == 'digest':
        info['listDigest'] = 'sha256:' + 'b' * 64
    elif bad_field:
        setattr(record, bad_field, None)
    db = MagicMock(get_build_records_by_nvrs=AsyncMock(return_value=[record]))
    monkeypatch.setattr('pyartcd.release_fbc.KonfluxDb', lambda: db)
    image_info = AsyncMock(return_value=info)
    monkeypatch.setattr('pyartcd.release_fbc.oc_image_info_for_arch_async', image_info)
    if bad_field:
        with pytest.raises(ValueError):
            asyncio.run(validated_fbc_record(NVR, SPEC, GROUP, '/auth.json'))
    else:
        assert asyncio.run(validated_fbc_record(NVR, SPEC, GROUP, '/auth.json')) == record
        image_info.assert_awaited_once_with(SPEC, registry_config='/auth.json')
        assert db.get_build_records_by_nvrs.await_args.kwargs['where'] == {'group': GROUP}
        assert str(db.get_build_records_by_nvrs.await_args.kwargs['outcome']) == 'success'


@pytest.mark.parametrize('bad_field', [None, 'product', 'ocp_target_version', 'group', 'pullspec', 'inputs'])
def test_merged_inputs_expand_only_from_pinned_same_group_provenance(monkeypatch, bad_field):
    record = SimpleNamespace(rebase_repo_url='https://github.com/example/art-fbc', rebase_commitish='c' * 40)
    validate = AsyncMock(return_value=record)
    monkeypatch.setattr('pyartcd.release_fbc.validated_fbc_record', validate)
    provenance = {
        'product': 'quay',
        'ocp_target_version': '4.22',
        'inputs': [{'nvr': NVR, 'pullspec': SPEC, 'group': GROUP}],
    }
    if bad_field in ('group', 'pullspec'):
        provenance['inputs'][0][bad_field] = 'incorrect'
    elif bad_field:
        provenance[bad_field] = [] if bad_field == 'inputs' else 'incorrect'
    repo = MagicMock()
    repo.get_contents.return_value.decoded_content = json.dumps(provenance).encode()
    client = MagicMock()
    client.get_repo.return_value = repo
    monkeypatch.setattr('pyartcd.release_fbc.get_github_client_for_org', lambda _: client)
    if bad_field:
        with pytest.raises(ValueError):
            asyncio.run(original_fbc_inputs([MERGED], [SPEC], GROUP, 'quay', None))
    else:
        assert asyncio.run(original_fbc_inputs([MERGED], [SPEC], GROUP, 'quay', None)) == ([NVR], [SPEC])
        repo.get_contents.assert_called_once_with('unified-provenance.json', ref='c' * 40)
        assert [call.args[0] for call in validate.await_args_list] == [MERGED, NVR]


def test_original_inputs_do_not_require_provenance_or_database_reads(monkeypatch):
    validate = AsyncMock()
    monkeypatch.setattr('pyartcd.release_fbc.validated_fbc_record', validate)
    assert asyncio.run(original_fbc_inputs([NVR], [SPEC], GROUP, 'quay', None)) == ([NVR], [SPEC])
    validate.assert_not_awaited()


def test_normal_fbc_only_records_preserve_catalog_but_explicit_unified_requires_pins():
    records = source_fbc_records('3.18.5', [(NVR, SPEC)], [])
    assert records == {'4.22': {'quay-operator': {'nvr': NVR, 'pullspec': SPEC, 'operand_nvrs': []}}}
    with pytest.raises(ValueError, match='operand pins'):
        assembly_fbc_records('3.18.5', [NVR], [SPEC], [])
    releases = {'releases': {'3.18.5': {'assembly': {'group': {'fbc_builds': records}}}}}
    with pytest.raises(ValueError, match='no effective image pins'):
        recorded_assembly_fbcs(releases, '3.18.5', '4.22')


@pytest.mark.parametrize('configured_product', [None, 'quay', 'mta'])
def test_context_uses_inferred_product_but_rejects_explicit_mismatch(configured_product):
    config = {'OCP_TARGET_VERSIONS': ['4.22']}
    if configured_product:
        config['product'] = configured_product
    context = FbcMergeContext('a' * 40, config)
    if configured_product == 'mta':
        with pytest.raises(ValueError, match='does not support product'):
            validate_fbc_merge_context(context, GROUP, 'quay', ['4.22'])
    else:
        validate_fbc_merge_context(context, GROUP, 'quay', ['4.22'])


def test_matching_digest_in_a_mirror_is_rejected_at_preflight(monkeypatch):
    record = SimpleNamespace(nvr=NVR, group=GROUP, outcome='success', image_pullspec=SPEC)
    monkeypatch.setattr(
        'pyartcd.release_fbc.KonfluxDb', lambda: MagicMock(get_build_records_by_nvrs=AsyncMock(return_value=[record]))
    )
    monkeypatch.setattr(
        'pyartcd.release_fbc.oc_image_info_for_arch_async', AsyncMock(return_value={'listDigest': 'sha256:' + 'a' * 64})
    )
    with pytest.raises(ValueError, match='Mirrored FBC repositories.*use quay.io/test/fbc'):
        asyncio.run(validated_fbc_record(NVR, SPEC.replace('quay.io/test/fbc', 'mirror.example/fbc'), GROUP, None))


def test_remote_merge_context_pins_named_assembly_configuration(tmp_path, monkeypatch):
    runtime = SimpleNamespace(working_dir=tmp_path, dry_run=False)
    repo = MagicMock(_directory=tmp_path / 'config', setup=AsyncMock(), fetch_switch_branch=AsyncMock())
    monkeypatch.setattr('pyartcd.release_fbc.GitRepository', lambda *args, **kwargs: repo)
    monkeypatch.setattr(
        'pyartcd.release_fbc.exectools.cmd_gather_async', AsyncMock(return_value=(0, 'd' * 40 + '\n', ''))
    )
    config = {'product': 'quay', 'OCP_TARGET_VERSIONS': ['4.22']}
    load = AsyncMock(return_value=config)
    monkeypatch.setattr('pyartcd.release_fbc.load_group_config', load)
    context = asyncio.run(
        resolve_fbc_merge_context(runtime, GROUP, '3.18.5', 'https://github.com/example/build-data', 'custom-ref')
    )
    assert context == FbcMergeContext('d' * 40, config)
    repo.fetch_switch_branch.assert_awaited_once_with(GROUP, upstream_ref='custom-ref')
    load.assert_awaited_once_with(GROUP, '3.18.5', None, 'https://github.com/example/build-data', 'd' * 40)


def test_assembly_only_target_reaches_actual_merge_worker_and_doozer_command(tmp_path, monkeypatch):
    from pathlib import Path

    from pyartcd.pipelines.merge_layered_fbc import MergeLayeredFbcPipeline

    runtime = SimpleNamespace(working_dir=tmp_path, dry_run=False, logger=MagicMock())
    sources = [(NVR, SPEC), (NVR.replace('quay-operator', 'other-operator'), SPEC.replace('a' * 64, 'b' * 64))]
    selected_assemblies = []

    async def config(group, assembly, env, data_path, revision):
        selected_assemblies.append((assembly, revision))
        base = Model({'product': 'quay', 'OCP_TARGET_VERSIONS': ['4.21']})
        releases = Model({'releases': {'3.18.5': {'assembly': {'group': {'OCP_TARGET_VERSIONS!': ['4.22']}}}}})
        return assembly_group_config(releases, assembly, base).primitive()

    monkeypatch.setattr('pyartcd.pipelines.merge_layered_fbc.load_group_config', config)
    monkeypatch.setattr(MergeLayeredFbcPipeline, '_resolve_groups', AsyncMock(return_value=[GROUP]))

    async def run_build(worker):
        return await worker._build()

    monkeypatch.setattr(MergeLayeredFbcPipeline, '_run_build', run_build)
    commands = []

    async def command(cmd, **kwargs):
        commands.append(cmd)
        destination = next(arg.split('=', 1)[1] for arg in cmd if arg.startswith('--output-file='))
        Path(destination).write_text(
            json.dumps(
                {
                    'nvr': MERGED,
                    'application': 'quay-fbc-unified',
                    'component': 'quay-fbc-unified-4-22',
                    'pullspec': SPEC,
                    'build_url': 'https://konflux.example/build',
                    'source_repo': 'https://github.com/example/art-fbc',
                    'source_commit': 'c' * 40,
                    'provenance': {
                        'product': 'quay',
                        'ocp_target_version': '4.22',
                        'inputs': [{'nvr': nvr, 'pullspec': spec, 'group': GROUP} for nvr, spec in sources],
                    },
                }
            )
        )

    monkeypatch.setattr('pyartcd.pipelines.merge_layered_fbc.exectools.cmd_assert_async', command)
    outputs = asyncio.run(
        merge_fbc_catalogs(
            runtime, GROUP, '3.18.5', 'quay', {'4.22': sources}, 'https://github.com/example/build-data', 'd' * 40
        )
    )
    assert outputs[MERGED].spec.application == 'quay-fbc-unified'
    assert selected_assemblies == [('3.18.5', 'd' * 40)]
    assert '--assembly=3.18.5' in commands[0]
    assert f'--group={GROUP}@' + 'd' * 40 in commands[0]

    # The standalone multi-stream worker retains its stream contract.
    legacy = MergeLayeredFbcPipeline(runtime, '4.22', fbc_builds=(SPEC,), product='quay')
    with pytest.raises(ValueError, match='does not support OCP 4.22'):
        asyncio.run(legacy.run())
