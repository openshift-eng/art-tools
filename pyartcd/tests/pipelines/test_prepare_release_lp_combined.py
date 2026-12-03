"""Exercise single-assembly catalog combination without changing record-only preparation."""

import asyncio
import json
from copy import deepcopy
from unittest.mock import AsyncMock, MagicMock

import pytest
from artcommonlib.util import new_roundtrip_yaml_handler
from elliottlib.shipment_model import Snapshot, SnapshotSpec
from pyartcd.fbc_build import FbcBuildResult
from pyartcd.pipelines.prepare_release_lp import PrepareReleaseLPPipeline
from pyartcd.release_fbc import FbcMergeContext
from validator.schema.releases_schema import validate as validate_releases
from yaml import safe_load

YAML = new_roundtrip_yaml_handler()


def prepare(
    tmp_path,
    monkeypatch,
    *,
    operators=('quay-operator', 'container-security-operator'),
    targets=('4.21', '4.22'),
    create_mr=False,
    unified_fbc=False,
):
    runtime = MagicMock(
        working_dir=tmp_path,
        dry_run=False,
        config={'build_config': {'ocp_build_data_repo_push_url': 'https://github.com/example/build-data'}},
    )
    pipeline = PrepareReleaseLPPipeline(runtime, 'quay-3.18', '3.18.5', create_mr=create_mr, unified_fbc=unified_fbc)
    pins = [f'{operator}-container-3.18.5-1.p0' for operator in operators]
    bundles = [f'{operator}-bundle-container-3.18.5-1' for operator in operators]
    definition = {
        'type': 'standard',
        'basis': {},
        'members': {
            'images': [
                {'distgit_key': operator, 'why': 'Selected release image', 'metadata': {'is': {'nvr': pin}}}
                for operator, pin in zip(operators, pins)
            ]
        },
        'group': {'OCP_TARGET_VERSIONS': list(targets)},
    }
    pipeline._releases_config = {'releases': {'3.18.5': {'assembly': deepcopy(definition)}}}
    pipeline._check_env_vars = MagicMock()
    pipeline._setup_working_dir = MagicMock()
    pipeline._setup_shipment_repo = AsyncMock()
    pipeline._load_product_from_group_config = AsyncMock(return_value='quay')
    pipeline._load_assembly = AsyncMock(return_value={'assembly': deepcopy(definition)})
    pipeline._trigger_bundle_build = AsyncMock(return_value=(bundles, pins))
    pipeline._validate_fbc_pins = AsyncMock()
    pipeline._load_release_notes_template = MagicMock(return_value=None)
    pipeline._write_shipment_file = AsyncMock()
    pipeline._create_shipment_mr = AsyncMock(return_value='https://gitlab.example/art/data/-/merge_requests/123')
    pipeline._update_assembly_with_shipment_url = AsyncMock()
    pipeline._set_shipment_mr_ready = AsyncMock()
    pipeline._gitlab = MagicMock()
    sources = {}
    results = []
    for index, target in enumerate(targets):
        entries = []
        for offset, operator in enumerate(operators):
            nvr = f'{operator}-fbc-3.18.5-1.ocp{target}'
            spec = 'quay.io/test/fbc@sha256:' + format(index * 10 + offset + 1, '064x')
            sources[nvr] = spec
            entries.append(nvr)
        results.append(FbcBuildResult(target, tuple(pins), tuple(entries), tuple(sources[nvr] for nvr in entries)))
    source_builder = AsyncMock(return_value=results)
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.build_fbc_catalogs', source_builder)
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.validate_fbc_related_images', AsyncMock())
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.validate_snapshot_against_rpa', AsyncMock())
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.validated_fbc_record', AsyncMock())
    config = {'product': 'quay', 'OCP_TARGET_VERSIONS': list(targets)}
    context = AsyncMock(return_value=FbcMergeContext('d' * 40, config))
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.resolve_fbc_merge_context', context)
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.load_group_config', AsyncMock(return_value=config))
    monkeypatch.setattr('pyartcd.release_fbc.resolve_shipment_release_plans', MagicMock(return_value=('stage', 'prod')))
    monkeypatch.setattr(
        'pyartcd.pipelines.prepare_release_lp.resolve_shipment_release_plans',
        MagicMock(return_value=('image-stage', 'image-prod')),
    )
    monkeypatch.setattr('pyartcd.release_fbc.GitRepository.setup', AsyncMock())
    monkeypatch.setattr('pyartcd.release_fbc.GitRepository.fetch_switch_branch', AsyncMock())
    update_records = AsyncMock()
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.update_assembly_fbcs', update_records)

    async def snapshot(nvrs):
        fbc = len(nvrs) == 1 and nvrs[0] in sources
        app = 'fbc-quay-3-18' if fbc else 'quay-3-18'
        return [
            Snapshot(
                nvrs=nvrs,
                spec=SnapshotSpec(
                    application=app,
                    components=[
                        {
                            'name': 'original-fbc' if fbc else 'image-component',
                            'containerImage': sources[nvrs[0]] if fbc else 'quay.io/test/image@sha256:' + 'e' * 64,
                            'source': {'git': {'url': 'https://github.com/example/source', 'revision': 'a' * 40}},
                        }
                    ],
                ),
            )
        ]

    pipeline._create_snapshot = AsyncMock(side_effect=snapshot)
    builds = []

    def builder(runtime, **options):
        target = options['ocp_target_version']
        result = {
            'nvr': f'quay-fbc-unified-{target}-2.ocp{target}',
            'application': 'quay-fbc-unified',
            'component': f'quay-fbc-unified-{target}'.replace('.', '-'),
            'pullspec': 'quay.io/test/combined@sha256:' + format(100 + len(builds), '064x'),
            'source_repo': 'https://github.com/example/art-fbc',
            'source_commit': 'b' * 40,
            'build_url': 'https://konflux.example/build',
            'provenance': {
                'product': 'quay',
                'ocp_target_version': target,
                'inputs': [
                    {'nvr': nvr, 'pullspec': spec, 'group': pipeline.group}
                    for nvr, spec in sources.items()
                    if spec in options['fbc_builds']
                ],
            },
        }
        worker = MagicMock(run=AsyncMock(return_value=result))
        builds.append((runtime, options, worker, result))
        return worker

    factory = MagicMock(side_effect=builder)
    monkeypatch.setattr('pyartcd.pipelines.merge_layered_fbc.MergeLayeredFbcPipeline', factory)
    return pipeline, sources, builds, factory, context, source_builder, update_records


@pytest.mark.parametrize('create_mr', [False, True])
@pytest.mark.parametrize('refresh', [False, True])
def test_combines_prepared_operators_and_records_matching_basis(tmp_path, monkeypatch, create_mr, refresh):
    pipeline, sources, builds, _, context, source_builder, update_records = prepare(
        tmp_path, monkeypatch, create_mr=create_mr
    )
    original = deepcopy(pipeline._releases_config['releases']['3.18.5']['assembly'])
    pipeline.refresh_fbcs = refresh
    asyncio.run(pipeline.run())
    shipments = (
        pipeline._create_shipment_mr.await_args.args[0]
        if create_mr
        else {call.args[0]: call.args[1] for call in pipeline._write_shipment_file.await_args_list}
    )
    assert set(shipments) == {'image', 'fbc01', 'fbc02'}
    definition = safe_load((tmp_path / 'assembly.yml').read_text())['releases']['3.18.5']['assembly']
    assert validate_releases('releases.yml', {'releases': {'3.18.5': {'assembly': definition}}}) is None
    assert definition['members'] == original['members']
    assert definition['group']['OCP_TARGET_VERSIONS'] == ['4.21', '4.22']
    assert definition['basis']['fbc_pullspecs'] == {
        options['ocp_target_version']: result['pullspec'] for _, options, _, result in builds
    }
    assert {
        r['nvr']: r['pullspec'] for entries in definition['group']['fbc_builds'].values() for r in entries.values()
    } == sources
    for (_, options, _, result), shipment in zip(builds, [shipments['fbc01'].shipment, shipments['fbc02'].shipment]):
        assert shipment.snapshot.nvrs == [result['nvr']]
        assert shipment.snapshot.spec.components[0].containerImage == result['pullspec']
        assert shipment.metadata.group == 'quay-3.18'
        assert shipment.metadata.assembly == '3.18.5'
        assert shipment.metadata.fbc and not shipment.metadata.unified
        assert shipment.environments.stage.releasePlan == 'stage'
        assert shipment.environments.prod.releasePlan == 'prod'
        assert options['source_assembly'] == '3.18.5'
        assert options['data_gitref'] == 'd' * 40
        assert options['create_mr'] is False
    assert len(pipeline._create_snapshot.await_args_list) == 1  # Only the image shipment uses Elliott.
    context.assert_awaited_once()
    assert source_builder.await_args.kwargs['data_gitref'] == 'd' * 40
    assert set(source_builder.await_args.kwargs['operator_nvrs_by_target']) == {'4.21', '4.22'}
    update_records.assert_not_awaited()


@pytest.mark.parametrize('bad_plan', ['n/a', 'skipped', ' N/A '])
def test_missing_mappings_prevent_source_builds(tmp_path, monkeypatch, bad_plan):
    pipeline, _, _, factory, context, source_builder, _ = prepare(tmp_path, monkeypatch)
    monkeypatch.setattr('pyartcd.release_fbc.resolve_shipment_release_plans', lambda *_: (bad_plan, 'prod'))
    with pytest.raises(ValueError, match='quay-fbc-unified'):
        asyncio.run(pipeline.run())
    source_builder.assert_not_awaited()
    factory.assert_not_called()
    context.assert_not_awaited()
    pipeline._update_assembly_with_shipment_url.assert_not_awaited()


def test_single_operator_keeps_individual_catalogs(tmp_path, monkeypatch):
    pipeline, sources, _, factory, context, source_builder, _ = prepare(
        tmp_path, monkeypatch, operators=('quay-operator',)
    )
    asyncio.run(pipeline.run())
    factory.assert_not_called()
    context.assert_not_awaited()
    assert 'data_gitref' not in source_builder.await_args.kwargs
    records = pipeline._combined_assembly_definition['group']['fbc_builds']
    assert {r['nvr']: r['pullspec'] for entries in records.values() for r in entries.values()} == sources
    assert [call.args[0] for call in pipeline._create_snapshot.await_args_list[1:]] == [[nvr] for nvr in sources]


@pytest.mark.parametrize('dry_run', [False, True])
def test_record_only_workflow_does_not_use_automatic_combination(tmp_path, monkeypatch, dry_run):
    pipeline, sources, _, factory, context, _, update_records = prepare(tmp_path, monkeypatch, unified_fbc=True)
    pipeline.dry_run = pipeline.runtime.dry_run = dry_run
    asyncio.run(pipeline.run())
    factory.assert_not_called()
    context.assert_not_awaited()
    assert pipeline._unified_release_plans is None
    assert pipeline._combined_assembly_definition is None
    assert {call.args[0] for call in pipeline._write_shipment_file.await_args_list} == {'image'}
    assert update_records.await_count == (0 if dry_run else 1)
    if not dry_run:
        records = update_records.await_args.args[3]
        assert {r['nvr']: r['pullspec'] for entries in records.values() for r in entries.values()} == sources


def test_legacy_single_catalog_without_target_keeps_existing_shipment_behavior(tmp_path, monkeypatch):
    pipeline, sources, _, factory, _, builder, _ = prepare(
        tmp_path, monkeypatch, operators=('quay-operator',), targets=('4.22',)
    )
    nvr, spec = next(iter(sources.items()))
    nvr = nvr.removesuffix('.ocp4.22')
    sources.clear()
    sources[nvr] = spec
    monkeypatch.setattr(
        'pyartcd.pipelines.prepare_release_lp.load_group_config',
        AsyncMock(return_value={'product': 'quay', 'OCP_TARGET_VERSIONS': []}),
    )
    builder.return_value = [FbcBuildResult(None, (), (nvr,), (spec,))]
    asyncio.run(pipeline.run())
    factory.assert_not_called()
    assert pipeline._combined_assembly_definition is None
    assert {call.args[0] for call in pipeline._write_shipment_file.await_args_list} == {'image', 'fbc01'}


def test_dry_run_does_not_invent_final_catalogs(tmp_path, monkeypatch):
    pipeline, _, _, factory, _, source_builder, _ = prepare(tmp_path, monkeypatch)
    pipeline.dry_run = pipeline.runtime.dry_run = True
    asyncio.run(pipeline.run())
    source_builder.assert_awaited_once()
    factory.assert_not_called()
    assert not (tmp_path / 'assembly.yml').exists()
    pipeline._write_shipment_file.assert_not_awaited()
    pipeline._update_assembly_with_shipment_url.assert_not_awaited()


def test_failed_second_target_does_not_publish_partial_results(tmp_path, monkeypatch):
    pipeline, _, builds, factory, _, _, _ = prepare(tmp_path, monkeypatch, create_mr=True)
    original_builder = factory.side_effect

    def builder(runtime, **options):
        worker = original_builder(runtime, **options)
        if len(builds) == 2:
            worker.run.side_effect = ValueError('second target failed')
        return worker

    factory.side_effect = builder
    with pytest.raises(ValueError, match='second target failed'):
        asyncio.run(pipeline.run())
    assert not (tmp_path / 'assembly.yml').exists()
    pipeline._create_shipment_mr.assert_not_awaited()
    pipeline._update_assembly_with_shipment_url.assert_not_awaited()


def test_combined_outputs_and_mr_pointer_use_one_guarded_assembly_update(tmp_path, monkeypatch):
    pipeline, _, _, _, _, _, _ = prepare(tmp_path, monkeypatch, create_mr=True)
    expected = deepcopy(pipeline._releases_config)
    pipeline._update_assembly_with_shipment_url = PrepareReleaseLPPipeline._update_assembly_with_shipment_url.__get__(
        pipeline
    )
    persist = AsyncMock(return_value=True)
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.persist_direct_assembly', persist)
    pointer_only = AsyncMock()
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.update_shipment_mr_url', pointer_only)
    asyncio.run(pipeline.run())
    persist.assert_awaited_once()
    assert persist.await_args.args[3] == pipeline._combined_assembly_definition
    assert persist.await_args.args[4] == expected
    assert persist.await_args.args[5] == 'https://gitlab.example/art/data/-/merge_requests/123'
    pointer_only.assert_not_awaited()


def test_reused_mr_also_persists_changed_catalogs(tmp_path, monkeypatch):
    pipeline, _, _, _, _, _, _ = prepare(tmp_path, monkeypatch, create_mr=True)
    mr_url = 'https://gitlab.example/art/data/-/merge_requests/123'
    pipeline._configured_shipment_mr_url = mr_url
    pipeline._verify_assembly_shipment_url = AsyncMock()
    monkeypatch.setattr(
        'pyartcd.pipelines.prepare_release_lp.validate_shipment_mr_for_operation',
        AsyncMock(return_value=(MagicMock(), MagicMock())),
    )
    reconcile = AsyncMock()
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.reconcile_shipment_mr', reconcile)
    asyncio.run(pipeline.run())
    pipeline._create_shipment_mr.assert_not_awaited()
    reconcile.assert_awaited_once()
    pipeline._update_assembly_with_shipment_url.assert_awaited_once_with(mr_url)
    pipeline._set_shipment_mr_ready.assert_awaited_once()


@pytest.mark.parametrize('failure', ['concurrent assembly change', 'build-data PR timed out'])
def test_reused_mr_stays_draft_on_persistence_failure_and_retry(tmp_path, monkeypatch, failure):
    pipeline, _, _, _, _, _, _ = prepare(tmp_path, monkeypatch, create_mr=True)
    pipeline._configured_shipment_mr_url = 'https://gitlab.example/art/data/-/merge_requests/123'
    pipeline._verify_assembly_shipment_url = AsyncMock()
    mr = MagicMock(title='Shipment for quay 3.18.5', labels=['stage-release-success'])
    monkeypatch.setattr(
        'pyartcd.pipelines.prepare_release_lp.validate_shipment_mr_for_operation',
        AsyncMock(return_value=(mr, MagicMock())),
    )

    async def push(*args, **kwargs):
        assert mr.title.startswith('Draft:')
        assert 'stage-release-success' not in mr.labels

    reconcile = AsyncMock(side_effect=push)
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.reconcile_shipment_mr', reconcile)
    pipeline._update_assembly_with_shipment_url.side_effect = RuntimeError(failure)
    with pytest.raises(RuntimeError, match=failure):
        asyncio.run(pipeline.run())
    assert mr.title.startswith('Draft:')
    pipeline._set_shipment_mr_ready.assert_not_awaited()
    reconcile.assert_awaited_once()

    # A retry can publish again, but it must remain draft until persistence succeeds.
    async def persisted(url):
        assert mr.title.startswith('Draft:')

    pipeline._update_assembly_with_shipment_url.side_effect = persisted
    asyncio.run(pipeline.run())
    assert reconcile.await_count == 2
    pipeline._set_shipment_mr_ready.assert_awaited_once()


@pytest.mark.parametrize('operator_count', [1, 2])
def test_real_dry_run_discovery_reaches_only_applicable_merge_preflight(tmp_path, monkeypatch, operator_count):
    pipeline, _, _, factory, context, builder, _ = prepare(tmp_path, monkeypatch)
    pipeline.dry_run = pipeline.runtime.dry_run = True
    pipeline._trigger_bundle_build = PrepareReleaseLPPipeline._trigger_bundle_build.__get__(pipeline)
    pins = pipeline._extract_operand_nvrs(pipeline._releases_config['releases']['3.18.5'])[:operator_count]
    discovery = MagicMock(return_value=(json.dumps({'olm_operator_nvrs': pins}), ''))
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.exectools.cmd_assert', discovery)
    asyncio.run(pipeline.run())
    discovery.assert_called_once()
    assert context.await_count == (1 if operator_count == 2 else 0)
    assert pipeline._unified_release_plans == (('stage', 'prod') if operator_count == 2 else None)
    assert set(next(iter(builder.await_args.kwargs['operator_nvrs_by_target'].values()))) == set(pins)
    factory.assert_not_called()


def test_assembly_and_builds_keep_selected_revision_after_branch_advances(tmp_path, monkeypatch):
    pipeline, _, _, _, context, builder, _ = prepare(tmp_path, monkeypatch)
    selected = deepcopy(pipeline._releases_config)
    pipeline._load_assembly = PrepareReleaseLPPipeline._load_assembly.__get__(pipeline)
    pipeline._load_product_from_group_config = PrepareReleaseLPPipeline._load_product_from_group_config.__get__(
        pipeline
    )
    tip = 'd' * 40

    async def select(*args):
        nonlocal tip
        tip = 'e' * 40
        return FbcMergeContext('d' * 40, {'OCP_TARGET_VERSIONS': ['4.21', '4.22']})

    context.side_effect = select

    async def checkout(group, **kwargs):
        if group == 'main':
            return
        assert kwargs.get('upstream_ref') == 'd' * 40
        path = tmp_path / 'ocp-build-data-read'
        path.mkdir(exist_ok=True)
        YAML.dump(selected, path / 'releases.yml')

    monkeypatch.setattr(
        'pyartcd.pipelines.prepare_release_lp.GitRepository.fetch_switch_branch', AsyncMock(side_effect=checkout)
    )
    asyncio.run(pipeline.run())
    assert tip != pipeline._configuration_context.gitref
    assert pipeline.product == 'quay'
    assert pipeline._releases_config == selected
    context.assert_awaited_once()
    assert builder.await_args.kwargs['data_gitref'] == 'd' * 40
    assert all(
        command[1] == '--group=quay-3.18@' + 'd' * 40
        for command in (pipeline._doozer_base_command, pipeline._elliott_base_command)
    )


def test_explicit_unified_dry_run_keeps_existing_discovery_skip(tmp_path, monkeypatch):
    pipeline, _, _, _, context, _, _ = prepare(tmp_path, monkeypatch, unified_fbc=True)
    pipeline.dry_run = pipeline.runtime.dry_run = True
    pipeline._trigger_bundle_build = PrepareReleaseLPPipeline._trigger_bundle_build.__get__(pipeline)
    discovery = MagicMock()
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.exectools.cmd_assert', discovery)
    assert asyncio.run(pipeline._trigger_bundle_build(['quay-operator-container-3.18.5-1'])) == ([], [])
    discovery.assert_not_called()
    context.assert_not_awaited()


def test_explicit_unified_reuse_keeps_existing_publication_contract(tmp_path, monkeypatch):
    pipeline, _, _, factory, context, _, records = prepare(tmp_path, monkeypatch, unified_fbc=True, create_mr=True)
    pipeline._configured_shipment_mr_url = 'https://gitlab.example/art/data/-/merge_requests/123'
    pipeline._verify_assembly_shipment_url = AsyncMock()
    mr = MagicMock(title='Shipment for quay 3.18.5', labels=['stage-release-success'])
    monkeypatch.setattr(
        'pyartcd.pipelines.prepare_release_lp.validate_shipment_mr_for_operation',
        AsyncMock(return_value=(mr, MagicMock())),
    )
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.reconcile_shipment_mr', AsyncMock())
    draft = MagicMock()
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.set_shipment_mr_draft', draft)
    asyncio.run(pipeline.run())
    records.assert_awaited_once()
    context.assert_not_awaited()
    factory.assert_not_called()
    draft.assert_not_called()
    pipeline._set_shipment_mr_ready.assert_not_awaited()
    pipeline._update_assembly_with_shipment_url.assert_not_awaited()
