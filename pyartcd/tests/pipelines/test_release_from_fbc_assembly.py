"""Exercise direct assembly recording through the release pipeline with mocked services."""

import asyncio
import json
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from artcommonlib.util import new_roundtrip_yaml_handler
from elliottlib.shipment_model import ComponentSource, GitSource, Snapshot, SnapshotComponent, SnapshotSpec
from pyartcd.lp_fbc import recorded_assembly_fbcs
from pyartcd.lp_shipment import ShipmentMRProductionError
from pyartcd.pipelines.release_from_fbc import (
    ReleaseFromFbcPipeline,
    _validate_fbc_digest_pullspecs,
    release_from_fbc,
)
from pyartcd.release_fbc import FbcMergeContext
from validator.schema.releases_schema import validate as validate_releases

PIN = 'oadp-operator-container-1.5.8-1.p0'
BUNDLE = 'oadp-operator-metadata-container-1.5.8-1'
FBC = 'oadp-operator-fbc-1.5.8-20261111120000.ocp4.22'
PULLSPEC = 'quay.io/test/fbc@sha256:' + 'a' * 64
YAML = new_roundtrip_yaml_handler()


def test_normal_fbc_only_release_records_provenance_without_images(tmp_path):
    release = pipeline(tmp_path)
    release.validate_fbc_related_images = AsyncMock(return_value=[])
    asyncio.run(release.run())
    assert release._assembly_definition['group']['fbc_builds']['4.22']['oadp-operator'] == {
        'nvr': FBC,
        'pullspec': PULLSPEC,
        'operand_nvrs': [],
    }
    shipments = release.write_shipment_files_locally.await_args.args[0]
    assert list(shipments) == ['fbc01']
    definition = json.loads(json.dumps(release._assembly_definition))
    assert validate_releases('releases.yml', {'releases': {'1.5.8': {'assembly': definition}}}) is None


def test_explicit_unified_keeps_existing_configuration_resolution(tmp_path, monkeypatch):
    release = pipeline(tmp_path, unified_fbc=True)
    resolve = AsyncMock()
    monkeypatch.setattr('pyartcd.pipelines.release_from_fbc.resolve_fbc_merge_context', resolve)
    load = AsyncMock(return_value={'product': 'oadp'})
    monkeypatch.setattr('pyartcd.pipelines.release_from_fbc.load_group_config', load)
    assert asyncio.run(ReleaseFromFbcPipeline._load_product_from_group_config(release)) == 'oadp'
    load.assert_awaited_once()
    resolve.assert_not_awaited()
    assert release._configuration_context is None


def test_mapping_assembly_and_merge_keep_selected_revision_after_branch_moves(tmp_path, monkeypatch):
    release = pipeline(tmp_path)
    release._load_product_from_group_config = ReleaseFromFbcPipeline._load_product_from_group_config.__get__(release)
    release._load_component_doozer_keys = ReleaseFromFbcPipeline._load_component_doozer_keys.__get__(release)
    release._load_layered_product_shipment_mr = ReleaseFromFbcPipeline._load_layered_product_shipment_mr.__get__(
        release
    )
    release._component_doozer_keys = None
    release._releases_config = None
    tip = 'd' * 40

    async def select(*args):
        nonlocal tip
        tip = 'e' * 40
        return FbcMergeContext('d' * 40, {'OCP_TARGET_VERSIONS': ['4.22']})

    context = AsyncMock(side_effect=select)
    monkeypatch.setattr('pyartcd.pipelines.release_from_fbc.resolve_fbc_merge_context', context)

    async def mappings(cmd):
        assert '--group=oadp-1.5@' + 'd' * 40 in cmd
        assert '--group=oadp-1.5@' + tip not in cmd
        return 0, 'oadp-operator-container: oadp-operator: oadp-operator-metadata-container', ''

    monkeypatch.setattr('pyartcd.pipelines.release_from_fbc.exectools.cmd_gather_async', mappings)

    def read(branch, filename, **kwargs):
        assert branch == 'd' * 40 and branch != tip
        return b'releases: {}'

    release.get_file_from_branch = MagicMock(side_effect=read)
    monkeypatch.setattr(
        'pyartcd.pipelines.release_from_fbc.resolve_fbc_release_plans', AsyncMock(return_value=('stage', 'prod'))
    )
    monkeypatch.setattr('pyartcd.pipelines.release_from_fbc.validated_fbc_record', AsyncMock())

    async def run():
        release.product = await release._load_product_from_group_config()
        await release._load_component_doozer_keys()
        release._load_layered_product_shipment_mr()
        release.fbc_pullspecs = [PULLSPEC, PULLSPEC.replace('a' * 64, 'b' * 64)]
        await release._preflight_fbc_merges([FBC, FBC.replace('oadp-operator', 'another-operator')])
        await release._prepare_assembly([PIN], {FBC: await release.create_snapshot([FBC])})

    asyncio.run(run())
    context.assert_awaited_once()
    assert release._fbc_merge_context.gitref == 'd' * 40
    assert release._assembly_definition['members']['images'][0]['metadata']['is']['nvr'] == PIN


def pipeline(tmp_path, **kwargs):
    """Build a pipeline using real assembly/shipment generation and mocked external services."""
    runtime = MagicMock(working_dir=tmp_path, dry_run=False, config={})
    result = ReleaseFromFbcPipeline(runtime, 'oadp-1.5', '1.5.8', [PULLSPEC], **kwargs)
    result.product = 'oadp'
    result._gitlab = MagicMock()
    result._releases_config = {}
    result._component_doozer_keys = {'oadp-operator-container': 'oadp-operator'}
    result._group_components = {'oadp-operator-container', 'oadp-operator-metadata-container'}
    result._load_component_doozer_keys = AsyncMock(return_value=result._component_doozer_keys)
    result._load_ignore_patch_version_from_group_config = AsyncMock(return_value=False)
    result.check_env_vars = MagicMock()
    result.setup_working_dir = MagicMock()
    result.setup_shipment_repo = AsyncMock()
    result._load_product_from_group_config = AsyncMock(return_value='oadp')
    result._load_layered_product_shipment_mr = MagicMock(return_value=None)
    result.extract_fbc_nvr = MagicMock(return_value=FBC)
    result.validate_fbc_related_images = AsyncMock(return_value=[PIN, BUNDLE])
    result._load_release_notes_template = MagicMock(return_value=None)
    result.write_shipment_files_locally = AsyncMock()
    result.create_shipment_mr = AsyncMock(return_value='https://gitlab.example/art/data/-/merge_requests/123')
    result._update_layered_product_shipment_mr = AsyncMock()
    result._verify_layered_product_shipment_mr = AsyncMock()
    result._update_jira_with_mr_link = MagicMock()
    result.set_shipment_mr_ready = AsyncMock()

    async def snapshot(nvrs):
        return Snapshot(
            nvrs=nvrs,
            spec=SnapshotSpec(
                application='oadp-1-5',
                components=[
                    SnapshotComponent(
                        name='oadp-operator',
                        containerImage=PULLSPEC,
                        source=ComponentSource(
                            git=GitSource(url='https://github.com/example/operator', revision='abc')
                        ),
                    )
                ],
            ),
        )

    result.create_snapshot = AsyncMock(side_effect=snapshot)
    return result


@pytest.fixture(autouse=True)
def external_services():
    """Keep all tests offline while exercising the real orchestration."""
    with (
        patch('pyartcd.pipelines.release_from_fbc.is_nvr_embargoed', return_value=False),
        patch('pyartcd.pipelines.release_from_fbc.resolve_shipment_release_plans', return_value=('stage', 'prod')),
        patch('pyartcd.release_fbc.resolve_shipment_release_plans', return_value=('stage', 'prod')),
        patch('pyartcd.pipelines.release_from_fbc.validate_snapshot_against_rpa', new_callable=AsyncMock),
    ):
        yield


@pytest.mark.parametrize('mode', ['normal', 'dry-run', 'test'])
@pytest.mark.parametrize(
    'pullspec',
    [
        'quay.io/test/fbc:latest',
        'quay.io/test/fbc:v4.19__operator_nvr__oadp-operator-1.5.8-1',
        'quay.io/test/fbc:tag@sha256:' + 'a' * 64,
        'quay.io/test/fbc@sha256:abc',
        'quay.io/test/fbc@sha256:' + 'z' * 64,
        'quay.io/test/fbc@sha512:' + 'a' * 64,
        ':@sha256:' + 'a' * 64,
    ],
)
def test_lp_rejects_non_digest_inputs_before_external_work(tmp_path, mode, pullspec):
    """Reject noncanonical inputs before setup, MR access, or catalog processing in every mode."""
    release = pipeline(tmp_path, create_mr=True, test_mode=mode == 'test')
    release.dry_run = mode == 'dry-run'
    release.fbc_pullspecs = [PULLSPEC, pullspec]
    with pytest.raises(ValueError, match='must use repository@sha256') as error:
        asyncio.run(release.run())
    assert pullspec in str(error.value)
    release.check_env_vars.assert_not_called()
    release.setup_working_dir.assert_not_called()
    release.setup_shipment_repo.assert_not_awaited()
    release._load_layered_product_shipment_mr.assert_not_called()
    release.extract_fbc_nvr.assert_not_called()
    release.create_snapshot.assert_not_awaited()
    release.create_shipment_mr.assert_not_awaited()


def test_digest_inputs_accept_registry_ports_and_multiple_catalogs():
    """Allow untagged digest references, including registries with explicit ports."""
    _validate_fbc_digest_pullspecs([PULLSPEC, 'registry.example:5000/team/fbc@sha256:' + 'b' * 64])


def test_ocp_optional_tag_handling_is_unchanged(tmp_path):
    """OCP optional tags still reach environment checks without the LP-only rejection."""
    release = pipeline(tmp_path, ocp_optional=True)
    release.group = 'openshift-4.22'
    release.assembly = '4.22.0'
    release.fbc_pullspecs = ['quay.io/test/fbc:latest']
    release.check_env_vars.side_effect = RuntimeError('reached OCP environment checks')
    with pytest.raises(RuntimeError, match='reached OCP environment checks'):
        asyncio.run(release.run())
    release.check_env_vars.assert_called_once()


def test_refreshed_tags_are_rejected_before_snapshot_or_mr_updates(tmp_path):
    """Require refresh results to remain immutable before using their catalog contents."""
    release = pipeline(tmp_path, create_mr=True, refresh_fbcs=True)
    release._refresh_fbc_pullspecs = AsyncMock(return_value=['quay.io/test/fbc:replacement'])
    with pytest.raises(ValueError, match='must use repository@sha256'):
        asyncio.run(release.run())
    release.extract_fbc_nvr.assert_called_once_with(PULLSPEC)
    release.validate_fbc_related_images.assert_awaited_once_with([PULLSPEC])
    release.create_snapshot.assert_not_awaited()
    release.create_shipment_mr.assert_not_awaited()
    release._update_layered_product_shipment_mr.assert_not_awaited()


@pytest.mark.parametrize('unified', [False, True])
def test_local_outputs_and_unified_consumer_contract(tmp_path, unified):
    release = pipeline(tmp_path, unified_fbc=unified)
    asyncio.run(release.run())
    config = YAML.load(tmp_path / 'assembly.yml')
    definition = config['releases']['1.5.8']['assembly']
    assert definition['type'] == 'standard'
    assert definition['members']['images'] == [
        {
            'distgit_key': 'oadp-operator',
            'why': 'Pin this image build for the assembly',
            'metadata': {'is': {'nvr': PIN}},
        }
    ]
    assert definition['basis']['fbc_pullspecs'] == {'4.22': PULLSPEC}
    shipments = release.write_shipment_files_locally.await_args.args[0]
    assert shipments['image'].shipment.snapshot.nvrs == [PIN, BUNDLE]
    assert ('fbc01' in shipments) is not unified
    records = recorded_assembly_fbcs(config, '1.5.8', '4.22')
    assert records['oadp-operator']['nvr'] == FBC
    assert records['oadp-operator']['operand_nvrs'] == [PIN]
    release._update_layered_product_shipment_mr.assert_not_awaited()
    release.create_shipment_mr.assert_not_awaited()


@pytest.mark.parametrize('auto_version', [False, True])
def test_unified_records_honor_the_loaded_version_policy(tmp_path, auto_version):
    """Generate usable unified records when the group allows FBC NVRs to differ from the assembly."""
    release = pipeline(tmp_path, unified_fbc=True)
    version = '1.5.0' if auto_version else '1.5.7'
    nvr = FBC.replace('1.5.8', version)
    release.extract_fbc_nvr.return_value = nvr
    release._auto_build_version = auto_version
    release._load_ignore_patch_version_from_group_config.return_value = not auto_version
    asyncio.run(release.run())
    config = YAML.load(tmp_path / 'assembly.yml')
    records = recorded_assembly_fbcs(
        config, '1.5.8', '4.22', ignore_patch_version=not auto_version, skip_nvr_version_check=auto_version
    )
    assert records['oadp-operator']['nvr'] == nvr
    assert records['oadp-operator']['operand_nvrs'] == [PIN]


@pytest.mark.parametrize('operation', ['replace', 'remove'])
@pytest.mark.parametrize('unified', [False, True])
def test_is_replace_operator_does_not_leave_obsolete_builds_in_the_shipment(tmp_path, operation, unified):
    """Reconcile is! members through the pipeline without adding their old builds to the image shipment."""
    release = pipeline(tmp_path, unified_fbc=unified)
    key = 'oadp-operator' if operation == 'replace' else 'oadp-velero'
    old_nvr = f'{key}-container-1.5.8-0.p0'
    release._component_doozer_keys['oadp-velero-container'] = 'oadp-velero'
    release._releases_config = {
        'releases': {
            '1.5.8': {
                'assembly': {
                    'type': 'standard',
                    'members': {
                        'images': [
                            {
                                'distgit_key': key,
                                'why': 'Keep architecture restrictions',
                                'metadata': {'is!': {'nvr': old_nvr}, 'arches': ['x86_64']},
                            }
                        ]
                    },
                }
            }
        }
    }
    asyncio.run(release.run())
    shipment = release.write_shipment_files_locally.await_args.args[0]['image'].shipment
    assert shipment.snapshot.nvrs == [PIN, BUNDLE]
    members = {member['distgit_key']: member for member in release._assembly_definition['members']['images']}
    assert members[key]['metadata'] == (
        {'arches': ['x86_64'], 'is': {'nvr': PIN}} if operation == 'replace' else {'arches': ['x86_64']}
    )
    if unified:
        records = recorded_assembly_fbcs(YAML.load(tmp_path / 'assembly.yml'), '1.5.8', '4.22')
        assert records['oadp-operator']['operand_nvrs'] == [PIN]


@pytest.mark.parametrize(
    'data_path', ['git@github.com:my-team/build-data.git', 'https://github.com/my-team/build-data']
)
def test_assembly_lookup_normalizes_remote_build_data_and_preserves_gitref(tmp_path, data_path):
    """Read SSH and HTTPS build-data URLs from the same repository and requested revision."""
    release = ReleaseFromFbcPipeline(MagicMock(working_dir=tmp_path, dry_run=True, config={}), 'oadp-1.5', '1.5.8', [])
    with (
        patch.dict(os.environ, {'DOOZER_DATA_PATH': data_path, 'DOOZER_DATA_GITREF': 'release-policy'}),
        patch('pyartcd.pipelines.release_from_fbc.get_github_client_for_org') as client,
    ):
        repo = client.return_value.get_repo.return_value
        repo.get_contents.return_value.decoded_content = b'releases: {}\n'
        assert release._load_layered_product_shipment_mr() is None
    client.assert_called_once_with('my-team')
    client.return_value.get_repo.assert_called_once_with('my-team/build-data')
    repo.get_contents.assert_called_once_with('releases.yml', ref='release-policy')
    assert release._releases_config == {'releases': {}}


@pytest.mark.parametrize('test_mode,dry_run', [(False, False), (True, False), (False, True)])
def test_creation_persists_before_ready_unless_test_mode(tmp_path, test_mode, dry_run):
    release = pipeline(tmp_path, create_mr=True, test_mode=test_mode)
    release.dry_run = dry_run
    events = []
    release._update_layered_product_shipment_mr.side_effect = lambda *_: events.append('persist')
    release.set_shipment_mr_ready.side_effect = lambda: events.append('ready')
    asyncio.run(release.run())
    assert events == (['ready'] if test_mode else ['persist', 'ready'])


def test_reuse_updates_assembly_before_ready_and_failure_stops_ready(tmp_path):
    release = pipeline(tmp_path, create_mr=True)
    release._configured_shipment_mr_url = 'https://gitlab.example/art/data/-/merge_requests/123'
    release._load_layered_product_shipment_mr.return_value = release._configured_shipment_mr_url
    release._update_layered_product_shipment_mr.side_effect = RuntimeError('concurrent edit')
    with (
        patch(
            'pyartcd.pipelines.release_from_fbc.validate_shipment_mr_for_operation', new_callable=AsyncMock
        ) as validate,
        patch('pyartcd.pipelines.release_from_fbc.reconcile_shipment_mr', new_callable=AsyncMock),
    ):
        validate.return_value = (MagicMock(title='Shipment', description='Release'), MagicMock())
        with pytest.raises(RuntimeError, match='concurrent edit'):
            asyncio.run(release.run())
    release._update_layered_product_shipment_mr.assert_awaited_once_with(release._configured_shipment_mr_url)
    release.set_shipment_mr_ready.assert_not_awaited()
    release.create_shipment_mr.assert_not_awaited()


@pytest.mark.parametrize('force', [False, True])
def test_production_history_stops_assembly_and_shipment_mutation(tmp_path, force):
    release = pipeline(tmp_path, create_mr=True, force=force)
    release._load_layered_product_shipment_mr.return_value = 'https://gitlab.example/art/data/-/merge_requests/123'
    with patch(
        'pyartcd.pipelines.release_from_fbc.validate_shipment_mr_for_operation', new_callable=AsyncMock
    ) as validate:
        validate.side_effect = ShipmentMRProductionError('production was attempted')
        with pytest.raises(ShipmentMRProductionError):
            asyncio.run(release.run())
    assert not (tmp_path / 'assembly.yml').exists()
    release.create_snapshot.assert_not_awaited()
    release._update_layered_product_shipment_mr.assert_not_awaited()
    release.create_shipment_mr.assert_not_awaited()


def test_unified_rejects_ocp_optional_before_external_work():
    with pytest.raises(ValueError, match='only supported for layered-product'):
        ReleaseFromFbcPipeline(MagicMock(), 'openshift-4.22', '4.22.0', [], unified_fbc=True, ocp_optional=True)
    context = release_from_fbc.make_context(
        'release-from-fbc', ['--group', 'oadp-1.5', '--assembly', '1.5.8', '--unified-fbc', '--extra-image-nvrs', PIN]
    )
    assert context.params['unified_fbc'] is True


def test_ocp_optional_does_not_generate_or_persist_lp_assembly(tmp_path):
    release = pipeline(tmp_path, ocp_optional=True)
    release.group = 'openshift-4.22'
    release.assembly = '4.22.0'
    release._prepare_assembly = AsyncMock(side_effect=AssertionError('LP path invoked'))
    asyncio.run(release.run())
    assert not (tmp_path / 'assembly.yml').exists()
    release._prepare_assembly.assert_not_awaited()
    release._update_layered_product_shipment_mr.assert_not_awaited()


def test_inherited_images_are_included_in_shipment_and_records(tmp_path):
    release = pipeline(tmp_path, unified_fbc=True)
    inherited = 'oadp-velero-container-1.5.7-1.p0'
    release._component_doozer_keys['oadp-velero-container'] = 'oadp-velero'
    release._releases_config = {
        'releases': {
            '1.5.7': {
                'assembly': {
                    'members': {'images': [{'distgit_key': 'oadp-velero', 'metadata': {'is': {'nvr': inherited}}}]}
                }
            },
            '1.5.8': {'assembly': {'basis': {'assembly': '1.5.7'}}},
        }
    }
    asyncio.run(release.run())
    shipments = release.write_shipment_files_locally.await_args.args[0]
    assert inherited in shipments['image'].shipment.snapshot.nvrs
    assert release._assembly_definition['group']['fbc_builds']['4.22']['oadp-operator']['operand_nvrs'] == sorted(
        [PIN, inherited]
    )


def test_refreshed_catalog_is_the_recorded_source(tmp_path):
    release = pipeline(tmp_path, unified_fbc=True, refresh_fbcs=True)
    refreshed_nvr = FBC.replace('20261111120000', '20261111130000')
    refreshed_pullspec = PULLSPEC.replace('a' * 64, 'b' * 64)
    release._refresh_fbc_pullspecs = AsyncMock(return_value=[refreshed_pullspec])
    release.extract_fbc_nvr.side_effect = [FBC, refreshed_nvr]
    make_snapshot = release.create_snapshot.side_effect

    async def snapshot(nvrs):
        result = await make_snapshot(nvrs)
        if nvrs == [refreshed_nvr]:
            result.spec.components[0].containerImage = refreshed_pullspec
        return result

    release.create_snapshot.side_effect = snapshot
    asyncio.run(release.run())
    definition = release._assembly_definition
    assert definition['basis']['fbc_pullspecs']['4.22'] == refreshed_pullspec
    assert definition['group']['fbc_builds']['4.22']['oadp-operator']['nvr'] == refreshed_nvr


def multi_operator_pipeline(tmp_path, monkeypatch, targets=('4.21', '4.22'), **kwargs):
    """Exercise merging with real snapshots and assembly/shipment models, mocking build services."""
    release = pipeline(tmp_path, **kwargs)
    sources = {}
    for index, target in enumerate(targets):
        for offset, operator in enumerate(('oadp-operator', 'other-operator')):
            nvr = f'{operator}-fbc-1.5.8-20261202120000.ocp{target}'
            sources[nvr] = 'quay.io/test/fbc@sha256:' + format(index * 2 + offset + 1, '064x')
    release.fbc_pullspecs = list(sources.values())
    release.extract_fbc_nvr.side_effect = list(sources)
    other_pin = 'other-operator-container-1.5.8-1.p0'
    release._component_doozer_keys['other-operator-container'] = 'other-operator'
    release._group_components.add('other-operator-container')
    release.validate_fbc_related_images.return_value = [PIN, BUNDLE, other_pin]
    original_snapshot = release.create_snapshot.side_effect

    async def snapshot(nvrs):
        result = await original_snapshot(nvrs)
        if len(nvrs) == 1 and nvrs[0] in sources:
            result.spec.components[0].containerImage = sources[nvrs[0]]
        return result

    release.create_snapshot.side_effect = snapshot
    monkeypatch.setattr('pyartcd.pipelines.release_from_fbc.validated_fbc_record', AsyncMock())
    monkeypatch.setattr(
        'pyartcd.pipelines.release_from_fbc.resolve_fbc_merge_context',
        AsyncMock(return_value=FbcMergeContext('d' * 40, {'product': 'oadp', 'OCP_TARGET_VERSIONS': list(targets)})),
    )
    monkeypatch.setattr('pyartcd.pipelines.release_from_fbc.GitRepository.setup', AsyncMock())
    monkeypatch.setattr('pyartcd.pipelines.release_from_fbc.GitRepository.fetch_switch_branch', AsyncMock())
    builds = []

    def builder(runtime, **options):
        target = options['ocp_target_version']
        result = {
            'dry_run': False,
            'nvr': f'oadp-fbc-unified-{target}-20261202130000.ocp{target}',
            'application': 'oadp-fbc-unified',
            'component': f'oadp-fbc-unified-{target}'.replace('.', '-'),
            'pullspec': 'quay.io/test/merged@sha256:' + format(100 + len(builds), '064x'),
            'source_repo': 'https://github.com/example/art-fbc',
            'source_commit': 'c' * 40,
            'build_url': 'https://konflux.example/build',
            'provenance': {
                'product': 'oadp',
                'ocp_target_version': target,
                'inputs': [
                    {'nvr': nvr, 'pullspec': spec, 'group': release.group}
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
    return release, sources, builds, factory


@pytest.mark.parametrize('create_mr', [False, True])
@pytest.mark.parametrize('test_mode', [False, True])
def test_auto_merge_records_final_basis_and_original_inputs(tmp_path, monkeypatch, create_mr, test_mode):
    release, sources, builds, _ = multi_operator_pipeline(
        tmp_path, monkeypatch, create_mr=create_mr, test_mode=test_mode
    )
    asyncio.run(release.run())
    assert len(builds) == 2
    definition = YAML.load(tmp_path / 'assembly.yml')['releases']['1.5.8']['assembly']
    plain_definition = json.loads(json.dumps(definition))
    assert validate_releases('releases.yml', {'releases': {'1.5.8': {'assembly': plain_definition}}}) is None
    assert definition['basis']['fbc_pullspecs'] == {
        options['ocp_target_version']: result['pullspec'] for _, options, _, result in builds
    }
    records = definition['group']['fbc_builds']
    assert set(records) == {'4.21', '4.22'}
    assert {record['nvr']: record['pullspec'] for entries in records.values() for record in entries.values()} == sources
    for entries in records.values():
        for record in entries.values():
            assert record['operand_nvrs'] == sorted([PIN, 'other-operator-container-1.5.8-1.p0'])
    shipments = (
        release.create_shipment_mr.await_args.args[0]
        if create_mr
        else release.write_shipment_files_locally.await_args.args[0]
    )
    assert set(shipments) == {'image', 'fbc01', 'fbc02'}
    assert set(shipments['image'].shipment.snapshot.nvrs) == {PIN, BUNDLE, 'other-operator-container-1.5.8-1.p0'}
    for shipment, (_, options, _, result) in zip([shipments['fbc01'].shipment, shipments['fbc02'].shipment], builds):
        assert shipment.metadata.group == release.group
        assert shipment.metadata.assembly == release.assembly
        assert shipment.metadata.fbc
        assert not shipment.metadata.unified
        assert shipment.snapshot.nvrs == [result['nvr']]
        assert shipment.snapshot.spec.application == 'oadp-fbc-unified'
        assert shipment.snapshot.spec.components[0].containerImage == result['pullspec']
        assert shipment.snapshot.spec.components[0].source.git.revision == result['source_commit']
        assert shipment.environments.stage.releasePlan == 'stage'
        assert shipment.environments.prod.releasePlan == 'prod'
        assert shipment.data is None
        assert not options['create_mr']
        assert options['source_assembly'] == release.assembly
        assert options['data_gitref'] == 'd' * 40
    assert builds[0][0].working_dir != builds[1][0].working_dir


@pytest.mark.parametrize('bad_plan', [None, '', 'n/a', ' N/A ', 'skipped'])
@pytest.mark.parametrize('environment', ['stage', 'prod'])
def test_missing_unified_mapping_stops_before_refresh_or_build(tmp_path, monkeypatch, bad_plan, environment):
    from pyartcd.lp_shipment import resolve_shipment_release_plans

    release, _, _, factory = multi_operator_pipeline(tmp_path, monkeypatch, create_mr=True, refresh_fbcs=True)
    release._refresh_fbc_pullspecs = AsyncMock()
    repo_dir = release.shipment_data_repo._directory
    repo_dir.mkdir()
    environments = {env: {'releasePlan': f'oadp-fbc-{env}-unified'} for env in ('stage', 'prod')}
    if bad_plan is None:
        environments.pop(environment)
    else:
        environments[environment]['releasePlan'] = bad_plan
    YAML.dump({'applications': {'oadp-fbc-unified': {'environments': environments}}}, repo_dir / 'config.yaml')
    monkeypatch.setattr('pyartcd.release_fbc.resolve_shipment_release_plans', resolve_shipment_release_plans)
    with pytest.raises(ValueError, match='oadp-fbc-unified'):
        asyncio.run(release.run())
    factory.assert_not_called()
    release._refresh_fbc_pullspecs.assert_not_awaited()
    release.create_snapshot.assert_not_awaited()
    release.create_shipment_mr.assert_not_awaited()
    release._update_layered_product_shipment_mr.assert_not_awaited()
    assert not (tmp_path / 'assembly.yml').exists()


def test_merge_failure_never_publishes_partial_shipments_or_assembly(tmp_path, monkeypatch):
    release, _, builds, factory = multi_operator_pipeline(tmp_path, monkeypatch, create_mr=True)
    original_builder = factory.side_effect

    def builder(runtime, **options):
        worker = original_builder(runtime, **options)
        if len(builds) == 2:
            worker.run.side_effect = RuntimeError('second target failed')
        return worker

    factory.side_effect = builder
    with pytest.raises(RuntimeError, match='second target failed'):
        asyncio.run(release.run())
    release.create_shipment_mr.assert_not_awaited()
    release._update_layered_product_shipment_mr.assert_not_awaited()
    assert not (tmp_path / 'assembly.yml').exists()


def test_merge_dry_run_does_not_invent_catalog_digests(tmp_path, monkeypatch):
    release, _, builds, _ = multi_operator_pipeline(tmp_path, monkeypatch, create_mr=True)
    release.dry_run = release.runtime.dry_run = True
    asyncio.run(release.run())
    assert len(builds) == 2
    assert all(runtime.dry_run for runtime, _, _, _ in builds)
    assert not (tmp_path / 'assembly.yml').exists()
    release.create_shipment_mr.assert_not_awaited()
    release._update_layered_product_shipment_mr.assert_not_awaited()


def test_explicit_record_only_mode_does_not_merge(tmp_path, monkeypatch):
    release, sources, builds, factory = multi_operator_pipeline(tmp_path, monkeypatch, unified_fbc=True)
    asyncio.run(release.run())
    factory.assert_not_called()
    assert not builds
    shipments = release.write_shipment_files_locally.await_args.args[0]
    assert set(shipments) == {'image'}
    definition = YAML.load(tmp_path / 'assembly.yml')['releases']['1.5.8']['assembly']
    assert all(isinstance(specs, list) and len(specs) == 2 for specs in definition['basis']['fbc_pullspecs'].values())
    assert {
        record['nvr'] for records in definition['group']['fbc_builds'].values() for record in records.values()
    } == set(sources)


@pytest.mark.parametrize(
    'field', ['application', 'component', 'pullspec', 'source_commit', 'nvr', 'build_url', 'provenance']
)
def test_malformed_merge_result_never_reaches_shipment(tmp_path, monkeypatch, field):
    release, _, _, factory = multi_operator_pipeline(tmp_path, monkeypatch, targets=('4.22',), create_mr=True)
    original_builder = factory.side_effect

    def builder(runtime, **options):
        worker = original_builder(runtime, **options)
        worker.run.return_value.pop(field)
        return worker

    factory.side_effect = builder
    with pytest.raises(ValueError):
        asyncio.run(release.run())
    release.create_shipment_mr.assert_not_awaited()
    assert not (tmp_path / 'assembly.yml').exists()


def test_auto_merge_uses_refreshed_sources_after_mapping_check(tmp_path, monkeypatch):
    release, sources, builds, _ = multi_operator_pipeline(tmp_path, monkeypatch, refresh_fbcs=True, create_mr=True)
    original_nvrs = list(sources)
    refreshed = {
        nvr.replace('20261202120000', '20261202123000'): 'quay.io/test/refreshed@sha256:' + format(index + 100, '064x')
        for index, (nvr, _) in enumerate(sources.items())
    }
    release.extract_fbc_nvr.side_effect = original_nvrs + list(refreshed)

    async def refresh(nvrs, mr):
        assert nvrs == original_nvrs
        assert release._unified_release_plans == ('stage', 'prod')
        sources.clear()
        sources.update(refreshed)
        return list(refreshed.values())

    release._refresh_fbc_pullspecs = AsyncMock(side_effect=refresh)
    asyncio.run(release.run())
    assert {spec for _, options, _, _ in builds for spec in options['fbc_builds']} == set(refreshed.values())
    records = release._assembly_definition['group']['fbc_builds']
    assert {
        record['nvr']: record['pullspec'] for entries in records.values() for record in entries.values()
    } == refreshed


def test_source_group_failure_happens_before_refresh_or_merge(tmp_path, monkeypatch):
    release, _, _, factory = multi_operator_pipeline(tmp_path, monkeypatch, create_mr=True, refresh_fbcs=True)
    release._refresh_fbc_pullspecs = AsyncMock()
    monkeypatch.setattr(
        'pyartcd.pipelines.release_from_fbc.validated_fbc_record',
        AsyncMock(side_effect=ValueError('FBC belongs to another group')),
    )
    with pytest.raises(ValueError, match='another group'):
        asyncio.run(release.run())
    release._refresh_fbc_pullspecs.assert_not_awaited()
    factory.assert_not_called()


def test_single_operator_target_stays_individual_alongside_merged_target(tmp_path, monkeypatch):
    release, sources, builds, _ = multi_operator_pipeline(tmp_path, monkeypatch)
    omitted = next(nvr for nvr in sources if nvr.startswith('other-') and nvr.endswith('ocp4.21'))
    sources.pop(omitted)
    release.extract_fbc_nvr.side_effect = list(sources)
    release.fbc_pullspecs = list(sources.values())
    asyncio.run(release.run())
    assert len(builds) == 1
    basis = release._assembly_definition['basis']['fbc_pullspecs']
    assert basis['4.21'] == next(spec for nvr, spec in sources.items() if nvr.endswith('ocp4.21'))
    assert basis['4.22'] == builds[0][3]['pullspec']
    assert set(release._assembly_definition['group']['fbc_builds']['4.21']) == {'oadp-operator'}


def test_record_only_still_rejects_incomplete_operator_sets(tmp_path, monkeypatch):
    release, sources, _, factory = multi_operator_pipeline(tmp_path, monkeypatch, unified_fbc=True)
    sources.pop(next(nvr for nvr in sources if nvr.startswith('other-') and nvr.endswith('ocp4.21')))
    release.extract_fbc_nvr.side_effect = list(sources)
    release.fbc_pullspecs = list(sources.values())
    with pytest.raises(ValueError, match='different operator sets'):
        asyncio.run(release.run())
    factory.assert_not_called()


@pytest.mark.parametrize('refresh', [False, True])
def test_rerun_accepts_merged_basis_and_recovers_operator_inputs(tmp_path, monkeypatch, refresh):
    release, sources, builds, _ = multi_operator_pipeline(
        tmp_path, monkeypatch, targets=('4.22',), create_mr=True, refresh_fbcs=refresh
    )
    merged_nvr = 'oadp-fbc-unified-4.22-20261201120000.ocp4.22'
    merged_spec = 'quay.io/test/previous-merge@sha256:' + 'f' * 64
    release.fbc_pullspecs = [merged_spec]
    release.extract_fbc_nvr.side_effect = [merged_nvr] + (list(sources) if refresh else [])
    record = SimpleNamespace(rebase_repo_url='https://github.com/example/art-fbc', rebase_commitish='e' * 40)
    monkeypatch.setattr('pyartcd.release_fbc.validated_fbc_record', AsyncMock(return_value=record))
    provenance = {
        'product': 'oadp',
        'ocp_target_version': '4.22',
        'inputs': [{'nvr': nvr, 'pullspec': spec, 'group': release.group} for nvr, spec in sources.items()],
    }
    repo = MagicMock()
    repo.get_contents.return_value.decoded_content = json.dumps(provenance).encode()
    client = MagicMock()
    client.get_repo.return_value = repo
    monkeypatch.setattr('pyartcd.release_fbc.get_github_client_for_org', lambda _: client)
    release._refresh_fbc_pullspecs = AsyncMock(return_value=list(sources.values()))
    asyncio.run(release.run())
    release.validate_fbc_related_images.assert_any_await(list(sources.values()))
    assert release._assembly_definition['basis']['fbc_pullspecs']['4.22'] == builds[0][3]['pullspec']
    assert set(release._assembly_definition['group']['fbc_builds']['4.22']) == {'oadp-operator', 'other-operator'}
    if refresh:
        release._refresh_fbc_pullspecs.assert_awaited_once_with(list(sources), None)


def test_unsupported_target_rejected_before_any_build(tmp_path, monkeypatch):
    release, _, _, factory = multi_operator_pipeline(tmp_path, monkeypatch, create_mr=True, refresh_fbcs=True)
    monkeypatch.setattr(
        'pyartcd.pipelines.release_from_fbc.resolve_fbc_merge_context',
        AsyncMock(return_value=FbcMergeContext('d' * 40, {'product': 'oadp', 'OCP_TARGET_VERSIONS': ['4.21']})),
    )
    release._refresh_fbc_pullspecs = AsyncMock()
    with pytest.raises(ValueError, match='4.22'):
        asyncio.run(release.run())
    release._refresh_fbc_pullspecs.assert_not_awaited()
    factory.assert_not_called()


def test_external_extras_are_not_invented_assembly_members(tmp_path):
    external = 'postgresql-container-16.0-1.p0'
    release = pipeline(tmp_path, extra_image_nvrs=[external])
    asyncio.run(release.run())
    assert external in release.write_shipment_files_locally.await_args.args[0]['image'].shipment.snapshot.nvrs
    assert len(release._assembly_definition['members']['images']) == 1


@pytest.mark.parametrize('dry_run', [False, True])
def test_actual_persistence_honors_dry_run_and_passes_complete_definition(tmp_path, dry_run):
    release = pipeline(tmp_path)
    release.dry_run = dry_run
    with (
        patch('pyartcd.pipelines.release_from_fbc.persist_direct_assembly', new_callable=AsyncMock) as persist,
        patch('pyartcd.pipelines.release_from_fbc.GitRepository') as repo,
    ):
        repo.return_value.setup = AsyncMock()
        asyncio.run(ReleaseFromFbcPipeline._update_layered_product_shipment_mr(release, 'new-mr'))
    if dry_run:
        persist.assert_not_awaited()
        repo.assert_not_called()
    else:
        persist.assert_awaited_once_with(
            repo.return_value,
            release.group,
            release.assembly,
            release._assembly_definition,
            release._releases_config,
            'new-mr',
            repo_url=repo.return_value.setup.await_args.args[0],
        )
