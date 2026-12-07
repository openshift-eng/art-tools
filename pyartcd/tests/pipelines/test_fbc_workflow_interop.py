"""Run real producers, catalog merging, shipment generation, and release validation together.

Only registry/Git/DB/cluster services are substituted. Producer YAML is published
as immutable fake Git revisions and consumed without rewriting its FBC records.
"""

import asyncio
import hashlib
import json
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from artcommonlib.assembly import assembly_basis, assembly_group_config
from artcommonlib.konflux.konflux_build_record import (
    KonfluxBuildRecord,
    KonfluxBundleBuildRecord,
    KonfluxFbcBuildRecord,
)
from artcommonlib.model import Model
from doozerlib.backend.konflux_fbc_merge import LayeredFbcMerger
from elliottlib.shipment_model import ShipmentConfig, Snapshot, SnapshotSpec
from elliottlib.unified_shipment import catalog_target, validate_unified_release
from pyartcd.fbc_build import FbcBuildResult
from pyartcd.pipelines.merge_layered_fbc import MergeLayeredFbcPipeline
from pyartcd.pipelines.prepare_release_lp import PrepareReleaseLPPipeline
from pyartcd.pipelines.release_from_fbc import ReleaseFromFbcPipeline
from pyartcd.release_fbc import FbcMergeContext
from yaml import safe_dump, safe_load

from pyartcd import constants


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


class Services:
    def __init__(self, tmp_path, monkeypatch):
        self.root = tmp_path
        self.records, self.info, self.blobs, self.documents, self.snapshots = {}, {}, {}, {}, {}
        self.refs, self.groups_by_revision, self.provenances = {}, {}, {}
        self.builds, self.producer_count = [], 0
        self.omit_product = False
        self.targets = ['4.21', '4.22']
        for version, operators in [('3.18.5', ['quay-operator', 'security-operator']), ('3.17.9', ['quay-operator'])]:
            group = 'quay-' + '.'.join(version.split('.')[:2])
            pins = []
            for operator in operators:
                pin = f'{operator}-container-{version}-1.p2'
                bundle = f'{operator}-bundle-container-{version}-1.p2'
                pins.append(pin)
                channel, csv = 'stable-' + '.'.join(version.split('.')[:2]), f'{operator}.v{version}'
                self.add(KonfluxBuildRecord(nvr=pin, group=group), {})
                bundle_record = KonfluxBundleBuildRecord(nvr=bundle, group=group, operator_nvr=pin, operand_nvrs=[pin])
                bundle_spec = self.add(
                    bundle_record,
                    {
                        'operators.operatorframework.io.bundle.package.v1': operator,
                        'operators.operatorframework.io.bundle.channels.v1': channel,
                    },
                )
                blob = {'schema': 'olm.bundle', 'name': csv, 'package': operator, 'image': bundle_spec}
                self.blobs[bundle_spec] = [blob]
                for target in self.targets:
                    nvr = f'{operator}-fbc-{version}-1.ocp{target}'
                    record = KonfluxFbcBuildRecord(
                        nvr=nvr,
                        group=group,
                        name=operator + '-fbc',
                        assembly=version,
                        bundle_nvrs=[bundle],
                        rebase_repo_url='https://github.com/example/art-fbc',
                        rebase_commitish='a' * 40,
                    )
                    spec = self.add(record, {'com.redhat.art.nvr': nvr, '__doozer_key': operator})
                    self.blobs[spec] = [
                        {'schema': 'olm.package', 'name': operator, 'defaultChannel': channel},
                        {'schema': 'olm.channel', 'package': operator, 'name': channel, 'entries': [{'name': csv}]},
                        blob,
                    ]
            self.documents[group] = {
                'releases': {
                    version: {
                        'assembly': {
                            'type': 'standard',
                            'group': {'OCP_TARGET_VERSIONS!': self.targets},
                            'members': {
                                'images': [
                                    {
                                        'distgit_key': pin.split('-container-')[0],
                                        'why': 'Release pin',
                                        'metadata': {'is': {'nvr': pin}},
                                    }
                                    for pin in pins
                                ]
                            },
                        }
                    }
                }
            }
            self.publish(group, self.documents[group])

        services = self

        class Database:
            def bind(self, table):
                self.table = table

            async def get_build_records_by_nvrs(self, nvrs, **kwargs):
                found = [services.records[nvr] for nvr in nvrs]
                group = kwargs.get('group') or (kwargs.get('where') or {}).get('group')
                assert not group or all(record.group == group for record in found)
                return found

            async def search_builds_by_fields(self, where, **kwargs):
                record = services.records.get(where['nvr'])
                if record:
                    yield record

        for module in [
            'pyartcd.release_fbc',
            'pyartcd.pipelines.prepare_release_lp',
            'pyartcd.pipelines.merge_layered_fbc',
            'doozerlib.backend.konflux_fbc_merge',
        ]:
            monkeypatch.setattr(module + '.KonfluxDb', Database)
        monkeypatch.setattr('doozerlib.backend.konflux_fbc.KonfluxClient.from_kubeconfig', MagicMock())
        monkeypatch.setattr(
            'doozerlib.backend.konflux_fbc_merge.get_target_fbc_arches', AsyncMock(return_value=['x86_64'])
        )
        monkeypatch.setattr('pyartcd.release_fbc.oc_image_info_for_arch_async', self.image_info)
        monkeypatch.setattr('pyartcd.pipelines.merge_layered_fbc.oc_image_info_for_arch_async', self.image_info)
        monkeypatch.setattr('doozerlib.backend.konflux_fbc_merge.util.oc_image_info_for_arch_async', self.image_info)
        monkeypatch.setattr('doozerlib.backend.konflux_fbc_merge.opm.render', self.render)
        monkeypatch.setattr('doozerlib.backend.konflux_fbc_merge.opm.render_packages', AsyncMock(return_value=[]))
        for module in ['pyartcd.pipelines.merge_layered_fbc', 'doozerlib.backend.konflux_fbc_merge']:
            monkeypatch.setattr(module + '.validate_git_group_name', lambda _: None)
        monkeypatch.setattr('pyartcd.pipelines.merge_layered_fbc.load_group_config', self.group_config)
        monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.load_group_config', self.group_config)
        monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.resolve_fbc_merge_context', self.context)
        monkeypatch.setattr('pyartcd.pipelines.release_from_fbc.resolve_fbc_merge_context', self.context)
        monkeypatch.setattr('pyartcd.release_fbc.resolve_shipment_release_plans', lambda *_: ('stage', 'prod'))
        monkeypatch.setattr('pyartcd.release_fbc.GitRepository.setup', AsyncMock())
        monkeypatch.setattr('pyartcd.release_fbc.GitRepository.fetch_switch_branch', AsyncMock())
        monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.build_fbc_catalogs', self.source_builds)
        monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.validate_fbc_related_images', AsyncMock())
        monkeypatch.setattr('pyartcd.pipelines.merge_layered_fbc.exectools.cmd_assert_async', self.command)

        async def locked(coro, *args, **kwargs):
            return await coro

        monkeypatch.setattr('pyartcd.locks.run_with_lock', locked)

        def build_data_file(path, ref):
            data = self.base_config(self.groups_by_revision[ref]) if path == 'group.yml' else self.snapshots[ref]
            return SimpleNamespace(decoded_content=json.dumps(data).encode())

        build_repo = SimpleNamespace(
            html_url='https://github.com/example/ocp-build-data',
            get_branch=lambda group: SimpleNamespace(commit=SimpleNamespace(sha=self.refs[group])),
            get_contents=build_data_file,
        )
        fbc_repo = SimpleNamespace(
            get_contents=lambda path, ref: SimpleNamespace(decoded_content=json.dumps(self.provenances[ref]).encode())
        )
        client = SimpleNamespace(get_repo=lambda name: fbc_repo if name.endswith('/art-fbc') else build_repo)
        for module in [
            'pyartcd.pipelines.merge_layered_fbc',
            'pyartcd.release_fbc',
            'elliottlib.unified_shipment',
            'artcommonlib.github_auth',
        ]:
            monkeypatch.setattr(module + '.get_github_client_for_org', lambda _: client)
        monkeypatch.setattr('elliottlib.unified_shipment.oc_image_info_for_arch_async', self.image_info)
        monkeypatch.setattr(
            'doozerlib.backend.konflux_fbc_merge.GitData',
            lambda **kw: SimpleNamespace(commit_hash=kw.get('commitish'), clone_dir=kw['clone_dir']),
        )
        monkeypatch.setattr(
            'doozerlib.backend.konflux_fbc_merge.BuildDataLoader',
            lambda **kw: SimpleNamespace(
                load_group_config=lambda assembly, **_: self.config(
                    self.groups_by_revision[kw['commitish']], assembly, kw['commitish']
                )
            ),
        )

    def add(self, record, labels):
        spec = record.image_pullspec or 'quay.io/test/image@sha256:' + digest(record.nvr)
        record.image_pullspec = spec
        self.records[record.nvr] = record
        self.info[spec] = {'listDigest': spec.split('@')[1], 'config': {'config': {'Labels': labels}}}
        return spec

    def publish(self, group, document):
        document = deepcopy(document)
        version = next(iter(document['releases']))
        document['releases'][version]['assembly'].setdefault('group', {}).setdefault('shipment', {})['mr'] = (
            f'https://gitlab.example/art/shipments/-/merge_requests/{318 if "3.18" in group else 317}'
        )
        revision = digest(json.dumps(document, sort_keys=True))[:40]
        self.refs[group] = revision
        self.groups_by_revision[revision] = group
        self.snapshots[revision] = self.documents[group] = document

    def base_config(self, group):
        return {
            **({} if self.omit_product else {'product': 'quay'}),
            'OCP_TARGET_VERSIONS': self.targets if group.endswith('3.17') else ['4.21'],
            'konflux': {'build_attempts': 1},
            'arches': ['x86_64'],
        }

    def config(self, group, assembly, revision=None):
        document = self.snapshots[revision] if revision else self.documents[group]
        return assembly_group_config(Model(document), assembly, Model(self.base_config(group))).primitive()

    def shipment_services(self, monkeypatch, work):
        """Substitute GitLab, Git transport, and Kubernetes reads, keeping shipment logic real."""
        monkeypatch.setenv('GITLAB_TOKEN', 'test-token')
        self.allowed_packages = ['quay-operator', 'security-operator']
        self.kube_reads = []

        async def get(version, kind, name, namespace=None):
            self.kube_reads.append((kind, name, namespace))
            if kind == 'Application':
                data = {}
            elif kind == 'Component':
                data = {'spec': {'application': 'quay-fbc-unified'}}
            elif kind == 'ReleasePlan':
                data = {
                    'metadata': {
                        'namespace': 'art-quay-tenant',
                        'labels': {'release.appstudio.openshift.io/releasePlanAdmission': name + '-admission'},
                    },
                    'spec': {'target': 'managed', 'application': 'quay-fbc-unified'},
                }
            else:
                assert kind == 'ReleasePlanAdmission'
                data = {
                    'spec': {
                        'applications': ['quay-fbc-unified'],
                        'origin': 'art-quay-tenant',
                        'data': {'fbc': {'allowedPackages': self.allowed_packages}},
                    }
                }
            return SimpleNamespace(to_dict=lambda: data)

        monkeypatch.setattr(
            'doozerlib.backend.konflux_fbc.KonfluxClient.from_kubeconfig',
            MagicMock(return_value=SimpleNamespace(_get=get, default_namespace='art-quay-tenant')),
        )
        directory = work / 'shipment-data'
        directory.mkdir(parents=True)
        (directory / 'config.yaml').write_text(
            safe_dump(
                {
                    'applications': {
                        'quay-fbc-unified': {
                            'environments': {
                                'stage': {'releasePlan': 'quay-fbc-stage-unified'},
                                'prod': {'releasePlan': 'quay-fbc-prod-unified'},
                            }
                        }
                    }
                }
            )
        )
        repo = SimpleNamespace(
            _directory=directory,
            setup=AsyncMock(),
            fetch_switch_branch=AsyncMock(),
            create_branch=AsyncMock(),
            commit_push=AsyncMock(),
        )
        monkeypatch.setattr('pyartcd.unified_shipment.GitRepository', lambda *_: repo)
        project = MagicMock(id=99, path_with_namespace='art/shipments')
        project.pipelines.list.return_value = []
        project.mergerequests.create.return_value = SimpleNamespace(
            web_url='https://gitlab.example/art/shipments/-/merge_requests/999'
        )
        gitlab = MagicMock()
        gitlab.get_project.return_value = project
        gitlab.list_merge_requests.return_value = []
        monkeypatch.setattr('pyartcd.unified_shipment.GitLabClient.from_url', lambda *a, **kw: gitlab)
        return repo, project

    async def group_config(self, group, assembly, env=None, doozer_data_path=None, doozer_data_gitref=None):
        return self.config(group, assembly, doozer_data_gitref)

    async def context(self, runtime, group, assembly, data_path, data_gitref=None):
        revision = self.refs[group]
        context = FbcMergeContext(revision, self.config(group, assembly, revision))
        advanced = deepcopy(self.documents[group])
        # Move the branch without changing effective pins. A worker that drops
        # the selected SHA must no longer silently land on the same revision.
        image = advanced['releases'][assembly]['assembly']['members']['images'][0]
        image['why'] = image.get('why', '') + ' branch advanced'
        self.publish(group, advanced)
        assert self.refs[group] != revision
        return context

    async def image_info(self, spec, **kwargs):
        return deepcopy(self.info.get(spec, {'digest': 'sha256:' + digest(spec)}))

    async def render(self, spec, **kwargs):
        return deepcopy(self.blobs[spec])

    async def source_builds(self, group, operator_nvrs_by_target, **kwargs):
        return [
            FbcBuildResult(
                target,
                tuple(operators),
                tuple(
                    r.nvr
                    for r in self.records.values()
                    if isinstance(r, KonfluxFbcBuildRecord)
                    and r.group == group
                    and r.nvr.endswith('.ocp' + target)
                    and r.name.endswith('-fbc')
                ),
                tuple(
                    r.image_pullspec
                    for r in self.records.values()
                    if isinstance(r, KonfluxFbcBuildRecord)
                    and r.group == group
                    and r.nvr.endswith('.ocp' + target)
                    and r.name.endswith('-fbc')
                ),
            )
            for target, operators in operator_nvrs_by_target.items()
        ]

    async def command(self, cmd, **kwargs):
        assert cmd[0] == 'doozer'

        def option(name):
            return next((arg.split('=', 1)[1] for arg in cmd if arg.startswith(name + '=')), None)

        group_ref, assembly, target = option('--group'), option('--assembly'), option('--major-minor')
        group, _, revision = group_ref.partition('@')
        revision = revision or self.refs[group]
        runtime = SimpleNamespace(
            product='quay',
            group=group,
            assembly=assembly,
            group_commitish=revision,
            gitdata=SimpleNamespace(commit_hash=revision),
            working_dir=option('--working-dir'),
            data_path=constants.OCP_BUILD_DATA_URL,
            group_config=Model(self.config(group, assembly, revision)),
        )
        merger = LayeredFbcMerger(
            runtime=runtime,
            target_version=target,
            registry_auth=None,
            konflux_namespace='test-tenant',
            konflux_kubeconfig=None,
            dry_run=True,
        )
        builds = tuple(cmd[i + 1] for i, arg in enumerate(cmd) if arg == '--fbc-build')
        assembly_file = cmd[cmd.index('--assembly-inputs-file') + 1] if '--assembly-inputs-file' in cmd else None
        context_file = cmd[cmd.index('--source-contexts-file') + 1] if '--source-contexts-file' in cmd else None
        if not assembly_file and not context_file and assembly != 'stream':
            assert '@' in group_ref and revision != self.refs[group]
        await merger.prepare(
            builds,
            assembly_inputs=json.loads(Path(assembly_file).read_text()) if assembly_file else None,
            source_contexts=json.loads(Path(context_file).read_text()) if context_file else None,
        )
        number = len(self.builds) + 1
        nvr, commit = f'quay-fbc-unified-{target}-{number}.ocp{target}', digest(str(number))[:40]
        record = KonfluxFbcBuildRecord(
            nvr=nvr,
            name='quay-fbc-unified',
            group=group,
            assembly=assembly,
            bundle_nvrs=merger._get_bundle_nvrs(),
            rebase_repo_url='https://github.com/example/art-fbc',
            rebase_commitish=commit,
        )
        spec = self.add(record, {'com.redhat.art.nvr': nvr, 'org.opencontainers.image.revision': commit})
        self.blobs[spec], self.provenances[commit] = deepcopy(merger.catalog), deepcopy(merger.provenance)
        result = {
            'nvr': nvr,
            'application': 'quay-fbc-unified',
            'component': 'quay-fbc-unified-' + target.replace('.', '-'),
            'pullspec': spec,
            'source_repo': record.rebase_repo_url,
            'source_commit': commit,
            'build_url': 'https://konflux.example/build',
            'provenance': merger.provenance,
        }
        self.builds.append(result)
        Path(option('--output-file')).write_text(json.dumps(result))

    async def produce(self, kind, group, *, rerun=False):
        version = next(iter(self.documents[group]['releases']))
        pins = [r.nvr for r in self.records.values() if type(r) is KonfluxBuildRecord and r.group == group]
        bundles = [r.nvr for r in self.records.values() if isinstance(r, KonfluxBundleBuildRecord) and r.group == group]
        leaves = [
            r
            for r in self.records.values()
            if isinstance(r, KonfluxFbcBuildRecord) and r.group == group and r.name.endswith('-fbc')
        ]
        self.producer_count += 1
        work = self.root / f'{kind}-{group}-{self.producer_count}'
        work.mkdir()
        runtime = MagicMock(working_dir=work, dry_run=False, config={})
        if kind == 'release':
            specs = (
                list(assembly_basis(Model(self.documents[group]), version).fbc_pullspecs.primitive().values())
                if rerun
                else [r.image_pullspec for r in leaves]
            )
            pipeline = ReleaseFromFbcPipeline(runtime, group, version, specs)
            pipeline.check_env_vars = pipeline.setup_working_dir = MagicMock()
            pipeline._load_ignore_patch_version_from_group_config = AsyncMock(return_value=False)
            pipeline.extract_fbc_nvr = lambda spec: next(
                r.nvr for r in self.records.values() if r.image_pullspec == spec
            )
            pipeline.validate_fbc_related_images = AsyncMock(return_value=pins + bundles)
            pipeline._component_doozer_keys = {pin.split('-3.')[0]: pin.split('-container-')[0] for pin in pins}
            pipeline._group_components = {pin.split('-3.')[0] for pin in pins + bundles}
            pipeline._load_component_doozer_keys = AsyncMock(return_value=pipeline._component_doozer_keys)
            pipeline.write_shipment_files_locally = AsyncMock()
        else:
            pipeline = PrepareReleaseLPPipeline(runtime, group, version)
            pipeline._check_env_vars = pipeline._setup_working_dir = MagicMock()
            pipeline._load_assembly = AsyncMock(return_value=deepcopy(self.documents[group]['releases'][version]))
            pipeline._trigger_bundle_build = AsyncMock(return_value=(bundles, pins))
            pipeline._write_shipment_file = AsyncMock()
        pipeline._releases_config = deepcopy(self.documents[group])
        pipeline._load_product_from_group_config = AsyncMock(return_value='quay')
        pipeline._load_release_notes_template = MagicMock(return_value=None)

        async def snapshot(nvrs):
            records = [self.records[nvr] for nvr in nvrs]
            app = (
                'fbc-' + group.replace('.', '-')
                if records and isinstance(records[0], KonfluxFbcBuildRecord)
                else group.replace('.', '-')
            )
            result = Snapshot(
                nvrs=nvrs,
                spec=SnapshotSpec(
                    application=app,
                    components=[
                        {
                            'name': record.name or 'image',
                            'containerImage': record.image_pullspec,
                            'source': {'git': {'url': 'https://github.com/example/art-fbc', 'revision': 'a' * 40}},
                        }
                        for record in records
                    ],
                ),
            )
            return result if kind == 'release' else [result]

        if kind == 'release':
            pipeline.create_snapshot = snapshot
        else:
            pipeline._create_snapshot = snapshot
        await pipeline.run()
        document = deepcopy(self.documents[group])
        document['releases'].update(safe_load((work / 'assembly.yml').read_text())['releases'])
        self.publish(group, document)
        return deepcopy(self.documents[group])


@pytest.fixture
def services(tmp_path, monkeypatch):
    return Services(tmp_path, monkeypatch)


@pytest.mark.parametrize(
    'producers', [('release', 'release'), ('prepare', 'prepare'), ('release', 'prepare'), ('prepare', 'release')]
)
def test_producer_yaml_hands_original_operators_to_multi_stream_unified(services, monkeypatch, producers):
    async def run():
        for group, kind in zip(['quay-3.18', 'quay-3.17'], producers):
            await services.produce(kind, group)
        original = deepcopy(services.documents)
        for group, document in original.items():
            version = next(iter(document['releases']))
            effective = services.config(group, version)
            for target, spec in assembly_basis(Model(document), version).fbc_pullspecs.primitive().items():
                catalog = next(record for record in services.records.values() if record.image_pullspec == spec)
                assert catalog.name == ('quay-fbc-unified' if group.endswith('3.18') else 'quay-operator-fbc')
                assert len(effective['fbc_builds'][target]) == (2 if group.endswith('3.18') else 1)
        for rerun in (False, True):
            if rerun:
                for group, kind in zip(['quay-3.18', 'quay-3.17'], producers):
                    await services.produce(kind, group, rerun=True)
                    version = next(iter(services.documents[group]['releases']))
                    assert (
                        services.config(group, version)['fbc_builds']
                        == assembly_group_config(Model(original[group]), version, Model({})).fbc_builds.primitive()
                    )
            work = services.root / ('consumer-rerun' if rerun else 'consumer')
            repo, project = services.shipment_services(monkeypatch, work)
            consumer = MergeLayeredFbcPipeline(
                MagicMock(working_dir=work, dry_run=False, config={}),
                product='quay',
                assemblies=('3.18.5', '3.17.9'),
                create_mr=True,
            )
            result = await consumer.run()
            assert result['failed_targets'] == []
            assert result['shipment_mr'].endswith('/999')
            files = sorted((repo._directory / 'shipment').rglob('*.yaml'))
            assert len(files) == 2
            assert project.mergerequests.create.call_count == 1
            repo.commit_push.assert_awaited_once()
            assert {name for kind, name, _ in services.kube_reads if kind == 'ReleasePlan'} == {
                'quay-fbc-stage-unified',
                'quay-fbc-prod-unified',
            }
            for path in files:
                shipment = ShipmentConfig.model_validate(safe_load(path.read_text())).shipment
                target = catalog_target(shipment)
                outcome = result['results'][target]
                # Read the generated YAML through the actual release validator,
                # including pinned/current assembly and image-label checks.
                provenance = await validate_unified_release(shipment, 'stage')
                assert provenance == outcome['provenance']
                assert {a.group for a in shipment.unified.assemblies} == {'quay-3.18', 'quay-3.17'}
                assert all(a.revision == services.refs[a.group] for a in shipment.unified.assemblies)
                assert shipment.snapshot.spec.components[0].containerImage == outcome['pullspec']
                assert {
                    blob['name'] for blob in services.blobs[outcome['pullspec']] if blob['schema'] == 'olm.bundle'
                } == {'quay-operator.v3.18.5', 'security-operator.v3.18.5', 'quay-operator.v3.17.9'}
                assert len(outcome['provenance']['inputs']) == 3
                assert len(outcome['provenance']['operators']) == 2
                assert set(outcome['provenance']['image_digests']) == {'quay-3.18', 'quay-3.17'}
                assert all(
                    not source['nvr'].startswith('quay-fbc-unified') for source in outcome['provenance']['inputs']
                )

    asyncio.run(run())


def test_inferred_product_survives_complete_producer_to_shipment_handoff(services, monkeypatch):
    services.omit_product = True
    test_producer_yaml_hands_original_operators_to_multi_stream_unified(services, monkeypatch, ('prepare', 'release'))


@pytest.mark.parametrize('plain_first', [False, True])
@pytest.mark.parametrize('producers', [('prepare', 'release'), ('release', 'prepare')])
def test_inherited_overrides_survive_complete_shipment_handoff_and_reruns(
    services, monkeypatch, plain_first, producers
):
    for group, document in list(services.documents.items()):
        document = deepcopy(document)
        version = next(iter(document['releases']))
        definition = document['releases'][version]['assembly']
        definition['basis'] = {'assembly': 'parent'}
        group_config = definition['group']
        for suffix in ('', '!') if plain_first else ('!', ''):
            definition['basis']['fbc_pullspecs' + suffix] = {'4.19': 'stale catalog'}
            group_config['fbc_builds' + suffix] = {'4.19': {'stale': {}}}
        document['releases']['parent'] = {
            'assembly': {
                'basis': {'fbc_pullspecs': {'4.18': 'stale parent catalog'}},
                'group': {'fbc_builds': {'4.22': {'stale-parent-operator': {}}}},
            }
        }
        services.publish(group, document)
    test_producer_yaml_hands_original_operators_to_multi_stream_unified(services, monkeypatch, producers)


def test_complete_handoff_rejects_unadmitted_package_before_any_publication(services, monkeypatch):
    async def run():
        await services.produce('prepare', 'quay-3.18')
        await services.produce('release', 'quay-3.17')
        work = services.root / 'unadmitted-consumer'
        repo, project = services.shipment_services(monkeypatch, work)
        services.allowed_packages.remove('security-operator')
        consumer = MergeLayeredFbcPipeline(
            MagicMock(working_dir=work, dry_run=False, config={}),
            product='quay',
            assemblies=('3.18.5', '3.17.9'),
            create_mr=True,
        )
        with pytest.raises(ValueError, match='allowedPackages.*security-operator'):
            await consumer.run()
        repo.create_branch.assert_not_awaited()
        repo.commit_push.assert_not_awaited()
        project.mergerequests.create.assert_not_called()
        assert not list((repo._directory / 'shipment').rglob('*.yaml'))

    asyncio.run(run())


@pytest.mark.parametrize('input_kind', ['nvr', 'pullspec'])
@pytest.mark.parametrize('producer', ['release', 'prepare'])
def test_direct_combined_inputs_expand_with_single_operator_stream(services, input_kind, producer):
    async def run():
        await services.produce(producer, 'quay-3.18')
        await services.produce('prepare', 'quay-3.17')
        for target in services.targets:
            combined = next(
                r
                for r in services.records.values()
                if isinstance(r, KonfluxFbcBuildRecord)
                and r.name == 'quay-fbc-unified'
                and r.nvr.endswith('.ocp' + target)
            )
            single = next(
                r
                for r in services.records.values()
                if isinstance(r, KonfluxFbcBuildRecord) and r.group == 'quay-3.17' and r.nvr.endswith('.ocp' + target)
            )
            work = services.root / ('direct-' + target)
            work.mkdir()
            consumer = MergeLayeredFbcPipeline(
                MagicMock(working_dir=work, dry_run=False),
                target,
                fbc_builds=(combined.nvr if input_kind == 'nvr' else combined.image_pullspec, single.image_pullspec),
            )
            result = await consumer.run()
            assert len(result['provenance']['inputs']) == 3
            assert set(result['provenance']['operators']) == {'quay-operator', 'security-operator'}
            assert combined.image_pullspec not in consumer.builds
            assert consumer.source_contexts['quay-3.18']['assembly'] == '3.18.5'

    asyncio.run(run())


@pytest.mark.parametrize('bad_field', ['product', 'inputs', 'pullspec', 'group_revision', 'assembly'])
def test_direct_combined_input_rejects_invalid_provenance_before_build(services, bad_field):
    async def run():
        await services.produce('prepare', 'quay-3.18')
        record = next(
            r
            for r in services.records.values()
            if isinstance(r, KonfluxFbcBuildRecord) and r.name == 'quay-fbc-unified' and r.nvr.endswith('.ocp4.22')
        )
        provenance = services.provenances[record.rebase_commitish]
        if bad_field == 'product':
            provenance['product'] = 'mta'
        elif bad_field == 'inputs':
            provenance['inputs'] = []
        elif bad_field == 'pullspec':
            provenance['inputs'][0]['pullspec'] = 'quay.io/test/image@sha256:' + 'f' * 64
        elif bad_field == 'assembly':
            provenance['inputs'][0]['assembly'] = {'invalid': 'assembly'}
        else:
            provenance['inputs'][0].pop('group_revision')
        count = len(services.builds)
        work = services.root / 'bad-input'
        work.mkdir()
        consumer = MergeLayeredFbcPipeline(MagicMock(working_dir=work, dry_run=False), '4.22', fbc_builds=(record.nvr,))
        with pytest.raises(ValueError):
            await consumer.run()
        assert len(services.builds) == count

    asyncio.run(run())


def test_mixed_handoff_rejects_stale_original_operator_pins(services):
    async def run():
        await services.produce('release', 'quay-3.18')
        await services.produce('prepare', 'quay-3.17')
        document = deepcopy(services.documents['quay-3.17'])
        document['releases']['3.17.9']['assembly']['group']['fbc_builds']['4.22']['quay-operator']['operand_nvrs'] = []
        services.publish('quay-3.17', document)
        count = len(services.builds)
        work = services.root / 'stale-consumer'
        work.mkdir()
        consumer = MergeLayeredFbcPipeline(
            MagicMock(working_dir=work, dry_run=False), product='quay', assemblies=('3.18.5', '3.17.9')
        )
        with pytest.raises(ValueError, match='stale or incomplete'):
            await consumer.run()
        assert len(services.builds) == count

    asyncio.run(run())


def test_direct_combined_inputs_reject_conflicting_stream_contexts(services):
    async def run():
        await services.produce('release', 'quay-3.18')
        first = next(result for result in services.builds if result['nvr'].endswith('.ocp4.22'))
        await services.produce('release', 'quay-3.18', rerun=True)
        second = next(result for result in reversed(services.builds) if result['nvr'].endswith('.ocp4.22'))
        work = services.root / 'conflicting-consumer'
        work.mkdir()
        consumer = MergeLayeredFbcPipeline(
            MagicMock(working_dir=work, dry_run=False), '4.22', fbc_builds=(first['nvr'], second['nvr'])
        )
        count = len(services.builds)
        with pytest.raises(ValueError, match='Conflicting combined-catalog contexts'):
            await consumer.run()
        assert len(services.builds) == count

    asyncio.run(run())
