"""Exercise the single-CPU and four-CPU overlay paths without external commands."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import openshift_client as oc
import pytest
import yaml
from artcommonlib.arch_util import go_arch_for_brew_arch
from artcommonlib.assembly import AssemblyTypes
from artcommonlib.model import Model
from doozerlib.assembly_inspector import AssemblyInspector
from doozerlib.cli.release_gen_payload import GenPayloadCli, PayloadEntry, assembly_imagestream_base_name
from doozerlib.exceptions import DoozerFatalError

CASES = [
    ('4.12', ['x86_64'], False),
    ('4.14', ['x86_64', 'aarch64', 's390x', 'ppc64le'], True),
]


def runtime_for(version, arches, multi_enabled):
    return SimpleNamespace(
        assembly='art27474',
        assembly_type=AssemblyTypes.OVERLAY,
        arches=arches,
        images=[],
        exclude=[],
        build_system='konflux',
        registry_config=None,
        brew_event=0,
        uuid='overlay-architecture-test',
        logger=Mock(),
        get_minor_version=lambda: version,
        overlay_plan=SimpleNamespace(basis='stream'),
        group_config=Model(
            {
                'vars': {'MAJOR': 4, 'MINOR': int(version.split('.')[1])},
                'konflux': {'arches': arches},
                'multi_arch': {'enabled': multi_enabled},
            }
        ),
        releases_config=Model(
            {
                'releases': {
                    'art27474': {
                        'assembly': {
                            'type': 'overlay',
                            'active': True,
                            'visibility': 'private',
                            'basis': {'assembly': 'stream'},
                        }
                    }
                }
            }
        ),
    )


def payload_cli(runtime, tmp_path):
    return GenPayloadCli(
        runtime=runtime,
        is_name=assembly_imagestream_base_name(runtime),
        is_namespace='ocp',
        organization='openshift-release-dev',
        repository='ocp-v4.0-art-dev',
        private_repository='ocp-v4.0-art-dev-priv',
        release_repository='ocp-release-nightly',
        output_dir=str(tmp_path),
        exclude_arch=(),
        apply=False,
        apply_multi_arch=True,
    )


@pytest.mark.parametrize('version,arches,multi_enabled', CASES)
def test_stream_based_overlay_uses_public_rhcos_for_each_arch(version, arches, multi_enabled):
    runtime = runtime_for(version, arches, multi_enabled)
    inspector = AssemblyInspector(runtime)
    container = Model({'name': 'machine-os-content', 'primary': True})
    with (
        patch('doozerlib.assembly_inspector.get_container_configs', return_value=[container]),
        patch('doozerlib.assembly_inspector.RHCOSBuildFinder') as finder,
        patch('doozerlib.assembly_inspector.RHCOSBuildInspector') as build,
    ):
        for arch in arches:
            pullspec = f'public-rhcos@sha256:{arch}'
            finder.return_value.latest_container.return_value = ('rhcos-id', pullspec)
            inspector.get_rhcos_build(arch)
            finder.assert_called_with(runtime, version, arch, False, custom=False, registry_config=None)
            build.assert_called_with(runtime, {'machine-os-content': pullspec}, arch, 'rhcos-id', registry_config=None)
        assert finder.call_count == len(arches)


def test_named_basis_rhcos_pins_are_required_and_inherited():
    runtime = runtime_for(*CASES[1])
    runtime.overlay_plan.basis = '4.14.1'
    runtime.releases_config.releases.art27474.assembly.basis.assembly = '4.14.1'
    pins = {arch: f'public-rhcos@sha256:{arch}' for arch in runtime.arches}
    runtime.releases_config.releases['4.14.1'] = {
        'assembly': {
            'type': 'standard',
            'rhcos': {'machine-os-content': {'images': pins}},
        }
    }
    inspector = AssemblyInspector(runtime)
    container = Model({'name': 'machine-os-content', 'primary': True})
    with (
        patch('doozerlib.assembly_inspector.get_container_configs', return_value=[container]),
        patch('doozerlib.assembly_inspector.RHCOSBuildFinder') as finder,
        patch('doozerlib.assembly_inspector.RHCOSBuildInspector') as build,
    ):
        for arch in runtime.arches:
            inspector.get_rhcos_build(arch)
            build.assert_called_with(runtime, {'machine-os-content': pins[arch]}, arch, None, registry_config=None)
        inspector.assembly_rhcos_config = Model({})
        with pytest.raises(Exception, match='all RHCOS image data must be populated'):
            inspector.get_rhcos_build('aarch64')
        finder.assert_not_called()


@pytest.mark.parametrize('version,arches,multi_enabled', CASES)
def test_overlay_payload_through_private_manifest_and_imagestream_sync(tmp_path, version, arches, multi_enabled):
    runtime = runtime_for(version, arches, multi_enabled)
    cli = payload_cli(runtime, tmp_path)
    cli.validate_parameters()
    assert cli.apply_multi_arch and cli.privacy_modes == [True]
    cli.payload_permitted = True
    name = f'{version}-art-assembly-art27474-multi-priv'
    stream = oc.APIObject(
        dict_to_model={
            'apiVersion': 'image.openshift.io/v1',
            'kind': 'ImageStream',
            'metadata': {'name': name, 'annotations': {}},
            'spec': {'tags': []},
        }
    )
    rc_template = oc.APIObject(
        dict_to_model={
            'metadata': {
                'annotations': {
                    'release.openshift.io/config': json.dumps(
                        {
                            'name': 'private-nightly',
                            'publish': {'public': {}},
                            'verify': {'install': {'prowJob': {'name': 'private-install'}}},
                        }
                    )
                }
            }
        }
    )
    cli.ensure_imagestream_apiobj = Mock(return_value=stream)
    cli.generate_specific_payload_imagestreams = AsyncMock()
    entries_by_arch = {}
    for arch in arches:
        entries = {}
        for tag in ('cluster-version-operator', 'pod'):
            image = Mock()
            image.get_pullspec.return_value = f'source/{tag}@sha256:{arch}'
            image.get_manifest_list_digest.return_value = 'sha256:component-list'
            record = Mock()
            record.get_build_pullspec.return_value = f'source/{tag}@sha256:component-list'
            meta = Mock()
            meta.distgit_key = tag
            meta.get_payload_tag_info.return_value = tag
            entries[tag] = PayloadEntry(
                image_meta=meta,
                image_inspector=image,
                build_record_inspector=record,
                dest_pullspec=f'quay.io/openshift-release-dev/ocp-v4.0-art-dev-priv:{tag}-{arch}',
                dest_manifest_list_pullspec=f'quay.io/openshift-release-dev/ocp-v4.0-art-dev-priv:{tag}',
                issues=[],
            )
        entries['machine-os-content'] = PayloadEntry(dest_pullspec=f'public-rhcos@sha256:{arch}', issues=[])
        entries_by_arch[arch] = entries
    cli.payload_generator.find_payload_entries = Mock(
        side_effect=lambda inspector, arch, repo, **kw: (entries_by_arch[arch], [])
    )
    requested = []

    def selector(ref):
        requested.append(ref)
        return Mock(object=Mock(return_value=rc_template if ref == f'is/{version}-art-latest-multi-priv' else None))

    async def update(obj, callback, path, dry_run):
        assert obj is stream and not dry_run
        callback(obj)

    with (
        patch('doozerlib.cli.release_gen_payload.oc.selector', side_effect=selector),
        patch('doozerlib.cli.release_gen_payload.modify_and_replace_api_object', side_effect=update) as replace,
        patch('doozerlib.cli.release_gen_payload.exectools.cmd_assert_async', new_callable=AsyncMock) as command,
        patch('doozerlib.cli.release_gen_payload.manifest_tool', new_callable=AsyncMock),
        patch(
            'doozerlib.cli.release_gen_payload.find_manifest_list_sha',
            new_callable=AsyncMock,
            return_value='sha256:final',
        ),
        patch('doozerlib.cli.release_gen_payload.asyncio.sleep', new_callable=AsyncMock),
    ):

        async def run():
            cli.payload_entries_for_arch, cli.private_payload_entries_for_arch = await cli.generate_payload_entries(
                Mock()
            )
            await cli.sync_payloads()

        asyncio.run(run())
    cli.generate_specific_payload_imagestreams.assert_not_awaited()
    assert cli.payload_entries_for_arch == {}
    assert set(cli.private_payload_entries_for_arch) == set(arches)
    assert f'is/{version}-art-latest-multi-priv' in requested
    assert replace.call_count == 1
    release_commands = [
        call.args[0] for call in command.await_args_list if call.args[0][:4] == ['oc', 'adm', 'release', 'new']
    ]
    assert len(release_commands) == len(arches)
    assert {next(arg for arg in cmd if arg.startswith('--to-image-base=')) for cmd in release_commands} == {
        '--to-image-base=' + entries_by_arch[arch]['cluster-version-operator'].dest_pullspec for arch in arches
    }
    assert all('--keep-manifest-list' in cmd for cmd in release_commands)
    assert all(
        any(arg.startswith('--to-image=quay.io/openshift-release-dev/ocp-release-priv:') for arg in cmd)
        for cmd in release_commands
    )
    for path in tmp_path.glob('*.manifest-list.yaml'):
        value = yaml.safe_load(path.read_text())
        assert {entry['platform']['architecture'] for entry in value['manifests']} == {
            go_arch_for_brew_arch(arch) for arch in arches
        }
        assert '-priv:' in value['image']
    assert len(list(tmp_path.glob('*.manifest-list.yaml'))) == 2  # RHCOS plus the final release manifest list.
    result = stream.as_dict()
    config = json.loads(result['metadata']['annotations']['release.openshift.io/config'])
    assert config['name'] == f'{version}.0-0.nightly-art27474-multi-priv' and 'publish' not in config
    tag = result['spec']['tags'][0]
    assert tag['name'].startswith(f'{version}.0-0.nightly-art27474-multi-priv-')
    assert tag['from']['name'] == 'quay.io/openshift-release-dev/ocp-release-priv@sha256:final'
    assert tag['importPolicy']['importMode'] == 'PreserveOriginal'


def test_overlay_rejects_cli_architecture_subset(tmp_path):
    runtime = runtime_for(*CASES[1])
    runtime.arches = ['x86_64']
    with pytest.raises(DoozerFatalError, match='all configured Konflux architectures'):
        payload_cli(runtime, tmp_path).validate_parameters()


@pytest.mark.parametrize('missing', ['architecture', 'cvo'])
def test_overlay_rejects_partial_payload_before_external_writes(tmp_path, missing):
    cli = payload_cli(runtime_for(*CASES[1]), tmp_path)
    cli.payload_permitted = True
    cli.private_payload_entries_for_arch = {arch: {'cluster-version-operator': Mock()} for arch in cli.runtime.arches}
    if missing == 'architecture':
        del cli.private_payload_entries_for_arch['aarch64']
    else:
        del cli.private_payload_entries_for_arch['aarch64']['cluster-version-operator']
    with patch('doozerlib.cli.release_gen_payload.exectools.cmd_assert_async', new_callable=AsyncMock) as command:
        with pytest.raises(DoozerFatalError, match='every configured architecture'):
            asyncio.run(cli.sync_payloads())
        command.assert_not_awaited()


def test_multiarch_overlay_rejects_a_build_missing_a_required_archive():
    from doozerlib.cli.release_gen_payload import PayloadGenerator

    runtime = runtime_for(*CASES[1])
    meta = Mock(is_payload=True)
    meta.get_arches.return_value = runtime.arches
    meta.get_payload_tag_info.return_value = 'pod'
    runtime.image_map = {'pod': meta}
    inspector = Mock(runtime=runtime)
    record = Mock()
    record.get_image_inspector.return_value = None
    inspector.get_group_release_images.return_value = {'pod': record}
    with pytest.raises(IOError, match='did not find aarch64 build'):
        PayloadGenerator(runtime).get_group_payload_tag_mapping(inspector, 'aarch64')


def test_cvo_cannot_be_replaced_by_the_pod_standin():
    from doozerlib.cli.release_gen_payload import PayloadGenerator

    pod = Mock()
    members = {'pod': pod, 'cluster-version-operator': None}
    with pytest.raises(IOError, match='cluster-version-operator archive'):
        PayloadGenerator._replace_missing_payload_entries(members, 'aarch64', require_cvo=True)
    assert PayloadGenerator._replace_missing_payload_entries(members, 'aarch64')['cluster-version-operator'] is pod


@pytest.mark.parametrize('problem', ['cvo_standin', 'sibling_mismatch'])
def test_overlay_rejects_unsafe_entries_before_mirroring(tmp_path, problem):
    cli = payload_cli(runtime_for(*CASES[0]), tmp_path)
    cli.payload_permitted = True
    cvo = Mock()
    cvo.image_meta.get_payload_tag_info.return_value = 'pod' if problem == 'cvo_standin' else 'cluster-version-operator'
    cli.private_payload_entries_for_arch = {'x86_64': {'cluster-version-operator': cvo}}
    if problem == 'sibling_mismatch':
        cli.mismatched_siblings = ['cli', 'deployer']
    cli.mirror_payload_content = AsyncMock()
    with pytest.raises(DoozerFatalError):
        asyncio.run(cli.sync_payloads())
    cli.mirror_payload_content.assert_not_awaited()
