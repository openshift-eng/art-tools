import asyncio
import json
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, patch

from aiohttp import ClientConnectionError, ClientResponseError, RequestInfo
from artcommonlib import exectools
from artcommonlib.assembly import AssemblyIssueCode, AssemblyTypes
from artcommonlib.config.plashet import PlashetConfig
from artcommonlib.config.repo import ContentSet, PlashetRepo
from artcommonlib.config.repo import Repo as RepoConf
from artcommonlib.model import Model
from artcommonlib.rhcos import RhcosMissingContainerException
from doozerlib.assembly_inspector import AssemblyInspector
from doozerlib.build_info import BrewBuildRecordInspector, KonfluxBuildRecordInspector
from doozerlib.image import ImageMetadata
from doozerlib.repodata import Repodata, Rpm
from doozerlib.repos import Repo
from multidict import CIMultiDict, CIMultiDictProxy
from tenacity import Future, RetryError
from yarl import URL


class TestRhcosBuildSelection(TestCase):
    _cmd_assert = staticmethod(exectools.cmd_assert)

    def setUp(self):
        self.runtime = MagicMock(
            assembly='rc.2',
            assembly_type=AssemblyTypes.CANDIDATE,
            build_system='konflux',
            group_config=Model(
                {
                    'rhcos': {
                        'from_art': True,
                        'payload_tags': [
                            {'name': 'rhel-coreos', 'primary': True},
                            {'name': 'rhel-coreos-extensions'},
                            {'name': 'rhel-coreos-10'},
                            {'name': 'rhel-coreos-10-extensions'},
                        ],
                    },
                }
            ),
            releases_config=Model(
                {
                    'releases': {
                        'rc.2': {
                            'assembly': {
                                'type': 'candidate',
                                'basis': {'reference_releases': {'x86_64': '5.1.0-0.nightly-2026-12-15-080847'}},
                            }
                        }
                    }
                }
            ),
        )
        self.runtime.get_minor_version.return_value = '5.1'
        self.inspector = AssemblyInspector(self.runtime)
        self.pullspecs = {
            'rhel-coreos': 'quay.io/openshift-release-dev/ocp-v5.0-art-dev@sha256:node9',
            'rhel-coreos-extensions': 'quay.io/openshift-release-dev/ocp-v5.0-art-dev@sha256:extensions9',
            'rhel-coreos-10': 'quay.io/openshift-release-dev/ocp-v5.0-art-dev@sha256:node10',
            'rhel-coreos-10-extensions': 'quay.io/openshift-release-dev/ocp-v5.0-art-dev@sha256:extensions10',
        }
        self.command = self.enterContext(patch('doozerlib.assembly_inspector.exectools.cmd_assert'))
        self.build_inspector = self.enterContext(patch('doozerlib.assembly_inspector.RHCOSBuildInspector'))
        self.finder = self.enterContext(patch('doozerlib.assembly_inspector.RHCOSBuildFinder'))

    def _set_reference_images(self, pullspecs):
        self.command.return_value = (
            json.dumps(
                {
                    'references': {
                        'spec': {'tags': [{'name': tag, 'from': {'name': image}} for tag, image in pullspecs.items()]}
                    }
                }
            ),
            '',
        )

    def test_art_assembly_uses_each_architectures_reference_nightly(self):
        for arch, suffix in [('x86_64', ''), ('aarch64', '-arm64'), ('ppc64le', '-ppc64le'), ('s390x', '-s390x')]:
            with self.subTest(arch=arch):
                nightly = f'5.1.0-0.nightly{suffix}-2026-12-15-080847'
                self.runtime.releases_config.releases['rc.2'].assembly.basis = Model(
                    {'reference_releases': {arch: nightly}}
                )
                self._set_reference_images({**self.pullspecs, 'unrelated-tag': 'quay.io/other:latest'})
                self.inspector.get_rhcos_build(arch, registry_config='/tmp/auth.json')
                self.command.assert_called_with(
                    [
                        'oc',
                        'adm',
                        'release',
                        'info',
                        f'registry.ci.openshift.org/ocp{suffix}/release-5{suffix}:{nightly}',
                        '-o=json',
                        '--registry-config=/tmp/auth.json',
                    ],
                )
                self.build_inspector.assert_called_with(
                    self.runtime, self.pullspecs, arch, None, registry_config='/tmp/auth.json'
                )
        self.assertEqual(self.command.call_count, 4)
        self.finder.assert_not_called()

    def test_reference_nightly_is_inherited_from_basis_assembly(self):
        nightly = '5.1.0-0.nightly-2026-12-15-080847'
        self.runtime.releases_config = Model(
            {
                'releases': {
                    'base': {'assembly': {'type': 'candidate', 'basis': {'reference_releases': {'x86_64': nightly}}}},
                    'rc.2': {'assembly': {'type': 'candidate', 'basis': {'assembly': 'base'}}},
                }
            }
        )
        self._set_reference_images(self.pullspecs)
        self.inspector.get_rhcos_build('amd64')
        self.command.assert_called_once_with(
            ['oc', 'adm', 'release', 'info', f'registry.ci.openshift.org/ocp/release-5:{nightly}', '-o=json'],
        )

    @patch.object(AssemblyInspector, '_get_rhcos_sibling_pullspec')
    def test_reference_snapshot_is_shared_without_mutating_architecture_pullspecs(self, sibling):
        self._set_reference_images(self.pullspecs)
        sibling.side_effect = lambda container, pullspec, arch, registry_config: f'{pullspec}-{arch}'

        for arch in ('x86_64', 'aarch64', 'ppc64le', 's390x'):
            for private in (False, True):
                self.inspector.get_rhcos_build(arch, private=private)
                expected = {
                    tag: image if arch == 'x86_64' else f'{image}-{arch}' for tag, image in self.pullspecs.items()
                }
                self.build_inspector.assert_called_with(self.runtime, expected, arch, None, registry_config=None)
        self.inspector.get_rhcos_build('amd64')

        self.build_inspector.assert_called_with(self.runtime, self.pullspecs, 'x86_64', None, registry_config=None)
        self.command.assert_called_once()

    def test_reference_cache_separates_releases_and_registry_configs(self):
        self._set_reference_images(self.pullspecs)
        self.inspector.get_rhcos_build('x86_64', registry_config='/tmp/first-auth.json')
        self.inspector.get_rhcos_build('x86_64', registry_config='/tmp/second-auth.json')
        self.inspector.get_rhcos_build('x86_64', registry_config='/tmp/first-auth.json')
        self.assertEqual(self.command.call_count, 2)

        updated_pullspecs = {tag: f'{image}-updated' for tag, image in self.pullspecs.items()}
        self._set_reference_images(updated_pullspecs)
        self.runtime.releases_config.releases[
            'rc.2'
        ].assembly.basis.reference_releases.x86_64 = '5.1.0-0.nightly-2026-12-16-080847'
        self.inspector.get_rhcos_build('x86_64', registry_config='/tmp/first-auth.json')

        self.assertEqual(self.command.call_count, 3)
        self.build_inspector.assert_called_with(
            self.runtime, updated_pullspecs, 'x86_64', None, registry_config='/tmp/first-auth.json'
        )

    @patch('tenacity.nap.time.sleep')
    def test_failed_reference_lookup_is_not_cached(self, sleep):
        self._set_reference_images(self.pullspecs)
        self.command.side_effect = [ChildProcessError('Registry unavailable')] * 3 + [self.command.return_value]
        with self.assertRaises(ChildProcessError):
            self.inspector.get_rhcos_build('x86_64')

        self.inspector.get_rhcos_build('x86_64')
        self.inspector.get_rhcos_build('x86_64')

        self.assertEqual(self.command.call_count, 4)
        self.assertEqual(sleep.call_count, 2)
        self.build_inspector.assert_called_with(self.runtime, self.pullspecs, 'x86_64', None, registry_config=None)

    def test_missing_reference_architecture_does_not_use_current_stream(self):
        self.runtime.releases_config.releases['rc.2'].assembly.basis = Model(
            {'reference_releases': {'s390x': '5.1.0-0.nightly-s390x-2026-12-15-080847'}}
        )
        with self.assertRaisesRegex(ValueError, 'no reference release for aarch64'):
            self.inspector.get_rhcos_build('aarch64')
        self.command.assert_not_called()

    @patch('doozerlib.assembly_inspector.artutil.oc_image_info_for_arch')
    def test_missing_reference_architectures_use_same_rhcos_build(self, image_info):
        repository = 'quay.io/art-images'
        suffixes = ['9.8-node-image', '9.8-node-image-extensions', '10.2-node-image', '10.2-node-image-extensions']
        floating = {tag: f'5.1-{suffix}' for tag, suffix in zip(self.pullspecs, suffixes)}
        timestamped = {tag: value.replace('-node-image', '-202612150427-node-image') for tag, value in floating.items()}
        for container in self.runtime.group_config.rhcos.payload_tags:
            container.rhcos_index_tag = f'{repository}:{floating[container.name]}'
        self._set_reference_images(self.pullspecs)

        for labelled in (True, False):
            for arch, go_arch in [('aarch64', 'arm64'), ('ppc64le', 'ppc64le'), ('s390x', 's390x')]:
                with self.subTest(labelled=labelled, arch=arch):

                    def inspect_image(pullspec, requested_arch, registry_config):
                        if pullspec in self.pullspecs.values():
                            tag = next(tag for tag, image in self.pullspecs.items() if image == pullspec)
                            self.assertEqual(requested_arch, 'amd64')
                            labels = {'release': '202612150427.p2.g4386d4e.assembly.stream.el9'}
                            if labelled:
                                labels['coreos.build.manifest-list-tag'] = timestamped[tag]
                            return {'config': {'config': {'Labels': labels}}}
                        for tag, manifest_tag in timestamped.items():
                            if pullspec == f'{repository}:{manifest_tag}':
                                self.assertEqual(requested_arch, 'amd64')
                                return {
                                    'digest': self.pullspecs[tag].split('@')[1],
                                    'listDigest': f'sha256:index-{tag}',
                                }
                            if pullspec == f'{repository}@sha256:index-{tag}':
                                self.assertEqual(requested_arch, go_arch)
                                return {'digest': f'sha256:{tag}-{go_arch}'}
                        self.fail(f'Unexpected image lookup: {pullspec}')

                    image_info.side_effect = inspect_image
                    self.inspector.get_rhcos_build(arch, registry_config='/tmp/auth.json')
                    expected = {tag: f'{repository}@sha256:{tag}-{go_arch}' for tag in self.pullspecs}
                    self.build_inspector.assert_called_with(
                        self.runtime, expected, arch, None, registry_config='/tmp/auth.json'
                    )
        self.finder.assert_not_called()

    @patch('doozerlib.assembly_inspector.artutil.oc_image_info_for_arch')
    def test_sibling_index_must_contain_the_reference_digest(self, image_info):
        image_info.side_effect = [
            {'config': {'config': {'Labels': {'coreos.build.manifest-list-tag': '5.1-9.8-202612150427-node-image'}}}},
            {'digest': 'sha256:different', 'listDigest': 'sha256:index'},
        ]
        container = Model({'name': 'rhel-coreos', 'rhcos_index_tag': 'quay.io/art-images:5.1-9.8-node-image'})
        with self.assertRaisesRegex(ValueError, 'does not match reference image'):
            self.inspector._get_rhcos_sibling_pullspec(container, self.pullspecs['rhel-coreos'], 'aarch64')
        self.assertEqual(image_info.call_count, 2)

    @patch('doozerlib.assembly_inspector.artutil.oc_image_info_for_arch')
    def test_missing_sibling_labels_do_not_use_floating_tags(self, image_info):
        image_info.return_value = {'config': {'config': {'Labels': {}}}}
        container = Model({'name': 'rhel-coreos', 'rhcos_index_tag': 'quay.io/art-images:5.1-9.8-node-image'})
        with self.assertRaisesRegex(ValueError, 'Cannot determine the timestamped RHCOS tag'):
            self.inspector._get_rhcos_sibling_pullspec(container, self.pullspecs['rhel-coreos'], 'aarch64')
        image_info.assert_called_once_with(self.pullspecs['rhel-coreos'], 'amd64', registry_config=None)

    @patch('doozerlib.assembly_inspector.artutil.oc_image_info_for_arch')
    def test_unavailable_sibling_does_not_use_floating_tags(self, image_info):
        image_info.side_effect = [
            {'config': {'config': {'Labels': {'coreos.build.manifest-list-tag': '5.1-9.8-202612150427-node-image'}}}},
            {'digest': 'sha256:node9', 'listDigest': 'sha256:index'},
            ChildProcessError('No image for arm64'),
        ]
        container = Model({'name': 'rhel-coreos', 'rhcos_index_tag': 'quay.io/art-images:5.1-9.8-node-image'})
        with self.assertRaisesRegex(ChildProcessError, 'No image for arm64'):
            self.inspector._get_rhcos_sibling_pullspec(container, self.pullspecs['rhel-coreos'], 'aarch64')
        self.assertEqual(image_info.call_count, 3)
        image_info.assert_called_with('quay.io/art-images@sha256:index', 'arm64', registry_config=None)

    def test_named_assembly_without_reference_does_not_use_current_stream(self):
        self.runtime.releases_config.releases['rc.2'].assembly.basis = Model({})
        with self.assertRaisesRegex(ValueError, 'Assembly rc.2 has no reference release for x86_64'):
            self.inspector.get_rhcos_build('x86_64')
        self.command.assert_not_called()
        self.finder.assert_not_called()

    @patch('tenacity.nap.time.sleep')
    def test_unavailable_reference_release_does_not_use_current_stream(self, sleep):
        self.runtime.releases_config.releases['rc.2'].assembly.basis = Model(
            {'reference_releases': {'x86_64': '5.1.0-0.nightly-2026-12-15-080847'}}
        )
        self.command.side_effect = ChildProcessError('Release not found')
        with self.assertRaisesRegex(ChildProcessError, 'Release not found'):
            self.inspector.get_rhcos_build('x86_64')
        self.assertEqual(self.command.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        self.build_inspector.assert_not_called()

    @patch('tenacity.nap.time.sleep')
    @patch('artcommonlib.exectools.cmd_gather')
    def test_reference_release_retries_transient_failures(self, gather, sleep):
        self._set_reference_images(self.pullspecs)
        gather.side_effect = [
            (1, '', 'Temporary registry failure'),
            (0, *self.command.return_value),
        ]
        self.command.side_effect = self._cmd_assert

        self.inspector.get_rhcos_build('x86_64')

        self.assertEqual(gather.call_count, 2)
        sleep.assert_called_once_with(10)
        self.build_inspector.assert_called_once_with(self.runtime, self.pullspecs, 'x86_64', None, registry_config=None)

    @patch('tenacity.nap.time.sleep')
    @patch('artcommonlib.exectools.cmd_gather', return_value=(1, '', 'Release not found'))
    def test_reference_release_retry_exhaustion_is_fatal(self, gather, sleep):
        self.command.side_effect = self._cmd_assert

        with self.assertRaises(ChildProcessError):
            self.inspector.get_rhcos_build('x86_64')

        self.assertEqual(gather.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        self.build_inspector.assert_not_called()
        self.finder.assert_not_called()

    def test_invalid_reference_json_is_not_retried_or_cached(self):
        self._set_reference_images(self.pullspecs)
        self.command.side_effect = [('invalid JSON', ''), self.command.return_value]
        with self.assertRaises(json.JSONDecodeError):
            self.inspector.get_rhcos_build('x86_64')
        self.assertEqual(self.command.call_count, 1)

        self.inspector.get_rhcos_build('x86_64')

        self.assertEqual(self.command.call_count, 2)
        self.build_inspector.assert_called_once_with(self.runtime, self.pullspecs, 'x86_64', None, registry_config=None)

    def test_reference_release_requires_digest_pullspecs(self):
        self.runtime.releases_config.releases['rc.2'].assembly.basis = Model(
            {'reference_releases': {'x86_64': '5.1.0-0.nightly-2026-12-15-080847'}}
        )
        self._set_reference_images({'rhel-coreos': 'quay.io/rhcos:latest'})
        with self.assertRaisesRegex(ValueError, 'no digest pullspec for rhel-coreos'):
            self.inspector.get_rhcos_build('x86_64')
        self.build_inspector.assert_not_called()

    def test_explicit_pins_take_precedence(self):
        self.inspector.assembly_rhcos_config = Model(
            {tag: {'images': {'x86_64': pullspec}} for tag, pullspec in self.pullspecs.items()}
        )
        for from_art in [True, False]:
            with self.subTest(from_art=from_art):
                self.runtime.group_config.rhcos.from_art = from_art
                self.inspector.get_rhcos_build('x86_64')
                self.build_inspector.assert_called_with(
                    self.runtime, self.pullspecs, 'x86_64', None, registry_config=None
                )
        self.command.assert_not_called()
        self.finder.assert_not_called()

    def test_missing_tags_fall_back_without_replacing_explicit_pins(self):
        self._set_reference_images(self.pullspecs)
        pinned = 'quay.io/pinned@sha256:node9'
        self.inspector.assembly_rhcos_config = Model({'rhel-coreos': {'images': {'x86_64': pinned}}})
        self.inspector.get_rhcos_build('x86_64')
        self.build_inspector.assert_called_once_with(
            self.runtime, {**self.pullspecs, 'rhel-coreos': pinned}, 'x86_64', None, registry_config=None
        )

    def test_legacy_assemblies_still_require_primary_pin(self):
        for rhcos_config in [{}, {'from_art': False}]:
            with self.subTest(config=rhcos_config):
                self.runtime.group_config.rhcos = Model(rhcos_config)
                with self.assertRaisesRegex(Exception, 'no assembly.rhcos.machine-os-content image data for x86_64'):
                    self.inspector.get_rhcos_build('x86_64')
        self.command.assert_not_called()
        self.finder.assert_not_called()

    def test_stream_assembly_keeps_configured_source_lookup(self):
        self.runtime.assembly_type = AssemblyTypes.STREAM
        self.finder.return_value.latest_container.side_effect = [('build-id', p) for p in self.pullspecs.values()]
        self.inspector.get_rhcos_build('x86_64')
        self.command.assert_not_called()
        self.assertEqual(self.finder.return_value.latest_container.call_count, 4)
        self.build_inspector.assert_called_once_with(
            self.runtime, self.pullspecs, 'x86_64', 'build-id', registry_config=None
        )

    def test_missing_reference_primary_is_fatal(self):
        self._set_reference_images({})
        with self.assertRaisesRegex(RhcosMissingContainerException, 'No rhel-coreos image.*x86_64'):
            self.inspector.get_rhcos_build('x86_64')
        self.build_inspector.assert_not_called()

    def test_missing_non_primary_is_left_for_payload_issue_reporting(self):
        pullspecs = {'rhel-coreos': self.pullspecs['rhel-coreos']}
        self._set_reference_images(pullspecs)
        self.inspector.get_rhcos_build('x86_64')
        self.build_inspector.assert_called_once_with(self.runtime, pullspecs, 'x86_64', None, registry_config=None)

    def test_private_payload_uses_reference_nightly(self):
        self._set_reference_images(self.pullspecs)
        self.inspector.get_rhcos_build('x86_64', private=True)
        self.command.assert_called_once_with(
            [
                'oc',
                'adm',
                'release',
                'info',
                'registry.ci.openshift.org/ocp/release-5:5.1.0-0.nightly-2026-12-15-080847',
                '-o=json',
            ],
        )


class TestAssemblyInspector(IsolatedAsyncioTestCase):
    @patch('doozerlib.assembly_inspector.BuildRecordInspector.get_build_record_inspector')
    async def test_missing_builds_survive_payload_selection(self, inspect_build):
        from doozerlib.cli.release_gen_payload import GenPayloadCli

        runtime = MagicMock(
            mode='both',
            assembly='stream',
            releases_config=Model({}),
            group_config=Model({'rhcos': {'from_art': True}}),
        )
        images = []
        for name, latest in [('pod', {'nvr': 'pod-1-1'}), ('missing', None), ('machine-os-content', None)]:
            image = MagicMock(distgit_key=name, is_payload=True)
            image.get_payload_tag_info.return_value = name
            image.get_latest_build = AsyncMock(return_value=latest)
            images.append(image)
        runtime.get_for_release_image_metas.return_value = images
        inspector = AssemblyInspector(runtime)

        await inspector.initialize(rhcos_from_payload=True)
        inspector.set_payload_entries({'x86_64': {}})

        self.assertEqual(inspector.get_missing_image_builds(), ['missing'])
        images[-1].get_latest_build.assert_not_awaited()
        runtime.get_non_release_image_metas.return_value = []
        cli = GenPayloadCli(runtime)
        cli.generate_assembly_issues_report = AsyncMock(return_value=(True, {}))

        report = await cli.generate_assembly_report(inspector)

        self.assertEqual(report['missing_image_builds'], ['missing'])

    @patch('doozerlib.assembly_inspector.BuildRecordInspector.get_build_record_inspector')
    async def test_payload_image_list_includes_resolved_rhcos_builds(self, inspect_build):
        runtime = MagicMock(
            mode='both',
            assembly='rc.1',
            group_config=Model(
                {'rhcos': {'from_art': True, 'payload_tags': [{'name': 'custom-node'}, {'name': 'custom-extensions'}]}}
            ),
        )
        images = []
        for name, tag in [('pod', 'pod'), ('rhcos-node', 'custom-node'), ('rhcos-ext', 'custom-extensions')]:
            image = MagicMock(distgit_key=name, is_payload=True)
            image.get_payload_tag_info.return_value = tag
            image.get_latest_build = AsyncMock()
            if name != 'pod':
                image.get_latest_build.side_effect = AssertionError('RHCOS must not be selected by basis time')
            images.append(image)
        runtime.get_for_release_image_metas.return_value = images
        inspector = AssemblyInspector(runtime)

        await inspector.initialize(rhcos_from_payload=True)

        images[0].get_latest_build.assert_awaited_once()
        for image in images[1:]:
            image.get_latest_build.assert_not_awaited()
        self.assertEqual(
            inspector.get_group_release_images(),
            {'pod': inspect_build.return_value, 'rhcos-node': None, 'rhcos-ext': None},
        )
        from doozerlib.cli.release_gen_payload import PayloadEntry
        from doozerlib.rhcos import RHCOSBuildInspector

        payloads = {}
        for arch in ('x86_64', 'aarch64'):
            rhcos_build = MagicMock(spec=RHCOSBuildInspector)
            payloads[arch] = {
                'pod': PayloadEntry(
                    issues=[],
                    dest_pullspec='quay.io/pod@sha256:selected',
                    image_meta=images[0],
                    build_record_inspector=inspect_build.return_value,
                ),
                'custom-node': PayloadEntry(
                    issues=[],
                    dest_pullspec=f'quay.io/rhcos@sha256:node-{arch}',
                    rhcos_build=rhcos_build,
                ),
                'custom-extensions': PayloadEntry(
                    issues=[],
                    dest_pullspec=f'quay.io/rhcos@sha256:extensions-{arch}',
                    rhcos_build=rhcos_build,
                ),
            }
        inspector.set_payload_entries(payloads)

        for arch, entries in payloads.items():
            selected_images = inspector.get_group_release_images(arch)
            self.assertEqual(set(selected_images), {'pod', 'rhcos-node', 'rhcos-ext'})
            self.assertIs(selected_images['rhcos-node'], entries['custom-node'].rhcos_build)
            self.assertIs(selected_images['rhcos-ext'], entries['custom-extensions'].rhcos_build)
        self.assertIs(inspector.get_group_release_images()['rhcos-node'], payloads['x86_64']['custom-node'].rhcos_build)

        replacement = MagicMock()
        payloads['x86_64']['pod'] = payloads['x86_64']['pod']._replace(build_record_inspector=replacement)
        self.assertIs(inspector.get_group_release_images()['pod'], replacement)

    @patch('doozerlib.assembly_inspector.BuildRecordInspector.get_build_record_inspector')
    async def test_legacy_image_list_retains_group_builds(self, inspect_build):
        for config in ({}, {'rhcos': {}}, {'rhcos': {'from_art': False}}):
            for system in ('brew', 'konflux'):
                with self.subTest(config=config, system=system):
                    runtime = MagicMock(mode='both', build_system=system, group_config=Model(config), assembly='stream')
                    image = MagicMock(distgit_key='rhcos-image', is_payload=True)
                    image.get_payload_tag_info.return_value = 'machine-os-content'
                    image.get_latest_build = AsyncMock(return_value={'nvr': 'rhcos-image-1-1'})
                    missing = MagicMock(distgit_key='missing-build')
                    missing.get_latest_build = AsyncMock(return_value=None)
                    runtime.get_for_release_image_metas.return_value = [image, missing]
                    inspector = AssemblyInspector(runtime)

                    await inspector.initialize(rhcos_from_payload=True)
                    group_builds = inspector.get_group_release_images()
                    inspector.set_payload_entries({'x86_64': {}})

                    image.get_latest_build.assert_awaited_once_with(default=None, el_target=image.branch_el_target())
                    self.assertEqual(group_builds, {'rhcos-image': inspect_build.return_value, 'missing-build': None})
                    self.assertIs(inspector.get_group_release_images(), group_builds)
                    self.assertIs(inspector.get_group_release_images('aarch64'), group_builds)

    async def test_check_image_source_repository(self):
        private_url = "https://example.com/private/component"
        public_url = "https://example.com/public/component"
        pinned_commit = "a" * 40
        runtime = MagicMock(
            releases_config=Model(
                {
                    "releases": {
                        "custom": {"assembly": {"type": "custom", "visibility": "private"}},
                        "5.0.4": {"assembly": {"type": "standard"}},
                    }
                }
            ),
            group_config=Model({"public_upstreams": [{"private": private_url, "public": public_url}]}),
        )
        image = MagicMock(distgit_key="component")
        image.config = Model(
            {
                "content": {
                    "source": {
                        "git": {"url": "git@example.com:private/component.git", "branch": {"target": pinned_commit}}
                    }
                }
            }
        )
        image.get_assembly_rpm_package_dependencies.return_value = ({}, {})

        cases = [
            ("custom", KonfluxBuildRecordInspector, private_url, pinned_commit, None),
            ("custom", KonfluxBuildRecordInspector, public_url, pinned_commit, None),
            ("custom", KonfluxBuildRecordInspector, f"{private_url}-other", pinned_commit, "git source"),
            ("custom", KonfluxBuildRecordInspector, private_url, "b" * 40, "git commit"),
            ("stream", KonfluxBuildRecordInspector, private_url, pinned_commit, None),
            ("5.0.4", KonfluxBuildRecordInspector, private_url, pinned_commit, None),
            ("5.0.4", KonfluxBuildRecordInspector, "git@example.com:private/component.git", pinned_commit, None),
            ("5.0.4", KonfluxBuildRecordInspector, public_url, pinned_commit, None),
            ("5.0.4", KonfluxBuildRecordInspector, f"{private_url}-other", pinned_commit, "git source"),
            ("5.0.4", KonfluxBuildRecordInspector, private_url, "b" * 40, "git commit"),
            ("5.0.4", BrewBuildRecordInspector, private_url, pinned_commit, "git source"),
            ("custom", BrewBuildRecordInspector, private_url, pinned_commit, "git source"),
        ]
        for assembly, inspector_type, source_url, commit, expected_issue in cases:
            with self.subTest(assembly=assembly, build=inspector_type.__name__, source=source_url, commit=commit):
                runtime.assembly = assembly
                build = MagicMock(spec=inspector_type)
                build.get_image_meta.return_value = image
                build.get_all_installed_package_build_dicts.return_value = {}
                build.get_rhel_base_version.return_value = None
                build.get_source_git_url.return_value = source_url
                build.get_source_git_commit.return_value = commit

                issues = await AssemblyInspector(runtime).check_group_image_consistency(build, None)
                if expected_issue:
                    self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.IMPERMISSIBLE])
                    self.assertIn(expected_issue, issues[0].msg)
                else:
                    self.assertEqual(issues, [])

    async def test_check_installed_packages_for_rpm_delivery(self):
        # Test a standard release with a package tagged into my-ship-ok-tag
        rt = MagicMock(
            mode="both",
            group_config=Model(
                {
                    "rpm_deliveries": [
                        {
                            "packages": ["kernel", "kernel-rt"],
                            "rhel_tag": "my-rhel-tag",
                            "integration_tag": "my-integration-tag",
                            "stop_ship_tag": "my-stop-ship-tag",
                            "target_tag": "my-target-tag",
                        },
                    ],
                }
            ),
        )
        brew_session = MagicMock()
        brew_session.listTags.return_value = [
            {"name": "tag-a"},
            {"name": "my-integration-tag"},
        ]
        ai = AssemblyInspector(rt, brew_session)
        await ai.initialize()
        ai.assembly_type = AssemblyTypes.STANDARD
        rpm_packages = {
            "kernel": {"nvr": "kernel-1.2.3-1", "id": 1},
        }
        issues = ai._check_installed_packages_for_rpm_delivery("foo", "foo-1.2.3-1", rpm_packages)
        self.assertEqual(issues, [])

        # Test a stream "release" with a package not tagged into my-stop-ship-tag
        brew_session.listTags.return_value = [
            {"name": "tag-a"},
            {"name": "my-integration-tag"},
            {"name": "my-stop-ship-tag"},
        ]
        issues = ai._check_installed_packages_for_rpm_delivery("foo", "foo-1.2.3-1", rpm_packages)
        self.assertEqual(len(issues), 1)

    def test_check_installed_rpms_in_image(self):
        rt = MagicMock(
            mode="both",
            group_config=Model(
                {
                    "rpm_deliveries": [
                        {
                            "packages": ["kernel", "kernel-rt"],
                            "rhel_tag": "my-rhel-tag",
                            "integration_tag": "my-integration-tag",
                            "stop_ship_tag": "my-stop-ship-tag",
                            "target_tag": "my-target-tag",
                        },
                    ],
                }
            ),
        )
        brew_session = MagicMock()
        brew_session.listTags.return_value = [
            {"name": "tag-a"},
            {"name": "my-integration-tag"},
        ]
        ai = AssemblyInspector(rt, brew_session)
        ai.assembly_type = AssemblyTypes.STANDARD
        build_inspector = MagicMock()
        build_inspector.get_all_installed_package_build_dicts.return_value = {
            "kernel": {"nvr": "kernel-1.2.3-1", "id": 1},
        }
        issues = ai.check_installed_rpms_in_image("foo", build_inspector, None)
        self.assertEqual(issues, [])

    def test_is_installed_rpm_in_tag(self):
        rt = MagicMock(mode="both", group_config=Model({}))
        brew_session = MagicMock()
        ai = AssemblyInspector(rt, brew_session)

        # None installed_rpm returns False
        self.assertFalse(ai._is_installed_rpm_in_tag(None, "my-candidate-tag"))

        # Installed RPM is tagged in the candidate tag
        brew_session.listTags.return_value = [
            {"name": "my-candidate-tag"},
            {"name": "other-tag"},
        ]
        installed_rpm = {"id": 100, "nvr": "cri-o-1.28.0-1.el9"}
        self.assertTrue(ai._is_installed_rpm_in_tag(installed_rpm, "my-candidate-tag"))

        # Installed RPM is NOT tagged in the candidate tag
        brew_session.listTags.return_value = [
            {"name": "rhel-9.2.0-z"},
            {"name": "RHSA-2026:13971-released"},
        ]
        self.assertFalse(ai._is_installed_rpm_in_tag(installed_rpm, "my-candidate-tag"))

    pass


class TestRepoAwareImageConsistency(IsolatedAsyncioTestCase):
    """Exercise image dependency policy with real filtered, cached repositories."""

    def setUp(self):
        """Model an installed kernel older than the externally selected source build."""
        self.delivery_tag = "rhaos-4.16-rhel-9-candidate"
        self.runtime = MagicMock(
            group_config=Model(
                {
                    "check_external_packages": [],
                    "vars": {"MAJOR": 4, "MINOR": 16},
                    "rpm_deliveries": [
                        {
                            "packages": ["kernel", "kernel-rt"],
                            "integration_tag": "integration",
                            "stop_ship_tag": "stop-ship",
                            "target_tag": "rhaos-{MAJOR}.{MINOR}-rhel-9-candidate",
                        },
                        {
                            "packages": ["kernel"],
                            "integration_tag": "integration",
                            "stop_ship_tag": "stop-ship",
                            "target_tag": "another-delivery-tag",
                        },
                    ],
                }
            ),
            assembly_basis_event=123,
        )
        self.runtime.repos = {}
        self.inspector = AssemblyInspector(self.runtime, MagicMock())
        self.installed = {"id": 1, "nvr": "kernel-1-1", "name": "kernel", "version": "1", "release": "1"}
        self.expected = {"id": 2, "nvr": "kernel-2-1", "name": "kernel", "version": "2", "release": "1"}
        self.inspector.get_external_rpm_build_dicts = MagicMock(return_value={"candidate": {"kernel": self.expected}})
        self.inspector.get_group_rpm_build_dicts = MagicMock(return_value={})
        self.meta = MagicMock(spec=ImageMetadata)
        self.meta.logger = MagicMock()
        self.meta.runtime = self.runtime
        self.meta.config = Model(
            {
                "enabled_repos": [],
                "check_external_packages": [{"tag": "candidate", "name": "kernel", "condition": "match"}],
            }
        )
        self.meta.distgit_key = "image"
        self.meta.get_enabled_repos.side_effect = lambda: ImageMetadata.get_enabled_repos(self.meta)
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {})
        self.meta.candidate_brew_tag.return_value = "candidate"
        self.build = MagicMock(spec=BrewBuildRecordInspector)
        self.build.get_image_meta.return_value = self.meta
        self.build.get_all_installed_package_build_dicts.return_value = {"kernel": self.installed}
        self.build.get_rhel_base_version.return_value = 9
        self.archive = MagicMock()
        self.archive.image_arch.return_value = "x86_64"
        self.archive.get_installed_rpm_dicts.return_value = [{"name": "kernel-core", "arch": "x86_64", "build_id": 1}]
        self.build.get_image_inspectors.return_value = [self.archive]
        self.repodatas = {}
        self.loader = self.enterContext(patch("doozerlib.repos.RepodataLoader.load", new_callable=AsyncMock))
        self.loader.side_effect = lambda name, url, optional=False: self.repodatas[name]

    def add_repo(
        self,
        name,
        rpms=(),
        enabled=True,
        options=None,
        optional=True,
        baseurl="https://ocp-artifacts.example.invalid/repo/",
    ):
        """Select a real repository and supply metadata without network access."""
        repo = Repo(
            name,
            {
                "conf": {
                    "baseurl": baseurl,
                    "enabled": enabled,
                    "extra_options": options or {},
                },
                "content_set": {"optional": optional},
            },
            ["x86_64", "aarch64"],
        )
        self.runtime.repos[name] = repo
        self.meta.config.enabled_repos.append(name)
        for arch in repo.arches:
            self.repodatas[f"{name}-{arch}"] = Repodata(f"{name}-{arch}", list(rpms))
        return repo

    def rpm(self, name="kernel-core", source="kernel-2-1.src.rpm", arch="x86_64"):
        """Create a binary with independently selectable source linkage and arch."""
        return Rpm(name, 0, "2", "checksum", 1, "package.rpm", source, "1", arch)

    async def issues(self):
        """Run the async image consistency consumer against the fixture build."""
        return await self.inspector.check_group_image_consistency(self.build, None)

    async def assert_conflict(self):
        """Require exactly one inherited-dependency conflict and return its details."""
        issues = await self.issues()
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY])
        return issues

    async def test_no_enabled_repos(self):
        """An image with no enabled repositories cannot obtain the expected RPM."""
        self.assertEqual(await self.issues(), [])
        self.loader.assert_not_awaited()

    async def test_relevant_expected_binary_in_any_enabled_repo(self):
        """Repository names and candidate tagging must not hide an eligible mismatch."""
        for repo_name in ("ose", "dedicated", "arbitrary-name"):
            with self.subTest(repo=repo_name):
                self.runtime.repos.clear()
                self.meta.config.enabled_repos = []
                self.add_repo(repo_name, [self.rpm()])
                await self.assert_conflict()
        self.inspector.brew_session.listTags.assert_not_called()

    async def test_rhel_only_and_dedicated_without_expected_kernel(self):
        """Older RHEL packages and unrelated dedicated packages do not prove eligibility."""
        self.add_repo("rhel", [self.rpm(source="kernel-1-1.src.rpm")])
        self.add_repo("dedicated", [self.rpm(name="ironic")])
        self.assertEqual(await self.issues(), [])

    async def test_unrelated_subpackage_or_wrong_source_or_arch_is_not_eligible(self):
        """Eligibility requires the installed binary, selected source build and matching arch."""
        self.add_repo(
            "packages",
            [self.rpm(name="kernel-devel"), self.rpm(source="kernel-3-1.src.rpm"), self.rpm(arch="aarch64")],
        )
        self.assertEqual(await self.issues(), [])

    async def test_noarch_binary_is_eligible(self):
        """An expected noarch binary is obtainable on an architecture-specific image."""
        self.add_repo("packages", [self.rpm(arch="noarch")])
        await self.assert_conflict()

    async def test_brew_archive_arches_are_not_deduplicated(self):
        """A binary present on either image architecture must retain the mismatch."""
        self.add_repo("packages", [self.rpm(arch="aarch64")])
        other_archive = MagicMock()
        other_archive.image_arch.return_value = "aarch64"
        other_archive.get_installed_rpm_dicts.return_value = [{"name": "kernel-core", "arch": "aarch64", "build_id": 1}]
        self.build.get_image_inspectors.return_value.append(other_archive)
        await self.assert_conflict()

    async def test_global_and_image_enablement(self):
        """Only repositories enabled both globally and by the image are queried."""
        self.add_repo("globally-disabled", [self.rpm()], enabled=False)
        self.add_repo("not-selected", [self.rpm()])
        self.meta.config.enabled_repos.remove("not-selected")
        self.add_repo("selected", [])
        self.assertEqual(await self.issues(), [])
        self.assertEqual([call.args[0] for call in self.loader.await_args_list], ["selected-x86_64"])

    def add_arch_limited_plashet_repo(self, rpms=()):
        """Enable a real aarch64-only plashet for a two-architecture image."""
        repo = Repo.from_repo_config(
            RepoConf(
                name="limited",
                type="plashet",
                plashet=PlashetRepo(
                    arches=["aarch64"],
                    source={
                        "type": "brew",
                        "from_tags": [{"name": self.delivery_tag, "product_version": "RHEL-9-OSE-4.16"}],
                    },
                ),
                content_set=ContentSet(optional=True),
            ),
            ["x86_64", "aarch64"],
            plashet_config=PlashetConfig(base_dir="test", plashet_dir="test", base_url="https://ocp-artifacts.invalid"),
        )
        self.assertEqual(repo.arches, ["aarch64"])
        self.runtime.repos[repo.name] = repo
        self.meta.config.enabled_repos.append(repo.name)
        self.repodatas["limited-aarch64"] = Repodata("limited-aarch64", list(rpms))
        other_archive = MagicMock()
        other_archive.image_arch.return_value = "aarch64"
        other_archive.get_installed_rpm_dicts.return_value = [{"name": "kernel-core", "arch": "aarch64", "build_id": 1}]
        self.build.get_image_inspectors.return_value.append(other_archive)

    async def test_arch_limited_plashet_without_expected_binary(self):
        """Unsupported image arches must not be requested when proving absence."""
        self.add_arch_limited_plashet_repo()
        self.assertEqual(await self.issues(), [])
        self.loader.assert_awaited_once()
        self.assertEqual(self.loader.await_args.args[0], "limited-aarch64")

    async def test_arch_limited_plashet_with_expected_binary(self):
        """An eligible binary on a supported arch must retain the conflict."""
        self.add_arch_limited_plashet_repo([self.rpm(arch="aarch64")])
        await self.assert_conflict()
        self.loader.assert_awaited_once()
        self.assertEqual(self.loader.await_args.args[0], "limited-aarch64")

    async def test_arch_limited_plashet_metadata_failure_propagates(self):
        """Skipping unsupported arches must not hide supported-arch fetch failures."""
        self.add_arch_limited_plashet_repo()
        self.loader.side_effect = RuntimeError("metadata unavailable")
        with self.assertRaisesRegex(RuntimeError, "metadata unavailable"):
            await self.issues()
        self.loader.assert_awaited_once()
        self.assertEqual(self.loader.await_args.args[0], "limited-aarch64")

    async def test_dedicated_repo_include_and_exclude_filters(self):
        """Dedicated repositories cannot provide packages removed by their filters."""
        for options in ({"exclude": "kernel*"}, {"includepkgs": "ironic*"}, {"exclude": "kernel*", "includepkgs": "*"}):
            with self.subTest(options=options):
                self.add_repo("dedicated", [self.rpm()], options=options)
                self.assertEqual(await self.issues(), [])

    async def test_consistent_or_irrelevant_cases_do_not_fetch_metadata(self):
        """Consistent builds and inapplicable external checks retain the no-I/O fast path."""
        self.add_repo("packages", [self.rpm()])
        self.build.get_all_installed_package_build_dicts.return_value = {"kernel": self.expected}
        self.assertEqual(await self.issues(), [])
        self.build.get_all_installed_package_build_dicts.return_value = {}
        self.assertEqual(await self.issues(), [])
        self.build.get_all_installed_package_build_dicts.return_value = {"kernel": self.installed}
        self.runtime.assembly_basis_event = None
        self.assertEqual(await self.issues(), [])
        self.runtime.assembly_basis_event = 123
        self.meta.config.check_external_packages = []
        self.assertEqual(await self.issues(), [])
        self.loader.assert_not_awaited()

    async def test_greater_equal_satisfied_does_not_fetch(self):
        """Only an unsatisfied minimum-version check needs eligibility metadata."""
        self.add_repo("packages", [self.rpm()])
        self.meta.config.check_external_packages[0]["condition"] = "greater_equal"
        self.build.get_all_installed_package_build_dicts.return_value = {
            "kernel": {"nvr": "kernel-3-1", "name": "kernel", "version": "3", "release": "1"}
        }
        self.assertEqual(await self.issues(), [])
        self.loader.assert_not_awaited()
        self.build.get_all_installed_package_build_dicts.return_value = {"kernel": self.installed}
        await self.assert_conflict()

    async def test_unknown_inventory_retains_conflict_without_fetch(self):
        """Missing or invalid installed binary identities cannot waive a mismatch."""
        self.add_repo("packages", [])
        for rpms in (
            [],
            [{"name": "kernel-core", "arch": "x86_64"}],
            [{"name": "kernel-core", "arch": "src", "build_id": 1}],
        ):
            with self.subTest(rpms=rpms):
                self.archive.get_installed_rpm_dicts.return_value = rpms
                await self.assert_conflict()
        self.loader.assert_not_awaited()

    async def test_missing_source_linkage_retains_conflict(self):
        """Ambiguous or malformed source RPM metadata must fail closed."""
        for source in (None, "", "malformed", "malformed.src.rpm", "path/kernel-2-1.src.rpm", "kernel-1:2-1.src.rpm"):
            with self.subTest(source=source):
                self.add_repo("packages", [self.rpm(source=source)])
                await self.assert_conflict()

    async def test_nosrc_source_build_is_eligible(self):
        """A nosrc source filename can identify the expected source build."""
        self.add_repo("packages", [self.rpm(source="kernel-2-1.nosrc.rpm")])
        await self.assert_conflict()

    async def test_metadata_failure_propagates(self):
        """A repository retrieval error must not become a successful consistency check."""
        self.add_repo("packages", [])
        self.loader.side_effect = RuntimeError("metadata unavailable")
        with self.assertRaisesRegex(RuntimeError, "metadata unavailable"):
            await self.issues()

    def metadata_http_error(self, status):
        """Build a real HTTP response error with usable request and status details."""
        url = URL("https://example.invalid/repo/repodata/repomd.xml")
        request = RequestInfo(url, "GET", CIMultiDictProxy(CIMultiDict()), url)
        return ClientResponseError(request, (), status=status, message="metadata unavailable")

    async def test_optional_repo_404_with_remaining_repos(self):
        """An absent optional repo must not hide eligible binaries in other real repos."""
        for available in (False, True):
            with self.subTest(available=available):
                missing = self.add_repo("a-missing")
                missing.get_repodata_threadsafe = AsyncMock(side_effect=self.metadata_http_error(404))
                self.add_repo("z-remaining", [self.rpm()] if available else [])
                if available:
                    await self.assert_conflict()
                else:
                    self.assertEqual(await self.issues(), [])
                self.assertEqual(missing.get_repodata_threadsafe.await_count, 1)
                missing.get_repodata_threadsafe.assert_awaited_with("x86_64")
                self.assertIn("z-remaining-x86_64", [call.args[0] for call in self.loader.await_args_list])

    async def test_optional_repo_404_is_only_repo(self):
        """A definitively absent sole optional repo proves the expected RPM unavailable."""
        missing = self.add_repo("missing")
        missing.get_repodata_threadsafe = AsyncMock(side_effect=self.metadata_http_error(404))
        self.assertTrue(
            await self.inspector._external_rpm_is_unavailable(self.build, self.installed, "kernel-2-1", None)
        )
        self.assertEqual(await self.issues(), [])
        self.loader.assert_not_awaited()

    async def test_optional_repo_404_without_request_url_propagates(self):
        repo = self.add_repo("missing")
        for request in (None, MagicMock(url=None), MagicMock(url=object())):
            with self.subTest(request=request):
                error = ClientResponseError(request, (), status=404)
                repo.get_repodata_threadsafe = AsyncMock(side_effect=error)
                with self.assertRaises(ClientResponseError) as raised:
                    await self.issues()
                self.assertIs(raised.exception, error)

    async def test_required_repo_404_propagates(self):
        """Required-repo 404s must propagate even when another repo has the expected RPM."""
        self.add_repo("a-available", [self.rpm()])
        required = self.add_repo("z-required", optional=False)
        error = self.metadata_http_error(404)
        required.get_repodata_threadsafe = AsyncMock(side_effect=error)
        with self.assertRaises(ClientResponseError) as raised:
            await self.issues()
        self.assertIs(raised.exception, error)

    async def test_optional_repo_non_404_failure_propagates(self):
        """Only HTTP 404 can waive an optional repo; other failures remain fail-closed."""
        self.add_repo("a-available", [self.rpm()])
        for error in (
            self.metadata_http_error(503),
            asyncio.TimeoutError("metadata timeout"),
            ClientConnectionError("metadata connection failed"),
            ValueError("invalid metadata"),
        ):
            with self.subTest(error=type(error).__name__):
                optional = self.add_repo("z-optional")
                optional.get_repodata_threadsafe = AsyncMock(side_effect=error)
                with self.assertRaises(type(error)) as raised:
                    await self.issues()
                self.assertIs(raised.exception, error)

    async def test_repo_metadata_cache_is_reused(self):
        """Repeated consistency checks reuse the repository's existing metadata cache."""
        self.add_repo("packages", [])
        self.assertEqual(await self.issues(), [])
        self.assertEqual(await self.issues(), [])
        self.loader.assert_awaited_once()

    async def test_optional_repo_wrapped_404_is_skipped(self):
        """Wrapped optional 404s preserve absence and availability checks in other repos."""
        for remaining in (None, False, True):
            with self.subTest(remaining=remaining):
                self.runtime.repos.clear()
                missing = self.add_repo("a-missing")
                attempt = Future(3)
                attempt.set_exception(self.metadata_http_error(404))
                missing.get_repodata_threadsafe = AsyncMock(side_effect=RetryError(attempt))
                if remaining is not None:
                    self.add_repo("z-remaining", [self.rpm()] if remaining else [])
                if remaining:
                    await self.assert_conflict()
                else:
                    self.assertEqual(await self.issues(), [])

    async def test_wrapped_metadata_failures_propagate(self):
        """Retry wrappers cannot waive required 404s or optional non-404 failures."""
        self.add_repo("a-available", [self.rpm()])
        for optional, error in (
            (False, self.metadata_http_error(404)),
            (True, self.metadata_http_error(503)),
            (True, asyncio.TimeoutError("metadata timeout")),
        ):
            with self.subTest(optional=optional, error=type(error).__name__):
                repo = self.add_repo("z-failing", optional=optional)
                attempt = Future(3)
                attempt.set_exception(error)
                repo.get_repodata_threadsafe = AsyncMock(side_effect=RetryError(attempt))
                with self.assertRaises(type(error)) as raised:
                    await self.issues()
                self.assertIs(raised.exception, error)

    async def test_inherited_override_with_external_only_repos_is_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        repo = self.add_repo("rhel-baseos")
        repo.is_plashet = False
        repo.plashet_source_tags = []
        self.assertEqual(await self.issues(), [])
        self.meta.logger.info.assert_called_once_with(
            "Skipping inherited override dependency conflict for %s: image %s enables no plashet connected to the delivery tag",
            "kernel",
            "image",
        )
        self.loader.assert_not_awaited()

    async def test_inherited_override_without_enabled_repos_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        await self.assert_conflict()
        self.loader.assert_not_awaited()

    async def test_inherited_override_with_matching_delivery_plashet_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        for tag in (self.delivery_tag, "rhaos-{MAJOR}.{MINOR}-rhel-9-candidate", "another-delivery-tag"):
            with self.subTest(tag=tag):
                self.runtime.repos.clear()
                self.meta.config.enabled_repos = []
                repo = self.add_repo("packages", baseurl="https://example.invalid/")
                repo.is_plashet = True
                repo.plashet_source_tags = [tag]
                issues = await self.assert_conflict()
                self.assertIn("assembly override dependencies NVR kernel-3-1", str(issues[0]))
        self.loader.assert_not_awaited()

    async def test_inherited_override_with_unrelated_plashet_is_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        repo = self.add_repo("rhel-9-server-ose-ironic-rpms")
        repo.is_plashet = True
        repo.plashet_source_tags = ["ironic-candidate"]
        self.assertEqual(await self.issues(), [])
        self.loader.assert_not_awaited()

    async def test_inherited_override_with_old_schema_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        repo = self.add_repo("rhel-baseos", baseurl="https://rhel.example.invalid/")
        self.assertIsNone(repo.is_plashet)
        await self.assert_conflict()
        self.loader.assert_not_awaited()

    async def test_non_delivered_override_with_external_repos_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        self.runtime.group_config.rpm_deliveries = []
        self.inspector = AssemblyInspector(self.runtime, MagicMock())
        self.inspector.get_group_rpm_build_dicts = MagicMock(return_value={})
        repo = self.add_repo("rhel-baseos")
        repo.is_plashet = False
        repo.plashet_source_tags = []
        await self.assert_conflict()
        self.loader.assert_not_awaited()

    async def test_member_override_with_external_repos_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = (
            {"kernel": "kernel-3-1"},
            {"kernel": "kernel-3-1"},
        )
        repo = self.add_repo("rhel-baseos", [self.rpm()], baseurl="https://rhel.example.invalid/")
        repo.is_plashet = False
        repo.plashet_source_tags = []
        issues = await self.assert_conflict()
        self.assertIn("assembly override dependencies NVR kernel-3-1", str(issues[0]))
        self.loader.assert_not_awaited()

    async def test_missing_member_override_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = (
            {"kernel": "kernel-3-1"},
            {"kernel": "kernel-3-1"},
        )
        self.build.get_all_installed_package_build_dicts.return_value = {}
        issues = await self.issues()
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.MISSING_INHERITED_DEPENDENCY])
        self.loader.assert_not_awaited()

    async def test_managed_rpm_mismatch_is_not_repo_gated(self):
        """ART-managed RPM policy remains independent of external repository availability."""
        self.meta.config.check_external_packages = []
        repo = self.add_repo("external")
        repo.is_plashet = False
        repo.plashet_source_tags = []
        self.inspector.get_group_rpm_build_dicts.return_value = {
            "kernel": {"package_name": "kernel", "nvr": "kernel-3-1"}
        }
        self.inspector._external_rpm_is_unavailable = AsyncMock(return_value=True)
        issues = await self.issues()
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED])
        self.inspector._external_rpm_is_unavailable.assert_not_awaited()

    async def test_rhcos_tag_logic_and_mandatory_checks_are_unchanged(self):
        """RHCOS keeps its tag checks, explicit pins and managed RPM policy unchanged."""
        tag = "rhaos-4.18-rhel-9-candidate"
        self.runtime.group_config = Model(
            {
                "vars": {"MAJOR": 4, "MINOR": 18, "RHCOS_EL_MAJOR": 9},
                "check_external_packages": [{"tag": tag, "name": "kernel", "condition": "match"}],
            }
        )
        self.runtime.get_group_config.return_value = Model({"dependencies": []})
        self.runtime.assembly_type = AssemblyTypes.STANDARD
        self.inspector.assembly_rhcos_config = Model({})
        self.inspector.get_external_rpm_build_dicts.return_value = {tag: {"kernel": self.expected}}
        self.inspector._external_rpm_is_unavailable = AsyncMock(side_effect=AssertionError("image-only policy"))
        rhcos = MagicMock()
        rhcos.get_rhel_base_version.return_value = 9
        rhcos.get_package_build_objects.return_value = {"kernel": self.installed}
        self.inspector.brew_session.listTags.return_value = [{"name": tag}]
        issues = await self.inspector.check_rhcos_issues(rhcos)
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY])
        self.inspector.brew_session.listTags.return_value = []
        self.assertEqual(await self.inspector.check_rhcos_issues(rhcos), [])
        self.runtime.get_group_config.return_value = Model({"dependencies": [{"el9": "kernel-3-1"}]})
        issues = await self.inspector.check_rhcos_issues(rhcos)
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY])
        self.runtime.get_group_config.return_value = Model({"dependencies": []})
        self.inspector.get_group_rpm_build_dicts.return_value = {
            "kernel": {"package_name": "kernel", "nvr": "kernel-3-1"}
        }
        issues = await self.inspector.check_rhcos_issues(rhcos)
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED])
        self.inspector._external_rpm_is_unavailable.assert_not_awaited()
        self.loader.assert_not_awaited()

    async def test_konflux_uses_installed_binaries_not_all_source_outputs(self):
        """Konflux checks installed binary identities conservatively across possible arches."""
        self.add_repo(
            "packages",
            [self.rpm(name="kernel-devel")],
            baseurl={
                "x86_64": "https://ocp-artifacts.example.invalid/repo/x86_64/",
                "aarch64": "https://ocp-artifacts.example.invalid/repo/aarch64/",
            },
        )
        build = MagicMock(spec=KonfluxBuildRecordInspector)
        build.get_image_meta.return_value = self.meta
        build.get_all_installed_package_build_dicts.return_value = {"kernel": self.installed}
        build.get_rhel_base_version.return_value = 9
        record = build.get_build_obj.return_value
        record.arches = ["amd64", "arm64"]
        record.installed_rpms = ["kernel-core-1-1"]
        finder = MagicMock()
        finder.get_rpms_in_pkg_build.return_value = [
            {"name": name, "version": "1", "release": "1", "arch": "x86_64"} for name in ("kernel-core", "kernel-devel")
        ]
        self.assertEqual(await self.inspector.check_group_image_consistency(build, finder), [])
        self.runtime.repos["packages"]._repodatas.clear()
        self.repodatas["packages-aarch64"] = Repodata("packages-aarch64", [self.rpm(arch="aarch64")])
        issues = await self.inspector.check_group_image_consistency(build, finder)
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY])
        record.installed_rpms = []
        self.runtime.repos["packages"]._repodatas.clear()
        self.loader.reset_mock()
        issues = await self.inspector.check_group_image_consistency(build, finder)
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY])
        self.loader.assert_not_awaited()
        record.installed_rpms = ["malformed"]
        with self.assertRaises(ValueError):
            await self.inspector.check_group_image_consistency(build, finder)

    def test_does_permit_all(self):
        """does_permit_all matches only wildcard-component permits and never IMPERMISSIBLE."""
        self.inspector._permits = Model(
            {
                "permits": [
                    {"code": "OUTDATED_RPMS_IN_STREAM_BUILD", "component": "*"},
                    {"code": "CONFLICTING_GROUP_RPM_INSTALLED", "component": "foo"},
                ]
            }
        ).permits
        self.assertTrue(self.inspector.does_permit_all(AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD))
        self.assertFalse(self.inspector.does_permit_all(AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED))
        self.assertFalse(self.inspector.does_permit_all(AssemblyIssueCode.MISMATCHED_SIBLINGS))
        self.assertFalse(self.inspector.does_permit_all(AssemblyIssueCode.IMPERMISSIBLE))

        self.inspector._permits = Model({"permits": [{"code": "*", "component": "*"}]}).permits
        self.assertTrue(self.inspector.does_permit_all(AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD))
        self.assertTrue(self.inspector.does_permit_all(AssemblyIssueCode.MISMATCHED_SIBLINGS))
        self.assertFalse(self.inspector.does_permit_all(AssemblyIssueCode.IMPERMISSIBLE))

        self.inspector._permits = Model({"permits": []}).permits
        self.assertFalse(self.inspector.does_permit_all(AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD))

    async def test_check_rhcos_issues_skips_non_latest_rpms_when_wildcard_permitted(self):
        """RHCOS skips find_non_latest_rpms when OUTDATED_RPMS_IN_STREAM_BUILD is permitted for '*'."""
        self.runtime.group_config = Model({"vars": {"MAJOR": 5, "MINOR": 1, "RHCOS_EL_MAJOR": 9}})
        self.runtime.get_group_config.return_value = Model({"dependencies": []})
        self.runtime.assembly_type = AssemblyTypes.STREAM
        self.inspector.assembly_rhcos_config = Model({})
        self.inspector.get_group_rpm_build_dicts.return_value = {}

        rhcos = MagicMock()
        rhcos.build_id = "51.98.20261210-0"
        rhcos.brew_arch = "x86_64"
        rhcos.get_rhel_base_version.return_value = 9
        rhcos.get_package_build_objects.return_value = {}
        rhcos.find_non_latest_rpms = AsyncMock(
            return_value=[("foo-0:1.0-1.el9.x86_64", "foo-0:1.1-1.el9.x86_64", "rhel-9-baseos")]
        )

        # Wildcard permit skips find_non_latest_rpms completely
        self.inspector._permits = Model(
            {"permits": [{"code": "OUTDATED_RPMS_IN_STREAM_BUILD", "component": "*"}]}
        ).permits
        issues = await self.inspector.check_rhcos_issues(rhcos)
        self.assertEqual(issues, [])
        rhcos.find_non_latest_rpms.assert_not_awaited()

        # Without a wildcard permit (e.g. only component-specific or no permit), the check still runs
        self.inspector._permits = Model(
            {"permits": [{"code": "OUTDATED_RPMS_IN_STREAM_BUILD", "component": "other-component"}]}
        ).permits
        issues = await self.inspector.check_rhcos_issues(rhcos)
        rhcos.find_non_latest_rpms.assert_awaited_once()
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD])

    async def test_art_rhcos_dependency_and_outdated_issues_use_image_identity(self):
        self.runtime.group_config = Model({'vars': {'MAJOR': 5, 'MINOR': 1, 'RHCOS_EL_MAJOR': 9}})
        self.runtime.get_group_config.return_value = Model({'dependencies': [{'el9': 'kernel-2-1'}]})
        self.runtime.assembly_type = AssemblyTypes.STREAM
        self.inspector.assembly_rhcos_config = Model({})
        self.inspector._rpm_deliveries = {}
        self.inspector._permits = Model({'permits': []}).permits
        image = MagicMock(build_id='old-rhcos-build-id', brew_arch='x86_64')
        image.get_rhel_base_version.return_value = 9
        image.get_package_build_objects.return_value = {'kernel': self.installed}
        image.find_non_latest_rpms = AsyncMock(return_value=[('kernel-1-1', 'kernel-2-1', 'rhel-9')])
        nvr = 'rhcos-node-image-container-5.1.0-20261223.assembly.stream.el9'

        issues = await self.inspector.check_rhcos_issues(image, component='rhcos-node-image', image_nvr=nvr)

        self.assertEqual(
            [issue.code for issue in issues],
            [
                AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY,
                AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD,
            ],
        )
        for issue in issues:
            self.assertEqual(issue.component, 'rhcos-node-image')
            self.assertIn(nvr, issue.msg)
            self.assertNotIn(image.build_id, issue.msg)

    async def test_external_rhcos_group_rpm_conflict_retains_build_id_and_architecture(self):
        self.runtime.group_config = Model({'vars': {'MAJOR': 5, 'MINOR': 0, 'RHCOS_EL_MAJOR': 9}})
        self.runtime.get_group_config.return_value = Model({})
        self.runtime.assembly_type = AssemblyTypes.STANDARD
        self.inspector.assembly_rhcos_config = Model({})
        self.inspector._rpm_deliveries = {}
        self.inspector.get_group_rpm_build_dicts.return_value = {
            'kernel': {'package_name': 'kernel', 'nvr': 'kernel-2-1'}
        }
        image = MagicMock(build_id='5.0.9.8.202612161011-0', brew_arch='aarch64')
        image.get_rhel_base_version.return_value = 9
        image.get_package_build_objects.return_value = {'kernel': self.installed}

        issues = await self.inspector.check_rhcos_issues(image)

        self.assertEqual(len(issues), 1)
        self.assertEqual(issues[0].component, 'rhcos')
        self.assertEqual(issues[0].code, AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED)
        self.assertIn('Expected 5.0.9.8.202612161011-0/aarch64 image', issues[0].msg)
