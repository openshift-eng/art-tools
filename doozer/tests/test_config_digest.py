import logging
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, patch

from artcommonlib.model import Model
from artcommonlib.variants import BuildVariant
from doozerlib.backend.rebaser import KonfluxRebaser
from doozerlib.cli.images_okd import OkdRebaseCli
from doozerlib.cli.scan_sources_konflux import ConfigScanSources
from doozerlib.image import ImageMetadata
from doozerlib.metadata import RebuildHintCode
from doozerlib.repos import Repo


def _image_config():
    return {
        'name': 'openshift/test-image',
        'base_only': True,
        'enabled_repos': ['rhel9'],
        'distgit': {'branch': 'rhaos-5.2-rhel-9'},
        'content': {'source': {'git': {'url': 'https://github.com/openshift/images'}}},
        'from': {'member': 'ocp-base', 'builder': [{'stream': 'golang'}]},
        'okd': {
            'distgit': {'branch': 'rhaos-5.2-rhel-10'},
            'from': {'stream': 'centos'},
            'content': {'source': {'modifications': [{'action': 'add', 'source': 'extra-file'}]}},
        },
    }


def _metadata(config, variant=BuildVariant.OKD, releases=None, clone_source=False, resolve_source=None):
    runtime = MagicMock()
    runtime.logger = logging.getLogger(__name__)
    runtime.variant = variant
    runtime.group = 'openshift-5.2'
    runtime.assembly = 'stream'
    runtime.assembly_basis_event = None
    runtime.source_resolver.resolve_source.side_effect = resolve_source
    runtime.group_config = Model({'canonical_builders_from_upstream': False})
    runtime.get_releases_config.return_value = Model(releases or {})
    runtime.get_major_minor_fields.return_value = (5, 2)
    runtime.streams = Model(
        {'golang': {'image': 'example.org/golang:1'}, 'centos': {'image': 'example.org/centos:stream10'}}
    )
    runtime.resolve_stream.side_effect = lambda name: runtime.streams[name]
    runtime.repos = {
        name: Repo(name, {'conf': {'baseurl': f'https://example.org/{name}'}, 'content_set': {}}, ['x86_64'])
        for name in ('rhel9', 'extra')
    }
    data = Model({'key': 'test-image', 'filename': 'test-image.yml', 'data': deepcopy(config)})
    return ImageMetadata(runtime, data, clone_source=clone_source)


def _digest(metadata):
    return metadata.calculate_config_digest(metadata.runtime.group_config, metadata.runtime.streams)


class TestConfigDigest(TestCase):
    def test_okd_digest_survives_rebase_transformations(self):
        for overrides in (True, False):
            with self.subTest(overrides=overrides):
                config = _image_config()
                if not overrides:
                    del config['okd']
                metadata = _metadata(config)
                declared = deepcopy(metadata.config.primitive())
                expected = _digest(metadata)
                cli = OkdRebaseCli(metadata.runtime, 'v5.2.0', '1', 'example.org/images', '', False)
                metadata.config = cli.get_okd_image_config(metadata)
                self.assertEqual(metadata.config.enabled_repos, [])
                if overrides:
                    self.assertEqual(metadata.config.distgit.branch, 'rhaos-5.2-rhel-10')
                    self.assertEqual(metadata.config['from'].primitive(), {'stream': 'centos'})
                transformed = deepcopy(metadata.config.primitive())

                self.assertEqual(_digest(metadata), expected)
                self.assertEqual(_digest(metadata), expected)
                self.assertEqual(metadata.config.primitive(), transformed)
                self.assertEqual(_digest(_metadata(declared)), expected)

    def test_okd_digest_captures_config_before_source_resolution(self):
        config = _image_config()
        expected = _digest(_metadata(config))

        def resolve_source(metadata):
            metadata.config['from'] = {'stream': 'centos'}
            metadata.config.content.source.modifications = [{'action': 'add', 'source': '/tmp/resolved-file'}]

        metadata = _metadata(config, clone_source=True, resolve_source=resolve_source)
        metadata.runtime.source_resolver.resolve_source.assert_called_once_with(metadata)
        self.assertEqual(metadata.config['from'].primitive(), {'stream': 'centos'})
        self.assertEqual(_digest(metadata), expected)

    def test_okd_override_changes_digest(self):
        config = _image_config()
        expected = _digest(_metadata(config))
        for field, replacement in (
            ('distgit', {'branch': 'rhaos-5.2-rhel-11'}),
            ('from', {'stream': 'golang'}),
            ('content', {'source': {'modifications': [{'action': 'add', 'source': 'different-file'}]}}),
        ):
            with self.subTest(field=field):
                changed = deepcopy(config)
                changed['okd'][field] = replacement
                self.assertNotEqual(_digest(_metadata(changed)), expected)

    def test_ocp_repository_selection_changes_okd_digest(self):
        config = _image_config()
        expected = _digest(_metadata(config))
        config['enabled_repos'] = ['extra']
        self.assertNotEqual(_digest(_metadata(config)), expected)

    def test_referenced_repository_definition_changes_okd_digest(self):
        metadata = _metadata(_image_config())
        expected = _digest(metadata)
        metadata.runtime.repos['rhel9'] = metadata.runtime.repos['extra']
        self.assertNotEqual(_digest(metadata), expected)

    def test_referenced_stream_pullspec_changes_okd_digest(self):
        for stream in ('golang', 'centos'):
            with self.subTest(stream=stream):
                metadata = _metadata(_image_config())
                expected = _digest(metadata)
                metadata.runtime.streams[stream].image = 'example.org/changed:2'
                self.assertNotEqual(_digest(metadata), expected)

    def test_okd_builder_stream_pullspec_changes_digest(self):
        config = _image_config()
        config['okd']['from'] = {'stream': 'golang', 'builder': [{'stream': 'centos'}]}
        metadata = _metadata(config)
        expected = _digest(metadata)
        metadata.runtime.streams.centos.image = 'example.org/centos:stream11'
        self.assertNotEqual(_digest(metadata), expected)

    def test_okd_repository_override_definition_changes_digest(self):
        config = _image_config()
        config['okd']['enabled_repos'] = ['extra']
        metadata = _metadata(config)
        expected = _digest(metadata)
        metadata.runtime.repos['extra'] = metadata.runtime.repos['rhel9']
        self.assertNotEqual(_digest(metadata), expected)

    def test_okd_digest_includes_assembly_overrides(self):
        config = _image_config()
        releases = {
            'releases': {
                'stream': {
                    'assembly': {
                        'members': {'images': [{'distgit_key': 'test-image', 'metadata': {'enabled_repos': ['extra']}}]}
                    }
                }
            }
        }
        metadata = _metadata(config, releases=releases)
        self.assertEqual(metadata.config.enabled_repos, ['extra', 'rhel9'])
        config['enabled_repos'] = ['extra', 'rhel9']
        self.assertEqual(_digest(metadata), _digest(_metadata(config)))

    def test_ocp_digest_ignores_okd_overrides(self):
        config = _image_config()
        expected = _digest(_metadata(config, BuildVariant.OCP))
        config['okd'] = {'from': {'stream': 'unknown'}, 'enabled_repos': ['unknown']}
        self.assertEqual(_digest(_metadata(config, BuildVariant.OCP)), expected)

    def test_ocp_digest_uses_current_config(self):
        metadata = _metadata(_image_config(), BuildVariant.OCP)
        expected = _digest(metadata)
        self.assertEqual(expected, 'sha256:c5f5ea684ce921d00d73f0afc852c140409ac31176566560ea9b84d397d793f8')
        metadata.config.enabled_repos = ['extra']
        self.assertEqual(_digest(metadata), 'sha256:be0dd4e6d066cfcfec657ffd8aa8d6e37e4b448984910924e8843035afde1341')


class TestOkdConfigDigestScan(IsolatedAsyncioTestCase):
    async def test_rebased_digest_does_not_retrigger_scan(self):
        config = _image_config()
        rebased = _metadata(config)
        cli = OkdRebaseCli(rebased.runtime, 'v5.2.0', '1', 'example.org/images', '', False)
        rebased.config = cli.get_okd_image_config(rebased)

        with TemporaryDirectory() as directory:
            rebaser = KonfluxRebaser(
                rebased.runtime, Path(directory), MagicMock(), 'unsigned', variant=BuildVariant.OKD
            )
            await rebaser._generate_config_digest(rebased, Path(directory))
            stored = (Path(directory) / '.oit/config_digest').read_text()

            for changed in (False, True):
                with self.subTest(changed=changed):
                    scan_config = deepcopy(config)
                    if changed:
                        scan_config['okd']['distgit']['branch'] = 'rhaos-5.2-rhel-11'
                    scanned = _metadata(scan_config)
                    runtime = scanned.runtime
                    runtime.data_dir = directory
                    runtime.image_metas.return_value = [scanned]
                    scanner = ConfigScanSources(runtime, '', MagicMock(), as_yaml=True, variant='okd')
                    scanner.latest_image_build_records_map = {'test-image': MagicMock()}
                    scanner.fetch_config_digest = AsyncMock(return_value=stored)
                    with patch('doozerlib.cli.scan_sources_konflux.exectools.cmd_gather', return_value=(0, '', '')):
                        await scanner.scan_for_config_changes(scanned)
                    self.assertEqual('test-image' in scanner.changing_image_names, changed)
                    if changed:
                        self.assertEqual(
                            scanner.assessment_code['containers/test-image+True'], RebuildHintCode.CONFIG_CHANGE
                        )
