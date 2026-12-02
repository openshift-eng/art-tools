"""Regression coverage for bundle membership and layered-product installation defaults."""

import logging
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from artcommonlib.model import Model
from doozerlib import opm
from doozerlib.backend.konflux_fbc import KonfluxFbcRebaser
from doozerlib.backend.konflux_olm_bundler import KonfluxOlmBundleRebaser
from doozerlib.olm.bundle import OLMBundle
from parameterized import parameterized


class TestBundleChannelDefaults(unittest.TestCase):
    @parameterized.expand(
        [
            ('eso_both', ['stable-v1.1', 'stable-v1'], 'stable-v1', None, 'stable', 'stable-v1'),
            ('both_without_v', ['stable-1.1', 'stable-1'], 'stable-1', None, 'stable', 'stable-1'),
            ('external_default_without_v', ['stable-1.1'], 'stable-1', None, 'stable', 'stable-1'),
            ('eso_external_default', ['stable-v1.1'], 'stable-v1', None, 'stable', 'stable-v1'),
            ('external_multi_default', ['candidate', 'preview'], 'stable', None, 'stable', 'stable'),
            ('logging_undeclared', ['stable-6.3'], None, None, 'stable', 'stable-6.3'),
            ('quay', ['stable-3.18'], 'stable-3.18', None, 'stable', 'stable-3.18'),
            ('mta', ['stable-v8.2'], 'stable-v8.2', None, 'stable', 'stable-v8.2'),
            ('kueue', ['stable-v1.4'], 'stable-v1.4', None, 'stable', 'stable-v1.4'),
            ('zero_trust', ['stable-v1'], 'stable-v1', None, 'stable', 'stable-v1'),
            ('coo', ['fast', 'stable'], 'stable', None, 'stable', 'stable'),
            ('oadp', ['stable'], 'stable', None, 'stable', 'stable'),
            ('undeclared_multiple', ['fast', 'stable'], None, None, 'stable', 'fast'),
            ('undeclared_rolling_first', ['stable-v1', 'stable-v1.1'], None, None, 'stable', 'stable-v1'),
            ('override_default', ['stable-v1.1', 'stable-v1'], 'stable-v1', 'default', 'candidate', 'candidate'),
            ('override_extra', ['stable-v1.1', 'stable-v1'], 'stable-v1', 'extra', 'candidate', 'stable-v1'),
            ('single_override_default', ['stable-v1.1'], 'stable-v1', 'default', 'candidate', 'candidate'),
            ('single_override_extra', ['stable-v1.1'], 'stable-v1', 'extra', 'candidate', 'stable-v1'),
            ('override_already_listed', ['fast', 'stable'], 'fast', 'default', 'stable', 'stable'),
        ]
    )
    def test_brew_and_konflux_labels(self, name, channels, declared, mode, stable, expected_default):
        """Both builders preserve all listed channels and the same default precedence."""
        config = Model({'operator_channel_stable': mode, 'operator_stable_channel_name': stable})
        konflux = object.__new__(KonfluxOlmBundleRebaser)
        konflux._group_config = config
        brew = OLMBundle(runtime=SimpleNamespace(group_config=config), operator_nvr_or_dict={}, brew_session=Mock())
        brew.channel = channels[0]
        brew.channel_names = channels
        brew.package_default_channel = declared
        brew.package = name
        expected_channels = set(channels)
        if mode in ('default', 'extra'):
            expected_channels.add(stable)
        for tags in (
            konflux._get_operator_framework_tags(channels[0], name, channels, declared),
            brew.operator_framework_tags,
        ):
            self.assertEqual(tags['operators.operatorframework.io.bundle.channel.default.v1'], expected_default)
            self.assertEqual(
                set(tags['operators.operatorframework.io.bundle.channels.v1'].split(',')), expected_channels
            )

    @parameterized.expand(
        [
            ('eso_418', ['stable-v1', 'stable-v1.1'], 'stable-v1', 'stable-v1'),
            ('eso_419', ['stable-v1', 'stable-v1.1', 'stable-v1.2'], 'stable-v1', 'stable-v1'),
            ('eso_420', ['stable-v1', 'stable-v1.1', 'stable-v1.2', 'stable-v1.3'], 'stable-v1', 'stable-v1'),
            ('no_cross_major', ['stable-v1', 'stable-v2', 'stable-v2.1'], 'stable-v1', 'stable-v1'),
            ('rolling_without_v', ['stable-1', 'stable-1.1', 'stable-1.3'], 'stable-1', 'stable-1'),
            ('no_cross_major_without_v', ['stable-1', 'stable-2', 'stable-2.1'], 'stable-1', 'stable-1'),
            ('logging', ['stable-6.3', 'stable-6.4'], 'stable-6.3', 'stable-6.4'),
            ('logging_reverse_order', ['stable-6.4', 'stable-6.3'], 'stable-6.3', 'stable-6.4'),
            ('logging_with_rolling_major', ['stable-6', 'stable-6.3', 'stable-6.4'], 'stable-6.3', 'stable-6.4'),
            ('quay', ['stable-3.18', 'stable-3.19'], 'stable-3.18', 'stable-3.19'),
            ('mta', ['stable-v8.2', 'stable-v8.3'], 'stable-v8.2', 'stable-v8.3'),
            ('pinned_zero_rolling_first', ['stable-v1', 'stable-v1.0'], 'stable-v1.0', 'stable-v1.0'),
            ('pinned_zero_minor_first', ['stable-v1.0', 'stable-v1'], 'stable-v1.0', 'stable-v1.0'),
            ('pinned_zero_rolling_first_without_v', ['stable-1', 'stable-1.0'], 'stable-1.0', 'stable-1.0'),
            ('pinned_zero_minor_first_without_v', ['stable-1.0', 'stable-1'], 'stable-1.0', 'stable-1.0'),
            ('kueue', ['stable-v1.4', 'stable-v1.5'], 'stable-v1.4', 'stable-v1.5'),
            ('coo', ['fast', 'stable'], 'stable', 'stable'),
            ('legacy_major_family', ['release-5', 'release-6'], 'release-5', 'release-6'),
        ]
    )
    def test_catalog_default_policy(self, name, channels, incoming, expected):
        """Rolling policies stay exact while versioned minor families retain their protection."""
        self.assertEqual(KonfluxFbcRebaser._resolve_default_channel(channels, incoming), expected)


class TestEsoFbcDefaults(unittest.IsolatedAsyncioTestCase):
    async def test_rebase_all_ocp_targets(self):
        """ESO patches update every listed channel without changing the rolling default or newer head."""
        for target, head in [
            ('4.18', '1.1.1'),
            ('4.19', '1.2.1'),
            ('4.20', '1.3.0'),
            ('4.21', '1.3.0'),
            ('4.22', '1.3.0'),
        ]:
            for advertised in ('stable-v1.1', 'stable-v1.1,stable-v1'):
                with self.subTest(target=target, advertised=advertised), tempfile.TemporaryDirectory() as directory:
                    await self._check_rebase(Path(directory), target, head, advertised)

    async def test_missing_default_fails_before_writing(self):
        """A default outside the bundle membership must already exist in the catalog."""
        with tempfile.TemporaryDirectory() as directory:
            await self._check_rebase(Path(directory), '4.18', '1.1.1', 'stable-v1.1', missing_default=True)

    async def test_bootstrap_rejects_empty_unadvertised_default(self):
        """A first rebase must not write the empty rolling channel created by bootstrap."""
        with tempfile.TemporaryDirectory() as directory:
            await self._check_rebase(Path(directory), '4.18', '1.1.1', 'stable-v1.1', bootstrap=True)

    async def test_bootstrap_populates_both_advertised_channels(self):
        """Bootstrap succeeds when the bundle advertises and populates its default."""
        with tempfile.TemporaryDirectory() as directory:
            await self._check_rebase(Path(directory), '4.18', '1.1.1', 'stable-v1.1,stable-v1', bootstrap=True)

    async def test_existing_empty_default_fails_before_writing(self):
        """An existing empty default is no more valid than an empty bootstrapped one."""
        with tempfile.TemporaryDirectory() as directory:
            await self._check_rebase(Path(directory), '4.18', '1.1.1', 'stable-v1.1', empty_default=True)

    async def _check_rebase(
        self, root, target, head, advertised, missing_default=False, bootstrap=False, empty_default=False
    ):
        """Rebase a local ESO catalog with only external image and build operations mocked.

        :param root: Temporary FBC source directory
        :param target: OCP major/minor target
        :param head: Published rolling-channel head version
        :param advertised: Comma-separated bundle channel membership
        :param missing_default: Verify a missing rolling default fails without writing
        :param bootstrap: Start without a catalog file
        :param empty_default: Start with an empty rolling default channel
        """
        package = 'openshift-external-secrets-operator'
        old, new = f'{package}.v1.1.1', f'{package}.v1.1.2'
        entries = [{'name': old}]
        if head != '1.1.1':
            entries.append({'name': f'{package}.v{head}', 'replaces': old, 'skipRange': f'>=1.1.0 <{head}'})
        catalog = [
            {'schema': 'olm.package', 'name': package, 'defaultChannel': 'stable-v1.1'},
            {'schema': 'olm.channel', 'package': package, 'name': 'stable-v1.1', 'entries': [{'name': old}]},
            {'schema': 'olm.bundle', 'package': package, 'name': old, 'image': 'registry.example/old@sha256:abc'},
        ]
        if not missing_default:
            catalog.append(
                {
                    'schema': 'olm.channel',
                    'package': package,
                    'name': 'stable-v1',
                    'entries': [] if empty_default else entries,
                }
            )
        if head != '1.1.1':
            catalog.append(
                {
                    'schema': 'olm.channel',
                    'package': package,
                    'name': 'stable-v' + head.rsplit('.', 1)[0],
                    'entries': [{'name': f'{package}.v{head}'}],
                }
            )
        path = root / 'catalog' / package / 'catalog.yaml'
        if not bootstrap:
            path.parent.mkdir(parents=True)
            with path.open('w') as f:
                opm.yaml.dump_all(catalog, f)
        original = path.read_text() if path.exists() else None
        rebaser = KonfluxFbcRebaser(
            base_dir=root,
            group='external-secrets-1.1',
            assembly='stream',
            version='1.1.2',
            release='1',
            commit_message='test',
            push=False,
            fbc_repo='https://example.com/fbc.git',
            upcycle=False,
        )
        config = Model({'vars': {'MAJOR': 4, 'MINOR': int(target.split('.')[1]), 'FBC_ENABLE_MID_STREAM_REWIRE': True}})
        metadata = Mock()
        metadata.runtime.group_config = config
        metadata.distgit_key = 'external-secrets-operator'
        metadata.get_olm_bundle_delivery_repo_name.return_value = 'eso/bundle'
        build = SimpleNamespace(
            nvr='eso-bundle-1.1.2-1',
            image_pullspec='registry.example/bundle@sha256:abc',
            source_repo='https://example.com/eso',
            commitish='abc',
        )
        labels = {
            'name': package,
            'operators.operatorframework.io.bundle.channels.v1': advertised,
            'operators.operatorframework.io.bundle.channel.default.v1': 'stable-v1',
            'operators.operatorframework.io.bundle.package.v1': package,
            'operators.operatorframework.io.bundle.manifests.v1': 'manifests/',
        }
        blob = {'schema': 'olm.bundle', 'package': package, 'name': new, 'relatedImages': []}
        with (
            patch.object(
                rebaser,
                '_fetch_olm_bundle_image_info',
                AsyncMock(return_value={'config': {'config': {'Labels': labels}}}),
            ),
            patch.object(rebaser, '_fetch_olm_bundle_blob', AsyncMock(return_value=(new, package, blob))),
            patch.object(
                rebaser,
                '_load_csv_from_bundle',
                AsyncMock(return_value={'metadata': {'annotations': {'olm.skipRange': '>=1.1.1 <1.1.2'}}}),
            ),
            patch.object(rebaser, '_get_referenced_images', AsyncMock(return_value=[])),
            patch.object(rebaser, '_get_assembly_bundle_csv_info', AsyncMock(return_value=None)),
            patch('doozerlib.opm.generate_dockerfile', new_callable=AsyncMock),
            patch('doozerlib.backend.konflux_fbc.DockerfileParser'),
        ):
            if missing_default or empty_default or (bootstrap and 'stable-v1' not in advertised.split(',')):
                with self.assertRaisesRegex(ValueError, 'Default channel.*stable-v1.*(not found|has no bundles)'):
                    await rebaser._rebase_dir(
                        metadata, SimpleNamespace(local_dir=root), build, '1.1.2', '1', logging.getLogger(__name__)
                    )
                self.assertEqual(path.read_text() if path.exists() else None, original)
                return
            await rebaser._rebase_dir(
                metadata, SimpleNamespace(local_dir=root), build, '1.1.2', '1', logging.getLogger(__name__)
            )
        with path.open() as f:
            result = list(opm.yaml.load_all(f))
        self.assertEqual(result[0]['defaultChannel'], 'stable-v1')
        channels = {b['name']: b['entries'] for b in result if b['schema'] == 'olm.channel'}
        for name, members in channels.items():
            self.assertEqual(any(e['name'] == new for e in members), name in advertised.split(','))
        rolling = channels['stable-v1']
        replaced = {e['replaces'] for e in rolling if e.get('replaces')}
        expected_head = new if head == '1.1.1' and 'stable-v1' in advertised.split(',') else f'{package}.v{head}'
        self.assertEqual([e['name'] for e in rolling if e['name'] not in replaced], [expected_head])
        if head != '1.1.1' and 'stable-v1' in advertised.split(','):
            successor = next(e for e in rolling if e['name'] == f'{package}.v{head}')
            self.assertEqual(successor['replaces'], new)
            self.assertEqual(successor['skipRange'], f'>=1.1.0 <{head}')
