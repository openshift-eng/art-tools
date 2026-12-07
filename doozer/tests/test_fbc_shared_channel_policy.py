"""Regression coverage for opt-in, per-catalog shared-channel membership."""

import copy
import logging
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from artcommonlib.model import Model
from doozerlib import opm
from doozerlib.backend.konflux_fbc import KonfluxFbcRebaser
from parameterized import parameterized


class TestSharedChannelLatestMinorOnly(unittest.IsolatedAsyncioTestCase):
    @parameterized.expand(
        [
            ('eso_418', {'target': (4, 18), 'head': '1.1.1', 'update_shared': True, 'expected_head': '1.1.2'}),
            ('eso_419', {}),
            ('eso_420', {'target': (4, 20), 'head': '1.3.0'}),
            ('eso_421', {'target': (4, 21), 'head': '1.3.0'}),
            ('eso_422', {'target': (4, 22), 'head': '1.3.0'}),
            ('reverse_order', {'reverse': True}),
            ('without_v', {'shared': 'stable-1'}),
            ('rewire_enabled', {'rewire': True}),
            ('repair_enabled', {'repair': True}),
            ('skips_graph', {'skips_graph': True}),
            (
                'skips_graph_without_policy',
                {'skips_graph': True, 'policy': False, 'update_shared': True, 'expected_head': '1.1.2'},
            ),
            ('assembly_insertion', {'assembly': True, 'assembly_blob': True}),
            (
                'assembly_without_policy',
                {
                    'assembly': True,
                    'assembly_blob': True,
                    'policy': False,
                    'head': '1.1.1',
                    'update_shared': True,
                    'expected_head': '1.1.2',
                },
            ),
            (
                'all_skipped_without_assembly_reference',
                {
                    'shared_only': True,
                    'minor_head': '1.1.2',
                    'assembly': True,
                    'assembly_blob': True,
                    'expect_assembly_blob': False,
                },
            ),
            ('v_prefix_operator', {'package': 'vault-operator'}),
            (
                'v_prefix_operator_same_minor',
                {'package': 'vault-operator', 'head': '1.1.1', 'update_shared': True, 'expected_head': '1.1.2'},
            ),
            (
                'only_shared_channel_skipped',
                {'shared_only': True, 'error': 'leaving no channel entry.*Advertise a minor-specific channel'},
            ),
            ('existing_unadvertised_membership', {'shared_only': True, 'minor_head': '1.1.2'}),
            ('new_minor', {'incoming': '1.3.0', 'update_shared': True, 'expected_head': '1.3.0'}),
            ('same_minor_patch', {'head': '1.1.1', 'update_shared': True, 'expected_head': '1.1.2'}),
            ('same_minor_backfill', {'head': '1.1.3', 'rewire': True, 'update_shared': True}),
            ('same_minor_backfill_without_rewire', {'head': '1.1.3', 'error': 'invalid downgrade edge'}),
            ('minor_specific_not_filtered', {'minor_head': '1.1.3', 'error': 'invalid downgrade edge'}),
            ('minor_specific_rewired', {'minor_head': '1.1.3', 'rewire': True}),
            ('absent_flag', {'policy': None, 'rewire': True, 'update_shared': True}),
            ('false_flag', {'policy': False, 'rewire': True, 'update_shared': True}),
            ('string_true', {'policy': 'true', 'rewire': True, 'update_shared': True}),
            ('string_false', {'policy': 'false', 'rewire': True, 'update_shared': True}),
            ('integer_true', {'policy': 1, 'rewire': True, 'update_shared': True}),
            ('absent_flag_without_rewire', {'policy': None, 'error': 'invalid downgrade edge'}),
            ('false_flag_without_rewire', {'policy': False, 'error': 'invalid downgrade edge'}),
            ('string_true_without_rewire', {'policy': 'true', 'error': 'invalid downgrade edge'}),
            ('other_family', {'shared': 'release-v1', 'rewire': True, 'update_shared': True}),
            (
                'openshift_group',
                {'group': 'openshift-4.19', 'update_shared': True, 'expected_heads': ['1.2.1', '1.1.2']},
            ),
        ]
    )
    async def test_catalog_membership(self, name, options):
        """Only explicit opt-in skips an older minor, without suppressing its pinned channel."""
        package = options.get('package', 'openshift-external-secrets-operator')
        shared = options.get('shared', 'stable-v1')
        head = options.get('head', '1.2.1')
        incoming = options.get('incoming', '1.1.2')
        minor = 'stable-v' + incoming.rsplit('.', 1)[0]
        old_name = package + '.v1.1.1'
        new_name = package + '.v' + incoming
        head_name = package + '.v' + head
        minor_head = package + '.v' + options.get('minor_head', '1.1.1')
        entries = [{'name': old_name}]
        if head_name != old_name:
            entries.append({'name': head_name, 'replaces': old_name, 'skipRange': '>=1.1.0 <' + head})
        if options.get('skips_graph'):
            entries[-1]['skips'] = [old_name]
            entries[-1].pop('replaces', None)
        catalog = [
            {'schema': 'olm.package', 'name': package, 'defaultChannel': shared},
            {'schema': 'olm.channel', 'package': package, 'name': shared, 'entries': entries},
            {
                'schema': 'olm.channel',
                'package': package,
                'name': minor,
                'entries': [{'name': minor_head}] if minor == 'stable-v1.1' else [],
            },
        ]
        for bundle in {old_name, head_name, minor_head}:
            catalog.append(
                {
                    'schema': 'olm.bundle',
                    'package': package,
                    'name': bundle,
                    'image': 'registry.example/bundle@sha256:abc',
                }
            )
        before = copy.deepcopy(catalog[1])
        variables = {'MAJOR': 4, 'MINOR': 19, 'FBC_ENABLE_MID_STREAM_REWIRE': options.get('rewire', False)}
        if options.get('policy', True) is not None:
            variables['FBC_SHARED_CHANNEL_LATEST_MINOR_ONLY'] = options.get('policy', True)
        metadata = Mock()
        metadata.runtime.group_config = Model({'vars': variables})
        metadata.distgit_key = 'external-secrets-operator'
        metadata.get_olm_bundle_delivery_repo_name.return_value = 'eso/bundle'
        build = SimpleNamespace(
            nvr='eso-bundle-' + incoming + '-1',
            image_pullspec='registry.example/bundle@sha256:def',
            source_repo='https://example.com/eso',
            commitish='abc',
        )
        advertised = [shared] if options.get('shared_only') else [shared, minor]
        if options.get('reverse'):
            advertised.reverse()
        labels = {
            'name': package,
            'operators.operatorframework.io.bundle.channels.v1': ','.join(advertised),
            'operators.operatorframework.io.bundle.channel.default.v1': shared,
            'operators.operatorframework.io.bundle.package.v1': package,
            'operators.operatorframework.io.bundle.manifests.v1': 'manifests/',
        }
        blob = {'schema': 'olm.bundle', 'name': new_name, 'package': package, 'relatedImages': []}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / 'catalog' / package / 'catalog.yaml'
            path.parent.mkdir(parents=True)
            with path.open('w') as f:
                opm.yaml.dump_all(catalog, f)
            original = path.read_text()
            rebaser = KonfluxFbcRebaser(
                base_dir=root,
                group=options.get('group', 'external-secrets-1.1'),
                assembly='stream',
                version=incoming,
                release='1',
                commit_message='test',
                push=False,
                fbc_repo='https://example.com/fbc.git',
                upcycle=False,
                ocp_version_override=options.get('target', (4, 19)),
                insert_missing_entry=options.get('repair', False),
            )
            logger = Mock(spec=logging.Logger)
            with (
                patch.object(
                    rebaser,
                    '_fetch_olm_bundle_image_info',
                    AsyncMock(return_value={'config': {'config': {'Labels': labels}}}),
                ),
                patch.object(rebaser, '_fetch_olm_bundle_blob', AsyncMock(return_value=(new_name, package, blob))),
                patch('doozerlib.backend.konflux_fbc.load_csv_from_bundle', AsyncMock(return_value={'metadata': {}})),
                patch.object(rebaser, '_get_referenced_images', AsyncMock(return_value=[])),
                patch.object(
                    rebaser,
                    '_get_assembly_bundle_csv_info',
                    AsyncMock(
                        return_value=SimpleNamespace(
                            csv_name=package + '.v1.1.0',
                            skip_range=None,
                            bundle_blob={
                                'schema': 'olm.bundle',
                                'name': package + '.v1.1.0',
                                'package': package,
                                'image': 'registry.example/assembly@sha256:abc',
                            }
                            if options.get('assembly_blob')
                            else None,
                        )
                        if options.get('assembly')
                        else None
                    ),
                ),
                patch('doozerlib.opm.generate_dockerfile', new_callable=AsyncMock),
                patch('doozerlib.backend.konflux_fbc.DockerfileParser'),
            ):
                if options.get('error'):
                    with self.assertRaisesRegex(IOError, options['error']):
                        await rebaser._rebase_dir(
                            metadata, SimpleNamespace(local_dir=root), build, incoming, '1', logger
                        )
                    self.assertEqual(path.read_text(), original)
                    return
                await rebaser._rebase_dir(metadata, SimpleNamespace(local_dir=root), build, incoming, '1', logger)
            with path.open() as f:
                result = list(opm.yaml.load_all(f))
            channels = {b['name']: b for b in result if b['schema'] == 'olm.channel'}
            if options.get('assembly_blob'):
                assembly_name = package + '.v1.1.0'
                self.assertEqual(
                    any(b['schema'] == 'olm.bundle' and b['name'] == assembly_name for b in result),
                    options.get('expect_assembly_blob', True),
                )
                self.assertEqual(
                    any(e['name'] == assembly_name for channel in channels.values() for e in channel['entries']),
                    options.get('expect_assembly_blob', True),
                )
            self.assertIn(new_name, [e['name'] for e in channels[minor]['entries']])
            update_shared = options.get('update_shared', False)
            self.assertEqual(new_name in [e['name'] for e in channels[shared]['entries']], update_shared)
            self.assertEqual(result[0]['defaultChannel'], shared)
            if not update_shared:
                self.assertEqual(channels[shared], before)
                skip_logs = [c for c in logger.info.call_args_list if 'Skipping bundle' in str(c)]
                self.assertEqual(len(skip_logs), 1)
                logged_names = [arg for arg in skip_logs[0].args if isinstance(arg, str)]
                self.assertIn(head_name, logged_names)
                self.assertIn(new_name, logged_names)
            else:
                replaced = {e.get('replaces') for e in channels[shared]['entries']}
                replaced.update(name for e in channels[shared]['entries'] for name in e.get('skips', []))
                heads = [e['name'] for e in channels[shared]['entries'] if e['name'] not in replaced]
                expected_head = package + '.v' + options.get('expected_head', head)
                expected_heads = (
                    [package + '.v' + v for v in options['expected_heads']]
                    if 'expected_heads' in options
                    else [expected_head]
                )
                self.assertEqual(heads, expected_heads)

    @parameterized.expand(
        [
            ('empty', [], False),
            ('ambiguous', [{'name': 'eso.v1.2.0'}, {'name': 'eso.v1.3.0'}], None),
            ('cycle', [{'name': 'eso.v1.2.0', 'replaces': 'eso.v1.2.0'}], None),
            ('unparseable', [{'name': 'eso.unknown'}], None),
            ('cross_major', [{'name': 'eso.v2.0.0'}], False),
            ('minor_specific', [{'name': 'eso.v1.2.0'}], False, 'stable-v1.1'),
            ('logging_minor', [{'name': 'eso.v6.4.0'}], False, 'stable-6.3', 'eso.v6.3.1'),
            ('non_versioned', [{'name': 'eso.v1.2.0'}], False, 'stable'),
        ]
    )
    def test_shared_head_validation(self, name, entries, expected, channel_name='stable-v1', incoming='eso.v1.1.2'):
        """The policy must not guess a shared head or silently skip malformed versions."""
        channel = {'name': channel_name, 'entries': entries}
        logger = Mock(spec=logging.Logger)
        if expected is None:
            with self.assertRaisesRegex(IOError, 'Cannot apply FBC_SHARED_CHANNEL_LATEST_MINOR_ONLY'):
                KonfluxFbcRebaser._should_skip_shared_channel_update(channel, incoming, logger)
        else:
            self.assertEqual(KonfluxFbcRebaser._should_skip_shared_channel_update(channel, incoming, logger), expected)
