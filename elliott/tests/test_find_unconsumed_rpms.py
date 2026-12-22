import json
from unittest import TestCase
from unittest.mock import MagicMock, patch

from artcommonlib.model import Model
from elliottlib import rhcos
from elliottlib.cli.find_unconsumed_rpms import FindUnconsumedRpms


class TestFindUnconsumedRpms(TestCase):
    @patch('artcommonlib.rhcos.oc_image_info__cached')
    @patch('elliottlib.rhcos.exectools.cmd_assert')
    def test_pinned_rhcos_supports_modern_and_layered_build_labels(self, command, image_info):
        for labels, expected in [
            ({'version': 'legacy-build'}, 'legacy-build'),
            ({'org.opencontainers.image.version': 'modern-build'}, 'modern-build'),
            (
                {
                    'org.opencontainers.image.version': 'base-build',
                    'coreos.build.manifest-list-tag': '5.1-9.8-202612171000-node-image',
                },
                '5.1.9.8.202612171000-0',
            ),
        ]:
            with self.subTest(labels=labels):
                info = json.dumps({'config': {'architecture': 'amd64', 'config': {'Labels': labels}}})
                command.return_value = info, ''
                image_info.return_value = info

                self.assertEqual(rhcos.get_build_from_pullspec('quay.io/rhcos@sha256:pinned'), (expected, 'amd64'))

    @patch('elliottlib.cli.find_unconsumed_rpms.rhcos.get_rpms')
    @patch('elliottlib.cli.find_unconsumed_rpms.rhcos.get_build_from_pullspec')
    def test_all_pinned_rhcos_builds_contribute_rpms(self, get_build, get_rpms):
        runtime = MagicMock(
            assembly='rc.1',
            releases_config=Model(
                {
                    'releases': {
                        'rc.1': {
                            'assembly': {
                                'type': 'candidate',
                                'rhcos': {
                                    tag: {'images': {'x86_64': f'quay.io/rhcos:{build}'}}
                                    for tag, build in [
                                        ('node9', 'build9'),
                                        ('ext9', 'build9'),
                                        ('node10', 'build10'),
                                    ]
                                },
                            }
                        }
                    }
                }
            ),
            group_config=Model(
                {
                    'arches': ['x86_64'],
                    'rhcos': {
                        'payload_tags': [
                            {'name': 'node9', 'primary': True},
                            {'name': 'ext9'},
                            {'name': 'node10'},
                        ]
                    },
                }
            ),
        )
        runtime.get_major_minor.return_value = (5, 1)
        get_build.side_effect = lambda pullspec: (pullspec.rsplit(':', 1)[-1], 'amd64')
        get_rpms.side_effect = lambda _runtime, build, *_args: [(f'rpm-{build}', 0, '1', '1', 'x86_64')]
        koji = MagicMock()
        multicall = koji.multicall.return_value.__enter__.return_value

        FindUnconsumedRpms(runtime)._get_rhcos_rpms(koji)

        self.assertEqual(get_rpms.call_count, 2)
        for build in ('build9', 'build10'):
            get_rpms.assert_any_call(runtime, build, '5.1', 'x86_64')
            multicall.getRPM.assert_any_call(f'rpm-{build}-1-1.x86_64')

        get_build.side_effect = lambda _pullspec: ('build9', 'arm64')
        with self.assertRaisesRegex(ValueError, 'is not x86_64'):
            FindUnconsumedRpms(runtime)._get_rhcos_rpms(koji)

        get_build.side_effect = lambda _pullspec: ('build9', 'amd64')
        get_rpms.side_effect = None
        get_rpms.return_value = None
        with self.assertRaisesRegex(ValueError, 'Error getting rhcos rpms'):
            FindUnconsumedRpms(runtime)._get_rhcos_rpms(koji)

    @patch('elliottlib.cli.find_unconsumed_rpms.rhcos.get_rpms', return_value=[])
    @patch('elliottlib.cli.find_unconsumed_rpms.rhcos.latest_build_id', return_value='rhcos-build-id')
    def test_rhcos_rpm_lookup_uses_shared_container_configuration(self, latest_build, get_rpms):
        runtime = MagicMock(
            assembly='stream',
            releases_config=Model({'releases': {'stream': {'assembly': {'type': 'stream'}}}}),
            group_config=Model(
                {
                    'arches': ['x86_64'],
                    'rhcos': {'payload_tags': [{'name': 'custom-node', 'primary': True}]},
                }
            ),
        )
        runtime.get_major_minor.return_value = (5, 1)

        rpms = FindUnconsumedRpms(runtime)._get_rhcos_rpms(MagicMock())

        self.assertEqual(rpms, [])
        latest_build.assert_called_once_with(runtime, '5.1', 'x86_64')
        get_rpms.assert_called_once_with(runtime, 'rhcos-build-id', '5.1', 'x86_64')
