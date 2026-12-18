import copy
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, Mock, patch

from artcommonlib.konflux.konflux_build_record import (
    KonfluxBuildOutcome,
    KonfluxBundleBuildRecord,
    KonfluxFbcBuildRecord,
)
from artcommonlib.model import Model
from artcommonlib.util import KubeCondition
from dockerfile_parse import DockerfileParser
from doozerlib import opm
from doozerlib.backend.konflux_client import ECVerificationResult, KonfluxClient
from doozerlib.backend.konflux_fbc import KonfluxFbcBuildError, get_target_fbc_arches
from doozerlib.backend.konflux_fbc_merge import (
    LayeredFbcInput,
    LayeredFbcMerger,
    merge_layered_catalogs,
)
from doozerlib.backend.pipelinerun_utils import PipelineRunInfo
from parameterized import parameterized

from conftest import subprocess_calls_legit

pytestmark = subprocess_calls_legit(
    "LayeredFbcMerger validates group/branch names via validate_git_group_name/validate_git_branch, "
    "which shell out to real `git check-ref-format` on short fixture strings; no network"
)

BUNDLE_DIGEST = 'sha256:' + 'b' * 64


def package(name='quay', default='stable-3.17'):
    return {'schema': 'olm.package', 'name': name, 'defaultChannel': default}


def channel(name, entries, pkg='quay'):
    return {'schema': 'olm.channel', 'package': pkg, 'name': name, 'entries': entries}


def bundle(name, pkg='quay'):
    return {'schema': 'olm.bundle', 'package': pkg, 'name': name, 'image': f'registry.example/{name}@{BUNDLE_DIGEST}'}


def source(version, catalog, channels=None, pkg='quay'):
    return LayeredFbcInput(
        record=KonfluxFbcBuildRecord(
            name=f'{pkg}-operator-fbc',
            group=f'quay-{version}',
            version=f'{version}.1',
            release='1.ocp4.20',
            nvr=f'{pkg}-operator-fbc-{version}.1-1.ocp4.20',
            image_pullspec='quay.io/test/fbc@sha256:' + 'a' * 64,
            bundle_nvrs=[f'{pkg}-operator-bundle-container-{version}.1-1'],
            rebase_repo_url='https://github.com/openshift-priv/art-fbc',
            rebase_commitish='b' * 40,
        ),
        bundle=KonfluxBundleBuildRecord(
            nvr=f'{pkg}-operator-bundle-container-{version}.1-1',
            bundle_csv_name=f'{pkg}.v{version}.1',
            image_pullspec=f'quay.io/test/{pkg}-bundle@{BUNDLE_DIGEST}',
        ),
        package=pkg,
        channels=channels or (f'stable-{version}',),
        catalog=catalog,
        group_revision='c' * 40,
        csv_name=f'{pkg}.v{version}.1',
    )


class TestMergeLayeredCatalogs(unittest.TestCase):
    def setUp(self):
        self.baseline = [
            package(),
            channel('stable-3.17', [{'name': 'quay.v3.17.0'}]),
            bundle('quay.v3.17.0'),
            package('other', 'stable'),
            channel('stable', [{'name': 'other.v1'}], 'other'),
            bundle('other.v1', 'other'),
        ]
        self.first = source(
            '3.17',
            [
                package(),
                channel(
                    'stable-3.17', [{'name': 'quay.v3.17.0'}, {'name': 'quay.v3.17.1', 'replaces': 'quay.v3.17.0'}]
                ),
                bundle('quay.v3.17.0'),
                bundle('quay.v3.17.1'),
            ],
        )
        self.second = source(
            '3.18',
            [
                package(default='stable-3.18'),
                channel('stable-3.17', [{'name': 'quay.v3.17.0'}]),
                bundle('quay.v3.17.0'),
                channel('stable-3.18', [{'name': 'quay.v3.18.1'}]),
                bundle('quay.v3.18.1'),
            ],
        )

    def test_preserves_updates_and_shared_history_independent_of_order(self):
        original = copy.deepcopy(self.baseline)
        result = merge_layered_catalogs(self.baseline, [self.first, self.second])
        self.assertEqual(result, merge_layered_catalogs(self.baseline, [self.second, self.first]))
        self.assertEqual(self.baseline, original)
        self.assertEqual(len([blob for blob in result if blob['schema'] == 'olm.package']), 1)
        self.assertEqual(
            {blob['name'] for blob in result if blob['schema'] == 'olm.bundle'},
            {'quay.v3.17.0', 'quay.v3.17.1', 'quay.v3.18.1'},
        )
        self.assertEqual(
            next(blob for blob in result if blob['schema'] == 'olm.package')['defaultChannel'], 'stable-3.18'
        )

    def test_preserves_unsupplied_production_channel(self):
        result = merge_layered_catalogs(self.baseline, [self.second])
        self.assertIn(self.baseline[1], result)
        self.assertIn(self.baseline[2], result)

    @parameterized.expand([('with_v', 'stable-v1'), ('without_v', 'stable-1')])
    def test_preserves_rolling_default_with_minor_specific_update(self, name, rolling):
        """A rolling package default does not add the patch to an unsupplied channel."""
        rolling_channel = channel(rolling, [{'name': 'quay.v3.17.0'}])
        self.baseline[0]['defaultChannel'] = rolling
        self.first.catalog[0]['defaultChannel'] = rolling
        self.baseline.append(rolling_channel)
        self.first.catalog.append(copy.deepcopy(rolling_channel))
        result = merge_layered_catalogs(self.baseline, [self.first])
        self.assertEqual(next(b for b in result if b['schema'] == 'olm.package')['defaultChannel'], rolling)
        self.assertIn(rolling_channel, result)

    @parameterized.expand([('with_v', 'stable-v1'), ('without_v', 'stable-1')])
    def test_missing_rolling_default_fails(self, name, rolling):
        """Do not substitute a minor-specific default for a missing rolling channel."""
        self.baseline[0]['defaultChannel'] = rolling
        self.first.catalog[0]['defaultChannel'] = rolling
        with self.assertRaisesRegex(ValueError, 'Ambiguous default channel'):
            merge_layered_catalogs(self.baseline, [self.first])

    @parameterized.expand([('with_v', 'stable-v1'), ('without_v', 'stable-1')])
    def test_restores_rolling_default_from_minor_pinned_baseline(self, name, rolling):
        """Unanimous incoming rolling defaults can repair the old minor-pinning behavior."""
        for previous in (f'{rolling}.1', f'{rolling}.3'):
            with self.subTest(previous=previous):
                baseline = copy.deepcopy(self.baseline)
                baseline[0]['defaultChannel'] = previous
                baseline.extend(
                    [
                        channel(previous, [{'name': 'quay.v3.17.0'}]),
                        channel(rolling, [{'name': 'quay.v3.17.0'}]),
                    ]
                )
                first, second = copy.deepcopy((self.first, self.second))
                first.catalog[0]['defaultChannel'] = rolling
                second.catalog[0]['defaultChannel'] = rolling
                for inputs in ([first], [first, second], [second, first]):
                    result = merge_layered_catalogs(baseline, inputs)
                    self.assertEqual(next(b for b in result if b['schema'] == 'olm.package')['defaultChannel'], rolling)
                    self.assertIn(baseline[-1], result)
                self.assertEqual(baseline[0]['defaultChannel'], previous)

    @parameterized.expand([('with_v', 'stable-v1'), ('without_v', 'stable-1')])
    def test_conflicting_incoming_defaults_still_fail_during_migration(self, name, rolling):
        """A repair must not hide disagreement between incoming release defaults."""
        self.baseline[0]['defaultChannel'] = f'{rolling}.1'
        self.baseline.extend(
            [
                channel(f'{rolling}.1', [{'name': 'quay.v3.17.0'}]),
                channel(rolling, [{'name': 'quay.v3.17.0'}]),
            ]
        )
        self.first.catalog[0]['defaultChannel'] = rolling
        self.second.catalog[0]['defaultChannel'] = f'{rolling}.1'
        with self.assertRaisesRegex(ValueError, 'Ambiguous incoming default'):
            merge_layered_catalogs(self.baseline, [self.first, self.second])

    @parameterized.expand([('with_v', 'stable-v1'), ('without_v', 'stable-1')])
    def test_rolling_and_zero_minor_conflict_in_either_channel_order(self, name, rolling):
        """Equal normalized versions must not hide distinct incoming update policies."""
        for names in ((rolling, f'{rolling}.0'), (f'{rolling}.0', rolling)):
            with self.subTest(names=names):
                baseline = copy.deepcopy(self.baseline)
                baseline[0]['defaultChannel'] = f'{rolling}.0'
                baseline.extend(channel(name, [{'name': 'quay.v3.17.0'}]) for name in names)
                first, second = copy.deepcopy((self.first, self.second))
                first.catalog[0]['defaultChannel'] = rolling
                second.catalog[0]['defaultChannel'] = f'{rolling}.0'
                for inputs in ([first, second], [second, first]):
                    with self.assertRaisesRegex(ValueError, 'Ambiguous incoming default'):
                        merge_layered_catalogs(baseline, inputs)

    @parameterized.expand([('with_v', 'stable-v1'), ('without_v', 'stable-1')])
    def test_rolling_migration_does_not_override_unrelated_baseline(self, name, rolling):
        """Cross-major and unrelated baseline policies still require an explicit decision."""
        for previous in (f'{rolling[:-1]}2.1', 'candidate'):
            with self.subTest(previous=previous):
                baseline = copy.deepcopy(self.baseline)
                baseline[0]['defaultChannel'] = previous
                baseline.extend(
                    [
                        channel(previous, [{'name': 'quay.v3.17.0'}]),
                        channel(rolling, [{'name': 'quay.v3.17.0'}]),
                    ]
                )
                self.first.catalog[0]['defaultChannel'] = rolling
                with self.assertRaisesRegex(ValueError, 'Ambiguous default'):
                    merge_layered_catalogs(baseline, [self.first])

    @parameterized.expand([('with_v', 'stable-v1'), ('without_v', 'stable-1')])
    def test_empty_rolling_default_fails(self, name, rolling):
        """A default channel must have entries even if it exists in production."""
        self.baseline[0]['defaultChannel'] = rolling
        self.baseline.append(channel(rolling, []))
        self.first.catalog[0]['defaultChannel'] = rolling
        with self.assertRaisesRegex(ValueError, 'Default channel.*has no bundles'):
            merge_layered_catalogs(self.baseline, [self.first])

    def test_multiple_operators_preserve_independent_history_and_defaults(self):
        other = source(
            '3.18',
            [
                package('other', 'stable'),
                channel('stable', [{'name': 'other.v1'}, {'name': 'other.v3.18.1', 'replaces': 'other.v1'}], 'other'),
                bundle('other.v1', 'other'),
                bundle('other.v3.18.1', 'other'),
            ],
            channels=('stable',),
            pkg='other',
        )
        third = source(
            '3.19',
            [
                package('third', 'stable'),
                channel('stable', [{'name': 'third.v3.19.1'}], 'third'),
                bundle('third.v3.19.1', 'third'),
            ],
            channels=('stable',),
            pkg='third',
        )
        baseline = self.baseline + [
            package('unselected', 'stable'),
            channel('stable', [{'name': 'unselected.v1'}], 'unselected'),
            bundle('unselected.v1', 'unselected'),
        ]
        inputs = [self.first, self.second, other, third]
        result = merge_layered_catalogs(baseline, inputs)
        self.assertEqual(result, merge_layered_catalogs(baseline, list(reversed(inputs))))
        self.assertEqual(
            {blob['name']: blob['defaultChannel'] for blob in result if blob['schema'] == 'olm.package'},
            {'quay': 'stable-3.18', 'other': 'stable', 'third': 'stable'},
        )
        self.assertEqual(
            {blob['name'] for blob in result if blob['schema'] == 'olm.bundle'},
            {'quay.v3.17.0', 'quay.v3.17.1', 'quay.v3.18.1', 'other.v1', 'other.v3.18.1', 'third.v3.19.1'},
        )
        self.assertEqual(
            next(blob for blob in result if blob['schema'] == 'olm.channel' and blob['package'] == 'other')['entries'],
            [{'name': 'other.v1'}, {'name': 'other.v3.18.1', 'replaces': 'other.v1'}],
        )

    def test_empty_inputs_fail(self):
        with self.assertRaisesRegex(ValueError, 'at least one operator package'):
            merge_layered_catalogs(self.baseline, [])

    def test_missing_selected_csv_name_fails(self):
        self.first.csv_name = ''
        with self.assertRaisesRegex(ValueError, 'no selected CSV name'):
            merge_layered_catalogs(self.baseline, [self.first])

    def test_stale_catalog_missing_requested_csv_fails(self):
        self.first.csv_name = 'quay.v3.17.2'
        with self.assertRaisesRegex(ValueError, 'missing bundle quay/quay.v3.17.2 for selected CSV'):
            merge_layered_catalogs(self.baseline, [self.first])

    def test_selected_csv_must_belong_to_expected_package(self):
        self.first.catalog[-1]['package'] = 'other'
        with self.assertRaisesRegex(ValueError, 'missing bundle quay/quay.v3.17.1 for selected CSV'):
            merge_layered_catalogs(self.baseline, [self.first])

    def test_selected_bundle_digest_allows_delivery_repository_rewrite(self):
        result = merge_layered_catalogs(self.baseline, [self.first])
        selected = next(blob for blob in result if blob.get('name') == self.first.csv_name)
        self.assertNotEqual(selected['image'].split('@', 1)[0], self.first.bundle.image_pullspec.split('@', 1)[0])
        self.assertEqual(selected['image'].split('@', 1)[1], self.first.bundle.image_pullspec.split('@', 1)[1])

    def test_selected_bundle_digest_must_match_fbc(self):
        self.first.catalog[-1]['image'] = 'registry.example/quay@sha256:' + 'a' * 64
        with self.assertRaisesRegex(ValueError, 'does not match selected bundle'):
            merge_layered_catalogs(self.baseline, [self.first])

    def test_selected_csv_must_appear_in_every_declared_channel(self):
        self.first.channels = ('stable-3.17', 'candidate')
        self.first.catalog.append(channel('candidate', [{'name': 'quay.v3.17.0'}]))
        with self.assertRaisesRegex(ValueError, 'selected CSV quay.v3.17.1 is missing from channel quay/candidate'):
            merge_layered_catalogs(self.baseline, [self.first])

    def test_selected_csv_can_appear_in_multiple_channels(self):
        self.first.channels = ('stable-3.17', 'candidate')
        self.first.catalog.append(channel('candidate', [{'name': 'quay.v3.17.1'}]))
        result = merge_layered_catalogs(self.baseline, [self.first])
        self.assertIn(self.first.catalog[-1], result)

    def test_overlapping_channel_owners_fail(self):
        with self.assertRaisesRegex(ValueError, 'updated by both'):
            merge_layered_catalogs(self.baseline, [self.first, self.first])

    def test_stale_input_cannot_remove_published_entries(self):
        self.baseline[1]['entries'].append({'name': 'quay.v3.17.2', 'replaces': 'quay.v3.17.0'})
        self.baseline.append(bundle('quay.v3.17.2'))
        with self.assertRaisesRegex(ValueError, 'stale channel'):
            merge_layered_catalogs(self.baseline, [self.first])

    @parameterized.expand([('historical_csv', 2), ('selected_csv', 3)])
    def test_preserves_published_bundle_with_matching_csv_and_digest(self, name, catalog_index):
        incoming = self.first.catalog[catalog_index]
        if catalog_index == 3:
            self.baseline.extend([copy.deepcopy(incoming), channel('candidate', [{'name': incoming['name']}])])
        published = next(
            blob for blob in self.baseline if blob['schema'] == 'olm.bundle' and blob['name'] == incoming['name']
        )
        published['properties'] = [
            {'type': 'olm.csv.metadata', 'value': {'annotations': {'createdAt': '2021-04-23T10:04:00+00:00'}}}
        ]
        incoming['properties'] = [
            {'type': 'olm.csv.metadata', 'value': {'annotations': {'createdAt': '2021-04-23 10:04:00+00:00'}}}
        ]
        original_baseline = copy.deepcopy(self.baseline)
        original_catalog = copy.deepcopy(self.first.catalog)

        result = merge_layered_catalogs(self.baseline, [self.first])

        matches = [blob for blob in result if blob['schema'] == 'olm.bundle' and blob['name'] == incoming['name']]
        self.assertEqual(matches, [published])
        self.assertIn(self.first.catalog[1], result)
        self.assertIn(
            self.first.catalog[3]['name'], {blob['name'] for blob in result if blob['schema'] == 'olm.bundle'}
        )
        self.assertEqual(self.baseline, original_baseline)
        self.assertEqual(self.first.catalog, original_catalog)

    def test_preserves_published_bundle_when_repository_changes_but_digest_matches(self):
        self.first.catalog[2]['image'] = f'quay.io/mirror/quay-bundle@{BUNDLE_DIGEST}'

        result = merge_layered_catalogs(self.baseline, [self.first])

        self.assertIn(self.baseline[2], result)
        self.assertNotIn(self.first.catalog[2], result)

    @parameterized.expand(
        [
            ('different_digest', f'registry.example/quay@{BUNDLE_DIGEST}', 'registry.example/quay@sha256:' + 'a' * 64),
            ('unpinned_source', f'registry.example/quay@{BUNDLE_DIGEST}', 'registry.example/quay:latest'),
            ('unpinned_production', 'registry.example/quay:latest', f'registry.example/quay@{BUNDLE_DIGEST}'),
            ('both_unpinned', 'registry.example/quay:published', 'registry.example/quay:incoming'),
            ('invalid_digests', 'registry.example/quay@sha256:abc', 'registry.example/quay@sha256:def'),
        ]
    )
    def test_conflicting_bundle_fails(self, name, published_image, incoming_image):
        self.baseline[2]['image'] = published_image
        self.first.catalog[2]['image'] = incoming_image
        with self.assertRaisesRegex(ValueError, 'conflicting bundle'):
            merge_layered_catalogs(self.baseline, [self.first])

    def test_conflicting_unpublished_bundle_metadata_still_fails(self):
        shared = copy.deepcopy(self.first.catalog[3])
        shared['properties'] = [{'type': 'olm.csv.metadata', 'value': {'annotations': {'description': 'changed'}}}]
        self.second.catalog.extend([shared])
        self.second.catalog[3]['entries'].append({'name': shared['name']})

        with self.assertRaisesRegex(ValueError, 'conflicting bundle quay/quay.v3.17.1'):
            merge_layered_catalogs(self.baseline, [self.first, self.second])

    def test_missing_bundle_fails(self):
        self.first.catalog.pop()
        with self.assertRaisesRegex(ValueError, 'missing bundle'):
            merge_layered_catalogs(self.baseline, [self.first])

    def test_missing_owned_channel_fails(self):
        self.first.channels = ('nonexistent',)
        with self.assertRaisesRegex(ValueError, 'missing channel'):
            merge_layered_catalogs(self.baseline, [self.first])

    def test_ambiguous_default_fails(self):
        self.second.catalog[0]['defaultChannel'] = 'candidate'
        with self.assertRaisesRegex(ValueError, 'Ambiguous default'):
            merge_layered_catalogs(self.baseline, [self.second])

    def test_new_package_bootstrap(self):
        result = merge_layered_catalogs([], [self.first])
        self.assertEqual(len(result), 4)


class TestLayeredFbcMerger(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.runtime = SimpleNamespace(
            product='quay',
            group='quay-3.18',
            assembly='stream',
            working_dir=self.temp.name,
            data_path='https://github.com/openshift-eng/ocp-build-data',
            group_config=Model({'arches': ['x86_64'], 'konflux': {'build_attempts': 2}}),
        )
        with (
            patch('doozerlib.backend.konflux_fbc_merge.KonfluxDb', side_effect=[Mock(), Mock()]),
            patch('doozerlib.backend.konflux_fbc.KonfluxClient.from_kubeconfig'),
        ):
            self.merger = LayeredFbcMerger(
                runtime=self.runtime,
                target_version='4.20',
                registry_auth=None,
                konflux_namespace='art-quay-tenant',
                konflux_kubeconfig=None,
                dry_run=True,
            )
        self.merger.inputs = [source('3.18', [package()])]
        self.merger.catalog = self.merger.inputs[0].catalog
        self.merger._set_product_identity()
        self.merger.provenance = {'production_index': 'registry.example/index@sha256:abc'}
        self.merger._build_arches = ['x86_64']
        lookup_patch = patch('doozerlib.backend.konflux_fbc_merge.get_target_fbc_arches', new_callable=AsyncMock)
        self.arch_lookup = lookup_patch.start()
        self.arch_lookup.return_value = ['x86_64']
        self.addCleanup(lookup_patch.stop)
        baseline_patch = patch('doozerlib.backend.konflux_fbc_merge.opm.render_packages', new_callable=AsyncMock)
        self.baseline_render = baseline_patch.start()
        self.baseline_render.return_value = []
        self.addCleanup(baseline_patch.stop)
        validate_patch = patch('doozerlib.backend.konflux_fbc_merge.opm.validate', new_callable=AsyncMock)
        self.catalog_validate = validate_patch.start()
        self.addCleanup(validate_patch.stop)

    async def test_prepares_release_labels_and_provenance(self):
        directory = Path(self.temp.name)
        (directory / 'catalog').mkdir()
        (directory / 'catalog' / 'catalog.yaml').write_text('')
        (directory / 'catalog.Dockerfile').write_text('FROM scratch\n')
        repo = SimpleNamespace(local_dir=directory)
        await self.merger._prepare_source(repo)
        dfp = DockerfileParser(str(directory / 'catalog.Dockerfile'))
        self.assertEqual(dfp.labels['com.redhat.art.nvr'], self.merger.nvr)
        self.assertEqual(dfp.envs['__doozer_group'], 'quay-3.18')
        self.assertEqual(dfp.envs['__doozer_bundle_nvrs'], self.merger.inputs[0].bundle.nvr)
        self.assertEqual(dfp.labels['com.redhat.art.name'], 'quay-fbc-unified')
        self.assertEqual(json.loads((directory / 'unified-provenance.json').read_text()), self.merger.provenance)
        self.assertEqual(self.merger.get_application_name('quay-3.18'), 'quay-fbc-unified')
        self.assertTrue((directory / 'catalog' / 'quay' / 'catalog.yaml').is_file())
        self.assertFalse((directory / 'catalog' / 'catalog.yaml').exists())

    def _existing_source(self):
        directory = self.merger.working_dir
        directory.mkdir(parents=True)
        (directory / 'catalog').mkdir()
        (directory / 'catalog' / 'catalog.yaml').write_text('manually corrected catalog\n')
        (directory / '.tekton').mkdir()
        (directory / '.tekton' / 'images-mirror-set.yaml').write_text('existing mirrors\n')
        dfp = DockerfileParser(str(directory / 'catalog.Dockerfile'))
        dfp.content = 'FROM scratch\n'
        dfp.labels = {
            'com.redhat.art.name': self.merger.name,
            'com.redhat.art.nvr': f'{self.merger.name}-4.20-20261028010000.ocp4.20',
        }
        dfp.envs = {
            '__doozer_group': self.runtime.group,
            '__doozer_version': '4.20',
            '__doozer_release': '20261028010000.ocp4.20',
            '__doozer_bundle_nvrs': self.merger.inputs[0].bundle.nvr,
        }
        provenance = {
            'product': 'quay',
            'ocp_target_version': '4.20',
            'execution_group': self.runtime.group,
            'inputs': [{'bundle_nvr': self.merger.inputs[0].bundle.nvr}],
        }
        (directory / 'unified-provenance.json').write_text(json.dumps(provenance))
        return SimpleNamespace(
            local_dir=directory,
            https_url='https://github.com/openshift-priv/art-fbc',
            commit_hash='c' * 40,
            ensure_source=AsyncMock(),
            commit=AsyncMock(),
            push=AsyncMock(),
        )

    async def test_skip_rebase_preserves_source_and_dry_run_has_no_writes(self):
        repo = self._existing_source()
        before = {path: path.read_bytes() for path in repo.local_dir.rglob('*') if path.is_file()}
        with (
            patch('doozerlib.backend.konflux_fbc_merge.BuildRepo', return_value=repo) as build_repo,
            patch.object(self.merger, 'run', new_callable=AsyncMock) as rebase,
            patch('doozerlib.backend.konflux_fbc_merge.opm.render', new_callable=AsyncMock) as render,
        ):
            result = await self.merger.merge('quay.io/test/fbc', skip_rebase=True)
        self.assertEqual(build_repo.call_args.kwargs['branch'], 'art-quay-fbc-unified-4-20')
        repo.ensure_source.assert_awaited_once_with(upcycle=True, strict=True)
        self.catalog_validate.assert_awaited_once_with(repo.local_dir / 'catalog')
        rebase.assert_not_awaited()
        render.assert_not_awaited()
        repo.commit.assert_not_awaited()
        repo.push.assert_not_awaited()
        self.assertEqual(before, {path: path.read_bytes() for path in before})
        self.assertEqual(result['nvr'], 'quay-fbc-unified-4.20-20261028010000.ocp4.20')
        self.assertTrue(result['dry_run'])
        self.assertIsNone(result['pullspec'])
        self.merger._konflux_client.ensure_git_auth_secret.assert_not_called()
        self.merger._konflux_client.start_pipeline_run_for_image_build.assert_not_called()
        self.merger.db.add_build.assert_not_called()

    async def test_skip_rebase_rejects_invalid_catalog_in_dry_run(self):
        repo = self._existing_source()
        self.catalog_validate.side_effect = ChildProcessError('invalid catalog')
        with (
            patch('doozerlib.backend.konflux_fbc_merge.BuildRepo', return_value=repo),
            patch.object(self.merger, '_build', new_callable=AsyncMock) as build,
        ):
            with self.assertRaisesRegex(ChildProcessError, 'invalid catalog'):
                await self.merger.merge('quay.io/test/fbc', skip_rebase=True)
        build.assert_not_awaited()

    async def test_merge_exposes_snapshot_identity(self):
        self.merger.build_source = SimpleNamespace(
            https_url='https://github.com/openshift-priv/art-fbc', commit_hash='a' * 40
        )
        plr = Mock()
        plr.to_dict.return_value = {
            'status': {
                'results': [
                    {'name': 'IMAGE_URL', 'value': 'quay.io/test/fbc:tag'},
                    {'name': 'IMAGE_DIGEST', 'value': 'sha256:' + 'd' * 64},
                ]
            }
        }
        self.merger._prepare_existing_source = AsyncMock()
        self.merger._build = AsyncMock(return_value=plr)
        result = await self.merger.merge('quay.io/test/fbc', skip_rebase=True)
        self.assertEqual(result['application'], 'quay-fbc-unified')
        self.assertEqual(result['component'], 'quay-fbc-unified-4-20')
        self.assertEqual(result['source_repo'], 'https://github.com/openshift-priv/art-fbc')
        self.assertEqual(result['source_commit'], 'a' * 40)
        self.assertEqual(result['pullspec'], 'quay.io/test/fbc@sha256:' + 'd' * 64)

    async def test_skip_rebase_builds_and_records_existing_revision_and_metadata(self):
        repo = self._existing_source()
        bundle_nvrs = [self.merger.inputs[0].bundle.nvr]
        self.merger.dry_run = False
        plr = Mock()
        plr.to_dict.return_value = {
            'status': {
                'results': [
                    {'name': 'IMAGE_URL', 'value': 'quay.io/test/fbc:tag'},
                    {'name': 'IMAGE_DIGEST', 'value': 'sha256:' + 'd' * 64},
                ]
            }
        }
        with (
            patch('doozerlib.backend.konflux_fbc_merge.BuildRepo', return_value=repo),
            patch.object(self.merger, '_build', new=AsyncMock(return_value=plr)) as build,
        ):
            result = await self.merger.merge('quay.io/test/fbc', skip_rebase=True)
        build.assert_awaited_once_with(repo, 'quay.io/test/fbc:quay-fbc-unified-4.20-20261028010000.ocp4.20', None)
        await self.merger._record_build(repo, plr, KonfluxBuildOutcome.SUCCESS)
        record = self.merger.db.add_build.call_args.args[0]
        self.assertEqual(record.nvr, result['nvr'])
        self.assertEqual(record.release, '20261028010000.ocp4.20')
        self.assertEqual(record.rebase_commitish, repo.commit_hash)
        self.assertEqual(record.bundle_nvrs, bundle_nvrs)
        self.assertEqual(record.arches, ['x86_64'])
        self.assertEqual(result['provenance_url'], f'{repo.https_url}/blob/{repo.commit_hash}/unified-provenance.json')
        self.assertEqual(result['pullspec'], 'quay.io/test/fbc@sha256:' + 'd' * 64)
        self.assertEqual(result['application'], 'quay-fbc-unified')
        self.assertEqual(result['component'], 'quay-fbc-unified-4-20')
        self.assertEqual(result['source_repo'], repo.https_url)
        self.assertEqual(result['source_commit'], repo.commit_hash)
        repo.commit.assert_not_awaited()
        repo.push.assert_not_awaited()

    async def test_custom_branch_implies_skip_rebase_without_modifying_sources(self):
        repo = self._existing_source()
        self.merger.fbc_branch = 'codex/art-quay-fbc-unified-prod-4-22'
        before = {path: path.read_bytes() for path in repo.local_dir.rglob('*') if path.is_file()}
        with (
            patch('doozerlib.backend.konflux_fbc_merge.BuildRepo', return_value=repo) as build_repo,
            patch.object(self.merger, 'run', new_callable=AsyncMock) as rebase,
        ):
            await self.merger.merge('quay.io/test/fbc')
        self.assertEqual(build_repo.call_args.kwargs['branch'], self.merger.fbc_branch)
        repo.ensure_source.assert_awaited_once_with(upcycle=True, strict=True)
        rebase.assert_not_awaited()
        repo.commit.assert_not_awaited()
        repo.push.assert_not_awaited()
        self.assertEqual(before, {path: path.read_bytes() for path in before})

    async def test_production_snapshot_accepts_empty_selected_bundle_metadata(self):
        repo = self._existing_source()
        self.merger.fbc_branch = 'codex/production-snapshot'
        DockerfileParser(str(repo.local_dir / 'catalog.Dockerfile')).envs['__doozer_bundle_nvrs'] = ''
        path = repo.local_dir / 'unified-provenance.json'
        provenance = json.loads(path.read_text())
        provenance['inputs'] = []
        provenance['production_index'] = 'registry.redhat.io/redhat/redhat-operator-index@sha256:' + 'a' * 64
        for source_type in ('production-index-only', 'production-index-with-manual-fixes'):
            with self.subTest(source_type=source_type):
                provenance['source_type'] = source_type
                path.write_text(json.dumps(provenance))
                with patch('doozerlib.backend.konflux_fbc_merge.BuildRepo', return_value=repo):
                    result = await self.merger.merge('quay.io/test/fbc')
                self.assertEqual(self.merger._get_bundle_nvrs(), [])
                self.assertEqual(result['provenance'], provenance)

    async def test_requested_priority_reaches_build_submission(self):
        for options, expected in (({}, '7'), ({'build_priority': '2'}, '2')):
            with self.subTest(priority=expected):
                with (
                    patch('doozerlib.backend.konflux_fbc_merge.KonfluxDb'),
                    patch('doozerlib.backend.konflux_fbc.KonfluxClient.from_kubeconfig') as client_factory,
                ):
                    merger = LayeredFbcMerger(
                        runtime=self.runtime,
                        target_version='4.20',
                        registry_auth=None,
                        konflux_namespace='art-quay-tenant',
                        konflux_kubeconfig=None,
                        dry_run=True,
                        **options,
                    )
                merger.inputs = self.merger.inputs
                merger._set_product_identity()
                merger._build_arches = ['x86_64']
                client = client_factory.return_value
                client.ensure_application = AsyncMock()
                client.get_component = AsyncMock(return_value=None)
                client.ensure_component = AsyncMock()
                client.start_pipeline_run_for_image_build = AsyncMock()
                repo = SimpleNamespace(
                    https_url='https://github.com/openshift-priv/art-fbc',
                    commit_hash='a' * 40,
                    branch=merger.fbc_git_branch,
                )
                await merger._start_build(repo, f'quay.io/test/fbc:{merger.nvr}')
                submitted = client.start_pipeline_run_for_image_build.await_args.kwargs
                self.assertEqual(submitted['build_params'].build_priority, expected)

    async def test_custom_branch_submission_uses_fetched_commit(self):
        self.merger.fbc_branch = 'codex/production-snapshot'
        self.merger._set_product_identity()
        client = self.merger._konflux_client
        client.ensure_application = AsyncMock()
        client.get_component = AsyncMock(return_value=None)
        client.ensure_component = AsyncMock()
        client.start_pipeline_run_for_image_build = AsyncMock()
        repo = SimpleNamespace(
            https_url='https://github.com/openshift-priv/art-fbc',
            commit_hash='a' * 40,
            branch=self.merger.fbc_branch,
        )
        await self.merger._start_build(repo, f'quay.io/test/fbc:{self.merger.nvr}')
        submitted = client.start_pipeline_run_for_image_build.await_args.kwargs
        self.assertEqual(submitted['target_branch'], self.merger.fbc_branch)
        self.assertEqual(submitted['commit_sha'], repo.commit_hash)
        self.assertEqual(client.ensure_component.await_args.kwargs['revision'], self.merger.fbc_branch)

    async def test_empty_bundle_metadata_requires_production_snapshot_provenance(self):
        repo = self._existing_source()
        path = repo.local_dir / 'unified-provenance.json'
        provenance = json.loads(path.read_text())
        provenance['inputs'] = []
        DockerfileParser(str(repo.local_dir / 'catalog.Dockerfile')).envs['__doozer_bundle_nvrs'] = ''
        for source_type in (None, 'production-index-only'):
            with self.subTest(source_type=source_type):
                provenance['source_type'] = source_type
                path.write_text(json.dumps(provenance))
                with patch('doozerlib.backend.konflux_fbc_merge.BuildRepo', return_value=repo):
                    with self.assertRaisesRegex(ValueError, 'inconsistent source bundle metadata'):
                        await self.merger.merge('quay.io/test/fbc', skip_rebase=True)

    async def test_skip_rebase_requires_existing_branch(self):
        repo = self._existing_source()
        repo.ensure_source.side_effect = ChildProcessError('remote branch not found')
        with (
            patch('doozerlib.backend.konflux_fbc_merge.BuildRepo', return_value=repo),
            patch.object(self.merger, '_build', new_callable=AsyncMock) as build,
        ):
            with self.assertRaisesRegex(ChildProcessError, 'remote branch not found'):
                await self.merger.merge('quay.io/test/fbc', skip_rebase=True)
        build.assert_not_awaited()

    async def test_skip_rebase_rejects_missing_source_metadata(self):
        repo = self._existing_source()
        (repo.local_dir / 'unified-provenance.json').unlink()
        with patch('doozerlib.backend.konflux_fbc_merge.BuildRepo', return_value=repo):
            with self.assertRaisesRegex(ValueError, 'rebase it first'):
                await self.merger.merge('quay.io/test/fbc', skip_rebase=True)
        self.merger._konflux_client.start_pipeline_run_for_image_build.assert_not_called()

    async def test_skip_rebase_rejects_mismatched_target_group_and_nvr(self):
        repo = self._existing_source()
        dockerfile = repo.local_dir / 'catalog.Dockerfile'
        original = dockerfile.read_text()
        for key, value, error in (
            ('__doozer_version', '5.0', 'does not match'),
            ('__doozer_group', 'quay-3.19', 'does not match'),
            ('__doozer_release', 'different.ocp4.20', 'inconsistent unified FBC NVR'),
            ('__doozer_bundle_nvrs', 'different-bundle', 'inconsistent source bundle'),
        ):
            with self.subTest(key=key):
                dockerfile.write_text(original)
                DockerfileParser(str(dockerfile)).envs[key] = value
                with patch('doozerlib.backend.konflux_fbc_merge.BuildRepo', return_value=repo):
                    with self.assertRaisesRegex(ValueError, error):
                        await self.merger.merge('quay.io/test/fbc', skip_rebase=True)
        self.merger._konflux_client.start_pipeline_run_for_image_build.assert_not_called()

    async def test_replaces_previous_package_catalog_without_stale_files(self):
        for operator in ('quay-operator', 'container-security-operator'):
            with self.subTest(operator=operator):
                self.merger.catalog = [package(operator)]
                directory = Path(self.temp.name) / operator
                catalog_dir = directory / 'catalog'
                package_dir = catalog_dir / operator
                package_dir.mkdir(parents=True)
                (package_dir / 'catalog.yaml').write_text('previous catalog')
                (package_dir / 'stale.yaml').write_text('stale package catalog')
                (catalog_dir / 'stale.yaml').write_text('stale root catalog')
                (catalog_dir / 'catalog.yaml').write_text('updated catalog')
                removed_dir = catalog_dir / 'removed-operator'
                removed_dir.mkdir()
                (removed_dir / 'catalog.yaml').write_text('removed package')
                (directory / 'catalog.Dockerfile').write_text('FROM scratch\n')

                await self.merger._prepare_source(SimpleNamespace(local_dir=directory))

                with (package_dir / 'catalog.yaml').open() as catalog_file:
                    self.assertEqual(list(opm.yaml.load_all(catalog_file)), self.merger.catalog)
                self.assertEqual(
                    {path.relative_to(catalog_dir) for path in catalog_dir.rglob('*') if path.is_file()},
                    {Path(operator) / 'catalog.yaml'},
                )

    def test_names_come_from_product_and_target(self):
        for product, prefix in (
            ('quay', 'quay'),
            ('mta', 'mta'),
            ('cluster-observability-operator', 'coo'),
            ('rhacm2', 'acm'),
            ('multicluster-engine', 'mce'),
            ('external-secrets-operator', 'external-secrets'),
            ('openshift-logging', 'logging'),
            ('openshift-update-service', 'osus'),
            ('rhmtc', 'mtc'),
            ('mirror_gui', 'mirror-gui'),
            ('openshift-opentelemetry-operator', 'rhosdt'),
            ('zero-trust-workload-identity-manager', 'zero-trust'),
            ('logging', 'logging'),
            ('unknown-product', 'unknown-product'),
        ):
            for target in ('4.15', '4.22'):
                with self.subTest(product=product, target=target):
                    self.merger.product = product
                    self.merger.target_version = self.merger.version = target
                    self.merger._set_product_identity()
                    application = f'{prefix}-fbc-unified'
                    component = f'{application}-{target.replace(".", "-")}'
                    self.assertEqual(self.merger.get_application_name('quay-3.16'), application)
                    self.assertEqual(self.merger.get_component_name('quay-3.16'), component)
                    self.assertEqual(self.merger.fbc_git_branch, f'art-{component}')
                    self.assertEqual(self.merger.working_dir.name, component)
                    self.assertEqual(self.merger.nvr, f'{application}-{target}-{self.merger.release}')
                    self.assertEqual(self.merger.product, product)

    def test_group_prefix_keeps_custom_unified_source_branch(self):
        """Use the short output identity without replacing an explicit source branch."""
        self.merger.product = 'cluster-observability-operator'
        self.merger.fbc_branch = 'codex/coo-manual-catalog'
        self.merger._set_product_identity()
        self.assertEqual(self.merger.get_application_name('coo-1.5'), 'coo-fbc-unified')
        self.assertEqual(self.merger.fbc_git_branch, 'codex/coo-manual-catalog')

    async def test_group_prefix_preserves_canonical_product_in_source_metadata(self):
        """Short output names must not replace canonical provenance or the execution group."""
        product = 'cluster-observability-operator'
        namespace = self.merger.konflux_namespace
        self.merger.product = self.runtime.product = product
        self.merger.group = self.runtime.group = 'coo-1.5'
        self.merger._set_product_identity()
        self.merger.provenance = {'product': product, 'execution_group': 'coo-1.5'}
        directory = Path(self.temp.name)
        (directory / 'catalog').mkdir()
        (directory / 'catalog.Dockerfile').write_text('FROM scratch\n')
        await self.merger._prepare_source(SimpleNamespace(local_dir=directory))
        dfp = DockerfileParser(str(directory / 'catalog.Dockerfile'))
        self.assertEqual(dfp.labels['com.redhat.art.name'], 'coo-fbc-unified')
        self.assertEqual(dfp.envs['__doozer_group'], 'coo-1.5')
        self.assertEqual(json.loads((directory / 'unified-provenance.json').read_text()), self.merger.provenance)
        self.assertEqual(self.runtime.product, product)
        self.assertEqual(self.merger.konflux_namespace, namespace)

    async def test_submission_and_records_use_target_architectures(self):
        client = self.merger._konflux_client
        client.ensure_application = AsyncMock()
        client.get_component = AsyncMock(return_value=None)
        client.ensure_component = AsyncMock()
        client.start_pipeline_run_for_image_build = AsyncMock()
        repo = SimpleNamespace(
            https_url='https://github.com/openshift-priv/art-fbc',
            commit_hash='a' * 40,
            branch=self.merger.fbc_git_branch,
        )
        self.arch_lookup.side_effect = get_target_fbc_arches
        selected = self.merger.inputs[0]
        selected.catalog = [package(), channel('stable-3.17', [{'name': selected.csv_name}]), bundle(selected.csv_name)]
        self._fbc_query(selected.record)
        self.merger.bundle_db.get_build_records_by_nvrs = AsyncMock(return_value=[selected.bundle])
        self.merger._load_group = Mock(return_value=({}, 'a' * 40))
        self.merger._pin_image = AsyncMock(side_effect=lambda image: image)
        labels = {
            'operators.operatorframework.io.bundle.package.v1': 'quay',
            'operators.operatorframework.io.bundle.channels.v1': 'stable-3.17',
        }
        for target, source_arches, target_arches in (
            ('4.12', list(KonfluxClient.SUPPORTED_ARCHES), ['x86_64']),
            ('4.13', list(KonfluxClient.SUPPORTED_ARCHES), ['x86_64']),
            ('4.20', ['x86_64'], ['x86_64', 'aarch64', 's390x', 'ppc64le']),
            ('4.20', None, ['x86_64', 'aarch64']),
        ):
            with self.subTest(target=target, source_arches=source_arches):
                self.merger.target_version = target
                self.merger.major_minor_override = tuple(map(int, target.split('.')))
                selected.record.nvr = f'quay-operator-fbc-3.18.1-1.ocp{target}'
                self.merger.group_config['arches'] = source_arches
                if source_arches is None:
                    self.merger.group_config.pop('arches')
                with (
                    patch(
                        'doozerlib.backend.konflux_fbc.exectools.cmd_gather_async',
                        new=AsyncMock(return_value=(0, ''.join(f'- {arch}\n' for arch in target_arches), '')),
                    ) as read_group,
                    patch(
                        'doozerlib.backend.konflux_fbc_merge.util.oc_image_info_for_arch_async',
                        new=AsyncMock(return_value={'config': {'config': {'Labels': labels}}}),
                    ),
                    patch(
                        'doozerlib.backend.konflux_fbc_merge.opm.render',
                        new=AsyncMock(side_effect=[[bundle(selected.csv_name)], selected.catalog]),
                    ),
                ):
                    await self.merger.prepare((selected.record.nvr,))
                read_group.assert_awaited_once_with(
                    [
                        'doozer',
                        f'--data-path={self.runtime.data_path}',
                        f'--group=openshift-{target}',
                        'config:read-group',
                        'konflux.arches',
                        '--yaml',
                    ]
                )
                await self.merger._start_build(repo, f'quay.io/test/fbc:{self.merger.nvr}')
                submitted = client.start_pipeline_run_for_image_build.await_args.kwargs
                identity = f'quay-fbc-unified-{target.replace(".", "-")}'
                self.assertEqual(submitted['generate_name'], f'{identity}-')
                self.assertEqual(submitted['component_name'], identity)
                self.assertEqual(submitted['application_name'], 'quay-fbc-unified')
                client.ensure_application.assert_awaited_with('quay-fbc-unified', 'quay-fbc-unified')
                self.assertEqual(client.ensure_component.await_args.kwargs['application'], 'quay-fbc-unified')
                self.assertEqual(client.ensure_component.await_args.kwargs['name'], identity)
                self.assertEqual(submitted['target_branch'], f'art-{identity}')
                self.assertEqual(submitted['building_arches'], target_arches)
                plr = Mock()
                plr.to_dict.return_value = {
                    'status': {
                        'results': [
                            {'name': 'IMAGE_URL', 'value': 'quay.io/test/fbc:tag'},
                            {'name': 'IMAGE_DIGEST', 'value': 'sha256:' + 'd' * 64},
                        ]
                    }
                }
                for outcome in (
                    KonfluxBuildOutcome.PENDING,
                    KonfluxBuildOutcome.BUILD_ERROR,
                    KonfluxBuildOutcome.SUCCESS,
                ):
                    await self.merger._record_build(repo, plr, outcome)
                    self.assertEqual(self.merger.db.add_build.call_args.args[0].arches, submitted['building_arches'])
                self.arch_lookup.assert_awaited_once_with(
                    self.runtime.data_path, self.merger.major_minor_override, self.merger._logger
                )
                self.arch_lookup.reset_mock()

    async def test_prepare_rejects_failed_or_invalid_target_architectures(self):
        self.arch_lookup.side_effect = get_target_fbc_arches
        self.merger.major_minor_override = (4, 13)
        with patch('doozerlib.backend.konflux_fbc.exectools.cmd_gather_async', new_callable=AsyncMock) as read_group:
            read_group.side_effect = ChildProcessError('config lookup failed')
            with self.assertRaisesRegex(RuntimeError, 'Failed to read konflux.arches from group openshift-4.13'):
                await self.merger.prepare(('source-fbc',))
            read_group.side_effect = None
            for output in ('', '[]', 'x86_64\n', '- x86_64\n- 42\n', '- ""\n', '[invalid yaml'):
                with self.subTest(output=output):
                    read_group.return_value = (0, output, '')
                    with self.assertRaises((ValueError, RuntimeError)):
                        await self.merger.prepare(('source-fbc',))
            self.runtime.data_path = None
            with self.assertRaisesRegex(ValueError, 'no data path configured'):
                await self.merger.prepare(('source-fbc',))
        with self.assertRaisesRegex(ValueError, 'Prepare the target architectures'):
            self.merger._get_build_arches()
        self.merger._konflux_client.start_pipeline_run_for_image_build.assert_not_called()
        self.merger.db.add_build.assert_not_called()

    async def test_dry_run_does_not_create_auth_or_build(self):
        self.merger._konflux_client.verify_enterprise_contract = AsyncMock()
        client = self.merger._konflux_client
        await self.merger._build(Mock(), 'quay.io/test/fbc:tag', None)
        client.ensure_git_auth_secret.assert_not_called()
        client.start_pipeline_run_for_image_build.assert_not_called()
        client.verify_enterprise_contract.assert_not_awaited()
        self.merger.db.add_build.assert_not_called()

    async def test_records_pending_and_success(self):
        self.merger.inputs += [source('3.17', [], pkg='other'), source('3.19', [], pkg='third')]
        self.merger.db.add_build = Mock()
        plr = {
            'metadata': {'name': 'unified-test'},
            'status': {
                'results': [
                    {'name': 'IMAGE_URL', 'value': 'quay.io/test/fbc:tag'},
                    {'name': 'IMAGE_DIGEST', 'value': 'sha256:' + 'd' * 64},
                ]
            },
        }
        plr_info = Mock(name='plr')
        plr_info.name = 'unified-test'
        plr_info.to_dict.return_value = plr
        repo = SimpleNamespace(https_url='https://github.com/openshift-priv/art-fbc', commit_hash='a' * 40)
        await self.merger._record_build(repo, plr_info, KonfluxBuildOutcome.PENDING)
        await self.merger._record_build(repo, plr_info, KonfluxBuildOutcome.SUCCESS)
        pending, success = [call.args[0] for call in self.merger.db.add_build.call_args_list]
        self.assertEqual(pending.outcome, KonfluxBuildOutcome.PENDING)
        self.assertIsNone(pending.image_pullspec)
        self.assertEqual(success.image_pullspec, 'quay.io/test/fbc@sha256:' + 'd' * 64)
        self.assertEqual(success.bundle_nvrs, sorted(item.bundle.nvr for item in self.merger.inputs))
        self.assertEqual(success.build_component, 'quay-fbc-unified-4-20')
        self.assertEqual(success.name, 'quay-fbc-unified')
        self.assertEqual(success.arches, ['x86_64'])

    async def test_records_all_outcomes_without_configured_arches(self):
        self.merger.group_config.pop('arches')
        self.merger._build_arches = ['x86_64', 'aarch64']
        plr_info = Mock()
        plr_info.name = 'unified-test'
        plr_info.to_dict.return_value = {
            'status': {
                'results': [
                    {'name': 'IMAGE_URL', 'value': 'quay.io/test/fbc:tag'},
                    {'name': 'IMAGE_DIGEST', 'value': 'sha256:' + 'd' * 64},
                ]
            }
        }
        repo = SimpleNamespace(https_url='https://github.com/openshift-priv/art-fbc', commit_hash='a' * 40)
        for outcome in (KonfluxBuildOutcome.PENDING, KonfluxBuildOutcome.SUCCESS, KonfluxBuildOutcome.BUILD_ERROR):
            with self.subTest(outcome=outcome):
                await self.merger._record_build(repo, plr_info, outcome)
                record = self.merger.db.add_build.call_args.args[0]
                self.assertEqual(record.arches, ['x86_64', 'aarch64'])

    async def test_success_without_digest_fails(self):
        plr = Mock()
        plr.to_dict.return_value = {'status': {'results': []}}
        with self.assertRaisesRegex(ValueError, 'no IMAGE_URL or IMAGE_DIGEST'):
            await self.merger._record_build(Mock(), plr, KonfluxBuildOutcome.SUCCESS)

    def _fbc_query(self, record):
        async def search(**kwargs):
            self.assertEqual(kwargs['where']['outcome'], str(KonfluxBuildOutcome.SUCCESS))
            self.assertNotIn('group', kwargs['where'])
            yield record

        self.merger.db.search_builds_by_fields = search

    async def test_prepare_rejects_wrong_target(self):
        self._fbc_query(self.merger.inputs[0].record)
        self.merger.inputs[0].record.nvr = 'quay-operator-fbc-3.18.1-1.ocp5.0'
        with self.assertRaisesRegex(ValueError, 'not a successful FBC'):
            await self.merger.prepare(('quay-operator-fbc-3.18.1-1.ocp5.0',))

    async def test_pullspec_must_match_database(self):
        self._fbc_query(self.merger.inputs[0].record)
        self.merger._pin_image = AsyncMock(
            side_effect=['quay.io/request@sha256:' + '1' * 64, 'quay.io/record@sha256:' + '2' * 64]
        )
        self.merger._load_group = Mock(return_value=({}, 'a' * 40))
        with patch(
            'doozerlib.backend.konflux_fbc_merge.util.oc_image_info_for_arch_async',
            new=AsyncMock(
                return_value={
                    'config': {'config': {'Labels': {'com.redhat.art.nvr': self.merger.inputs[0].record.nvr}}}
                }
            ),
        ):
            with self.assertRaisesRegex(ValueError, 'does not match'):
                await self.merger.prepare(('quay.io/request:tag',))

    async def test_pin_keeps_manifest_list_digest(self):
        with patch(
            'doozerlib.backend.konflux_fbc_merge.util.oc_image_info_for_arch_async',
            new=AsyncMock(
                return_value={
                    'digest': 'sha256:' + 'a' * 64,
                    'listDigest': 'sha256:' + 'b' * 64,
                }
            ),
        ):
            self.assertEqual(
                await self.merger._pin_image('quay.io/example/fbc:latest'), 'quay.io/example/fbc@sha256:' + 'b' * 64
            )

    async def test_prepare_uses_bundle_channels_and_pins_production(self):
        selected = self.merger.inputs[0]
        selected.bundle.bundle_csv_name = 'quay.3.18.1'
        selected.catalog = [
            package(default='stable-3.18'),
            channel('stable-3.18', [{'name': 'quay.v3.18.1'}]),
            bundle('quay.v3.18.1'),
        ]
        self._fbc_query(selected.record)
        self.merger.bundle_db.get_build_records_by_nvrs = AsyncMock(return_value=[selected.bundle])
        self.merger._load_group = Mock(return_value=({}, 'c' * 40))
        self.merger._pin_image = AsyncMock(
            side_effect=[
                selected.record.image_pullspec,
                'registry.redhat.io/redhat/redhat-operator-index@sha256:' + 'b' * 64,
            ]
        )
        labels = {
            'operators.operatorframework.io.bundle.package.v1': 'quay',
            'operators.operatorframework.io.bundle.channels.v1': 'stable-3.18',
        }
        with (
            patch(
                'doozerlib.backend.konflux_fbc_merge.util.oc_image_info_for_arch_async',
                new=AsyncMock(return_value={'config': {'config': {'Labels': labels}}}),
            ),
            patch(
                'doozerlib.backend.konflux_fbc_merge.opm.render',
                new=AsyncMock(side_effect=[[bundle(selected.csv_name)], selected.catalog]),
            ),
        ):
            await self.merger.prepare((selected.record.nvr,))
        self.assertEqual(self.merger.inputs[0].channels, ('stable-3.18',))
        self.assertEqual(self.merger.provenance['operators'], ['quay'])
        self.assertEqual(self.merger.identity, 'quay-fbc-unified-4-20')
        self.assertEqual(self.merger.provenance['inputs'][0]['group_revision'], 'c' * 40)
        self.assertEqual(self.merger.provenance['inputs'][0]['bundle_csv_name'], 'quay.v3.18.1')
        self.assertEqual(selected.bundle.bundle_csv_name, 'quay.3.18.1')
        self.assertEqual(
            self.merger.provenance['production_index'],
            'registry.redhat.io/redhat/redhat-operator-index@sha256:' + 'b' * 64,
        )
        self.merger._pin_image.assert_any_await('registry.redhat.io/redhat/redhat-operator-index:v4.20')
        self.baseline_render.assert_awaited_once_with(
            'registry.redhat.io/redhat/redhat-operator-index@sha256:' + 'b' * 64,
            packages={'quay'},
            auth=None,
            migrate_level='bundle-object-to-csv-metadata',
        )
        self.arch_lookup.assert_awaited_once_with(self.runtime.data_path, (4, 20), self.merger._logger)
        self.assertEqual(self.merger._get_build_arches(), ['x86_64'])

    async def test_prepare_records_and_validates_selected_assembly_provenance(self):
        selected = self.merger.inputs[0]
        selected.catalog = [
            package(default='stable-3.18'),
            channel('stable-3.18', [{'name': 'quay.v3.18.1'}]),
            bundle('quay.v3.18.1'),
        ]
        self._fbc_query(selected.record)
        self.merger.bundle_db.get_build_records_by_nvrs = AsyncMock(return_value=[selected.bundle])
        self.merger._load_group = Mock(return_value=({}, 'd' * 40))
        labels = {
            'operators.operatorframework.io.bundle.package.v1': 'quay',
            'operators.operatorframework.io.bundle.channels.v1': 'stable-3.18',
        }
        operand_nvr = 'quay-container-3.18.1-1'
        operand_digest = 'sha256:' + 'e' * 64
        provenance = {
            selected.record.nvr: {
                'assembly': '3.18.1',
                'group': selected.record.group,
                'operator': 'quay-operator',
                'group_revision': 'd' * 40,
                'pullspec': selected.record.image_pullspec,
                'operand_nvrs': [operand_nvr],
            }
        }

        async def load_group_inline(func, *args, **kwargs):
            return func(*args, **kwargs)

        for wrong_group in (False, True):
            with self.subTest(wrong_group=wrong_group):
                self.merger._pin_image = AsyncMock(
                    side_effect=[
                        selected.record.image_pullspec,
                        'registry.redhat.io/redhat/redhat-operator-index@sha256:' + 'b' * 64,
                    ]
                )
                if wrong_group:
                    provenance[selected.record.nvr]['group'] = 'quay-3.17'
                with (
                    patch('doozerlib.backend.konflux_fbc_merge.KonfluxDb') as image_db,
                    patch('doozerlib.backend.konflux_fbc_merge.asyncio.to_thread', side_effect=load_group_inline),
                    patch(
                        'doozerlib.backend.konflux_fbc_merge.util.oc_image_info_for_arch_async',
                        new=AsyncMock(return_value={'config': {'config': {'Labels': labels}}}),
                    ),
                    patch(
                        'doozerlib.backend.konflux_fbc_merge.opm.render',
                        new=AsyncMock(side_effect=[[bundle(selected.csv_name)], selected.catalog]),
                    ),
                ):
                    lookup = AsyncMock(
                        return_value=[
                            SimpleNamespace(nvr=operand_nvr, image_pullspec=f'quay.io/test/quay@{operand_digest}')
                        ]
                    )
                    image_db.return_value.get_build_records_by_nvrs = lookup
                    if wrong_group:
                        with self.assertRaisesRegex(ValueError, 'Invalid assembly provenance'):
                            await self.merger.prepare((selected.record.nvr,), assembly_inputs=provenance)
                    else:
                        await self.merger.prepare((selected.record.nvr,), assembly_inputs=provenance)
                        source = self.merger.provenance['inputs'][0]
                        self.assertEqual(source['assembly'], '3.18.1')
                        self.assertEqual(source['assembly_group_revision'], 'd' * 40)
                        self.assertEqual(
                            self.merger.provenance['image_digests'],
                            {selected.record.group: {operand_nvr: operand_digest, selected.bundle.nvr: BUNDLE_DIGEST}},
                        )
                        self.merger._load_group.assert_called_once_with(
                            selected.record.group,
                            revision='d' * 40,
                            assembly='3.18.1',
                        )

    async def test_dry_run_renders_and_validates_without_remote_writes(self):
        directory = self.merger.working_dir
        repo = Mock(local_dir=directory)
        repo.ensure_source = AsyncMock()
        repo.commit = AsyncMock()
        repo.push = AsyncMock()
        self.merger.catalog = [
            blob
            for pkg in ('quay', 'container-security-operator', 'quay-bridge-operator')
            for blob in (
                package(pkg, 'stable'),
                channel('stable', [{'name': f'{pkg}.v1'}], pkg),
                bundle(f'{pkg}.v1', pkg),
            )
        ]
        self.merger._merge_idms = AsyncMock(return_value={})

        async def generate(*args, **kwargs):
            (directory / 'catalog.Dockerfile').write_text('FROM scratch\n')

        async def validate_catalog(catalog_dir):
            self.assertEqual(
                {path.name for path in catalog_dir.iterdir()},
                {'quay', 'container-security-operator', 'quay-bridge-operator'},
            )
            for pkg in ('quay', 'container-security-operator', 'quay-bridge-operator'):
                with (catalog_dir / pkg / 'catalog.yaml').open() as catalog_file:
                    self.assertEqual(
                        list(opm.yaml.load_all(catalog_file)),
                        [blob for blob in self.merger.catalog if blob.get('package', blob.get('name')) == pkg],
                    )

        with (
            patch('doozerlib.backend.konflux_fbc.BuildRepo', return_value=repo),
            patch('doozerlib.backend.konflux_fbc.opm.generate_dockerfile', new=AsyncMock(side_effect=generate)),
            patch(
                'doozerlib.backend.konflux_fbc.opm.validate', new=AsyncMock(side_effect=validate_catalog)
            ) as validate,
        ):
            result = await self.merger.merge('quay.io/example/art-fbc')
        validate.assert_awaited_once_with(directory / 'catalog')
        repo.commit.assert_not_called()
        repo.push.assert_not_called()
        self.merger._konflux_client.ensure_git_auth_secret.assert_not_called()
        self.assertIsNone(result['pullspec'])
        self.assertIsNone(result['provenance_url'])
        self.assertTrue((directory / 'catalog' / 'quay' / 'catalog.yaml').is_file())

    async def test_prepare_accepts_same_operator_across_groups(self):
        selected = [
            source(
                version,
                [
                    package('container-security-operator', f'stable-{version}'),
                    channel(
                        f'stable-{version}',
                        [{'name': f'container-security-operator.v{version}.1'}],
                        'container-security-operator',
                    ),
                    bundle(f'container-security-operator.v{version}.1', 'container-security-operator'),
                ],
                pkg='container-security-operator',
            )
            for version in ('3.17', '3.18')
        ]
        await self._prepare_inputs(selected)
        self.assertEqual(self.merger.identity, 'quay-fbc-unified-4-20')
        self.assertEqual(self.merger.provenance['operators'], ['container-security-operator'])
        self.assertEqual({item['group'] for item in self.merger.provenance['inputs']}, {'quay-3.17', 'quay-3.18'})

    async def test_prepare_accepts_three_operators_across_groups_independent_of_order(self):
        packages = ['quay-operator', 'container-security-operator', 'quay-bridge-operator']
        selected = [
            source(
                version,
                [
                    package(pkg, f'stable-{version}'),
                    channel(f'stable-{version}', [{'name': f'{pkg}.v{version}.1'}], pkg),
                    bundle(f'{pkg}.v{version}.1', pkg),
                ],
                pkg=pkg,
            )
            for pkg in packages
            for version in ('3.17', '3.18')
        ]
        await self._prepare_inputs(selected)
        catalog, provenance = self.merger.catalog, self.merger.provenance
        await self._prepare_inputs(list(reversed(selected)))
        self.assertEqual(self.merger.catalog, catalog)
        self.assertEqual(self.merger.provenance, provenance)
        self.assertEqual(self.merger.provenance['operators'], sorted(packages))
        self.assertNotIn('operator', self.merger.provenance)
        self.assertEqual(len(self.merger.provenance['inputs']), 6)
        self.assertEqual({blob['name'] for blob in catalog if blob['schema'] == 'olm.package'}, set(packages))
        self.assertEqual(self.merger.get_application_name(self.runtime.group), 'quay-fbc-unified')
        self.assertEqual(self.merger.get_component_name(self.runtime.group), 'quay-fbc-unified-4-20')
        self.assertEqual({call.args[0] for call in self.merger._load_group.call_args_list}, {'quay-3.17', 'quay-3.18'})

    async def test_prepare_rejects_multiple_packages_in_one_source(self):
        selected = self.merger.inputs[0]
        selected.catalog += [package('other', 'stable')]
        with self.assertRaisesRegex(ValueError, 'must contain exactly its source bundle package'):
            await self._prepare_inputs([selected])

    async def test_prepare_rejects_duplicate_source_selection(self):
        selected = self.merger.inputs[0]
        with self.assertRaisesRegex(ValueError, 'Multiple FBC builds supplied'):
            await self._prepare_inputs([selected, selected])

    async def test_prepare_rejects_mixed_targets(self):
        selected = [self.merger.inputs[0], source('3.19', [], pkg='other')]
        selected[1].record.nvr = 'other-operator-fbc-3.19.1-1.ocp4.22'
        with self.assertRaisesRegex(ValueError, 'not a successful FBC for OCP 4.20'):
            await self._prepare_inputs(selected)

    async def _prepare_inputs(self, selected, assembly_inputs=None, image_repo=None):
        async def search(**kwargs):
            yield next(item.record for item in selected if item.record.nvr == kwargs['where']['nvr'])

        self.merger.db.search_builds_by_fields = search
        self.merger.bundle_db.get_build_records_by_nvrs = AsyncMock(side_effect=[[item.bundle] for item in selected])
        self.merger._load_group = Mock(return_value=({}, 'c' * 40))
        self.merger._pin_image = AsyncMock(side_effect=lambda image: image)
        with (
            patch(
                'doozerlib.backend.konflux_fbc_merge.util.oc_image_info_for_arch_async',
                new=AsyncMock(
                    side_effect=[
                        {
                            'config': {
                                'config': {
                                    'Labels': {
                                        'operators.operatorframework.io.bundle.package.v1': item.package,
                                        'operators.operatorframework.io.bundle.channels.v1': item.channels[0],
                                    }
                                }
                            }
                        }
                        for item in selected
                    ]
                ),
            ),
            patch(
                'doozerlib.backend.konflux_fbc_merge.opm.render',
                new=AsyncMock(
                    side_effect=[
                        blobs for item in selected for blobs in ([bundle(item.csv_name, item.package)], item.catalog)
                    ]
                    + [[]]
                ),
            ),
        ):
            if assembly_inputs is None:
                await self.merger.prepare(tuple(item.record.nvr for item in selected), image_repo=image_repo)
            else:
                await self.merger.prepare(
                    tuple(item.record.nvr for item in selected), assembly_inputs=assembly_inputs, image_repo=image_repo
                )

    async def _reuse_fixture(self):
        selected = [
            source(
                version,
                [
                    package(default=f'stable-{version}'),
                    channel(f'stable-{version}', [{'name': f'quay.v{version}.1'}]),
                    bundle(f'quay.v{version}.1'),
                ],
            )
            for version in ('3.17', '3.18')
        ]
        await self._prepare_inputs(selected)
        record = KonfluxFbcBuildRecord(
            name=self.merger.name,
            group=self.runtime.group,
            assembly='stream',
            version='4.20',
            nvr='quay-fbc-unified-4.20-previous.ocp4.20',
            image_pullspec='quay.io/test/fbc@sha256:' + 'd' * 64,
            rebase_repo_url=self.merger.fbc_git_repo,
            rebase_commitish='f' * 40,
            build_id='quay-fbc-unified-4-20-previous',
            build_pipeline_url='https://konflux.example/previous',
            bundle_nvrs=self.merger._get_bundle_nvrs(),
            arches=['x86_64'],
            end_time=datetime.now(timezone.utc),
        )
        provenance = copy.deepcopy(self.merger.provenance)
        read = Mock(return_value=provenance)
        self.merger._read_build_provenance = read

        async def candidates(**kwargs):
            self.assertEqual(kwargs['where']['name'], self.merger.name)
            self.assertEqual(kwargs['where']['outcome'], 'success')
            yield record

        self.merger.db.search_builds_by_fields = candidates
        self.merger._konflux_client._get = AsyncMock(
            side_effect=AssertionError('Reuse must not query native PipelineRuns')
        )
        info = AsyncMock(
            return_value={
                'listDigest': 'sha256:' + 'd' * 64,
                'config': {
                    'architecture': 'amd64',
                    'config': {
                        'Labels': {
                            'com.redhat.art.nvr': record.nvr,
                            'com.redhat.art.name': self.merger.name,
                        }
                    },
                },
            }
        )
        return selected, record, provenance, read, info

    async def test_reuses_exact_inputs_in_any_order_without_building_or_writing(self):
        self.merger._konflux_client.verify_enterprise_contract = AsyncMock()
        _, record, provenance, _, info = await self._reuse_fixture()
        provenance['inputs'].reverse()
        for dry_run in (True, False):
            with self.subTest(dry_run=dry_run):
                self.merger.dry_run = dry_run
                with patch.object(self.merger, '_inspect_reuse_output', info):
                    self.merger.reused_build = await self.merger._find_reusable_build('quay.io/test/fbc')
                with patch.object(self.merger, 'run', new_callable=AsyncMock) as build:
                    result = await self.merger.merge('quay.io/test/fbc')
                build.assert_not_awaited()
                self.assertEqual(result['nvr'], record.nvr)
                self.assertEqual(result['source_commit'], record.rebase_commitish)
                self.assertEqual(result['provenance'], provenance)
                self.assertEqual(result['dry_run'], dry_run)
                self.assertTrue(result['reused'])
        self.merger.db.add_build.assert_not_called()
        self.merger._konflux_client.start_pipeline_run_for_image_build.assert_not_called()
        self.merger._konflux_client.verify_enterprise_contract.assert_not_awaited()

    async def test_reuses_build_after_production_index_changes(self):
        _, record, provenance, _, info = await self._reuse_fixture()
        previous_baseline = 'registry.redhat.io/redhat/redhat-operator-index@sha256:' + 'a' * 64
        provenance['production_index'] = previous_baseline
        self.merger.provenance['production_index'] = (
            'registry.redhat.io/redhat/redhat-operator-index@sha256:' + 'b' * 64
        )

        with patch.object(self.merger, '_inspect_reuse_output', info):
            self.merger.reused_build = await self.merger._find_reusable_build('quay.io/test/fbc')
        self.assertIsNotNone(self.merger.reused_build)
        with patch.object(self.merger, 'run', new_callable=AsyncMock) as build:
            result = await self.merger.merge('quay.io/test/fbc')

        build.assert_not_awaited()
        self.assertTrue(result['reused'])
        self.assertEqual(result['nvr'], record.nvr)
        self.assertEqual(result['pullspec'], record.image_pullspec)
        self.assertEqual(result['provenance']['production_index'], previous_baseline)
        info.assert_awaited_once_with(record.image_pullspec, go_arch='amd64')

    @parameterized.expand(
        [
            ('https', 'https://github.com/openshift-priv/art-fbc', True),
            ('https_suffix', 'https://github.com/openshift-priv/art-fbc.git/', True),
            ('scp', 'git@github.com:openshift-priv/art-fbc.git', True),
            ('ssh', 'ssh://git@github.com/openshift-priv/art-fbc.git', True),
            ('different_host', 'git@example.com:openshift-priv/art-fbc.git', False),
            ('different_owner', 'git@github.com:other/art-fbc.git', False),
            ('different_repo', 'git@github.com:openshift-priv/other.git', False),
        ]
    )
    async def test_reuse_normalizes_equivalent_source_repository_urls(self, name, repository, reusable):
        _, record, _, _, info = await self._reuse_fixture()
        record.rebase_repo_url = 'https://github.com/openshift-priv/art-fbc'
        self.merger.fbc_git_repo = repository
        with patch.object(self.merger, '_inspect_reuse_output', info):
            result = await self.merger._find_reusable_build('quay.io/test/fbc')
        self.assertEqual(result is not None, reusable)

    @parameterized.expand(['pruned', 'unavailable'])
    async def test_reuses_successful_record_without_native_pipelinerun(self, native_state):
        _, record, _, _, info = await self._reuse_fixture()
        record.outcome = KonfluxBuildOutcome.SUCCESS
        lookup = AsyncMock(return_value=None)
        if native_state == 'unavailable':
            lookup.side_effect = OSError('native PipelineRun API is unavailable')
        self.merger._konflux_client._get = lookup
        with patch.object(self.merger, '_inspect_reuse_output', info):
            result = await self.merger._find_reusable_build('quay.io/test/fbc')
        self.assertIsNotNone(result)
        self.assertTrue(result['reused'])
        self.assertEqual(result['nvr'], record.nvr)
        self.assertEqual(result['pullspec'], record.image_pullspec)
        lookup.assert_not_awaited()
        info.assert_awaited_once_with(record.image_pullspec, go_arch='amd64')

    async def test_preparation_reuses_before_rendering_the_production_baseline(self):
        selected, record, _, _, _ = await self._reuse_fixture()
        self.baseline_render.reset_mock()
        reused = {'nvr': record.nvr, 'reused': True}
        with patch.object(self.merger, '_find_reusable_build', new=AsyncMock(return_value=reused)):
            await self._prepare_inputs(selected, image_repo='quay.io/test/fbc')
        self.baseline_render.assert_not_awaited()
        self.assertEqual(self.merger.reused_build, reused)

    async def test_force_rebuild_bypasses_reuse_without_disabling_checks(self):
        selected, _, _, read, _ = await self._reuse_fixture()
        self.merger.force_rebuild = True
        query = Mock()
        self.merger.db.search_builds_by_fields = query
        self.assertIsNone(await self.merger._find_reusable_build('quay.io/test/fbc'))
        query.assert_not_called()
        read.assert_not_called()
        self.merger._konflux_client._get.assert_not_awaited()
        self.assertEqual(self.merger.reuse_reason, 'force-rebuild requested')
        self.baseline_render.reset_mock()
        await self._prepare_inputs(selected, image_repo='quay.io/test/fbc')
        self.baseline_render.assert_awaited_once()
        self.assertIsNone(self.merger.reused_build)
        self.assertFalse(self.merger.skip_checks)
        self.assertFalse(self.merger.skip_fips_check)
        self.assertEqual(self.merger.skip_tasks, ())

    @parameterized.expand(
        [
            ('missing_fbc', 'inputs', 'remove'),
            ('additional_fbc', 'inputs', 'add'),
            ('different_fbc', 'inputs', 'digest'),
            ('missing_baseline', 'production_index', None),
            ('empty_baseline', 'production_index', ''),
            ('invalid_baseline', 'production_index', 123),
            ('different_product', 'product', 'changed'),
            ('different_target', 'ocp_target_version', 'changed'),
            ('different_build_data', 'build_data_repo', 'changed'),
            ('different_assembly', 'inputs', 'assembly'),
            ('different_assembly_revision', 'inputs', 'assembly_group_revision'),
            ('different_image_pins', 'image_digests', 'changed'),
        ]
    )
    async def test_changed_provenance_requires_rebuilding(self, name, field, change):
        _, _, provenance, _, info = await self._reuse_fixture()
        if field == 'inputs':
            if change == 'remove':
                provenance['inputs'].pop()
            elif change == 'add':
                provenance['inputs'].append({**provenance['inputs'][0], 'nvr': 'extra-fbc'})
            elif change == 'digest':
                provenance['inputs'][0]['pullspec'] = 'quay.io/test/fbc@sha256:' + 'e' * 64
            else:
                provenance['inputs'][0][change] = 'changed'
        else:
            if field == 'image_digests':
                self.merger.provenance[field] = {'quay-3.18': {'operand-nvr': 'sha256:' + 'a' * 64}}
            provenance[field] = change
        with patch.object(self.merger, '_inspect_reuse_output', info):
            result = await self.merger._find_reusable_build('quay.io/test/fbc')
        self.assertIsNone(result)
        info.assert_not_awaited()
        self.assertIn(field, self.merger.reuse_reason)

    async def test_changed_architectures_or_bundle_selection_require_rebuilding(self):
        _, record, _, _, _ = await self._reuse_fixture()
        for field, value, reason in (
            ('arches', ['x86_64', 'aarch64'], 'architectures'),
            ('bundle_nvrs', [], 'bundle selection'),
            ('end_time', None, 'incomplete'),
            ('image_pullspec', None, 'output image'),
        ):
            with self.subTest(field=field):
                original = getattr(record, field)
                setattr(record, field, value)
                self.assertIsNone(await self.merger._find_reusable_build('quay.io/test/fbc'))
                self.assertIn(reason, self.merger.reuse_reason)
                setattr(record, field, original)

    async def test_checks_every_output_architecture_and_rejects_missing_image(self):
        _, record, _, _, info = await self._reuse_fixture()
        self.merger._build_arches = record.arches = ['x86_64', 'aarch64', 's390x', 'ppc64le']

        def image_info(*args, go_arch, **kwargs):
            return {**info.return_value, 'config': {**info.return_value['config'], 'architecture': go_arch}}

        info.side_effect = image_info
        with patch.object(self.merger, '_inspect_reuse_output', info):
            self.assertIsNotNone(await self.merger._find_reusable_build('quay.io/test/fbc'))
        self.assertEqual(
            [call.kwargs['go_arch'] for call in info.await_args_list], ['amd64', 'arm64', 's390x', 'ppc64le']
        )
        info.side_effect = ChildProcessError('image no longer exists')
        with patch.object(self.merger, '_inspect_reuse_output', info):
            self.assertIsNone(await self.merger._find_reusable_build('quay.io/test/fbc'))

    async def test_reuse_checks_live_registry_even_when_cached_metadata_is_valid(self):
        _, record, _, _, info = await self._reuse_fixture()
        self.merger._build_arches = record.arches = ['x86_64', 'aarch64', 's390x', 'ppc64le']
        self.merger.registry_auth = '/tmp/test-registry-auth.json'

        async def inspect(cmd, **kwargs):
            self.assertTrue(kwargs['check'])
            self.assertEqual(cmd[:5], ['oc', 'image', 'info', '-o', 'json'])
            self.assertEqual(cmd[-1], record.image_pullspec)
            self.assertIn('--registry-config=/tmp/test-registry-auth.json', cmd)
            arch = next(arg.split('=', 1)[1] for arg in cmd if arg.startswith('--filter-by-os='))
            output = copy.deepcopy(info.return_value)
            output['config']['architecture'] = arch
            return 0, json.dumps(output), ''

        with (
            patch('doozerlib.backend.konflux_fbc_merge.util.oc_image_info_for_arch_async', info) as cached,
            patch(
                'doozerlib.backend.konflux_fbc_merge.exectools.cmd_gather_async', new=AsyncMock(side_effect=inspect)
            ) as live,
        ):
            self.assertIsNotNone(await self.merger._find_reusable_build('quay.io/test/fbc'))
            self.assertEqual(live.await_count, 4)
            live.side_effect = ChildProcessError('image deleted from registry')
            self.assertIsNone(await self.merger._find_reusable_build('quay.io/test/fbc'))
        cached.assert_not_awaited()

    async def test_older_matching_candidate_can_be_reused(self):
        _, record, provenance, read, info = await self._reuse_fixture()
        newer = copy.deepcopy(record)
        newer.nvr = 'newer-unified-build'

        async def candidates(**kwargs):
            self.assertEqual(kwargs['where']['outcome'], 'success')
            yield newer
            yield record

        self.merger.db.search_builds_by_fields = candidates
        read.side_effect = [{**provenance, 'inputs': []}, provenance]
        with patch.object(self.merger, '_inspect_reuse_output', info):
            result = await self.merger._find_reusable_build('quay.io/test/fbc')
        self.assertEqual(result['nvr'], record.nvr)

    @parameterized.expand(['nvr', 'name', 'digest', 'architecture'])
    async def test_mismatched_output_metadata_requires_rebuilding(self, field):
        _, _, _, _, info = await self._reuse_fixture()
        if field == 'digest':
            info.return_value['listDigest'] = 'sha256:' + 'e' * 64
        elif field == 'architecture':
            info.return_value['config']['architecture'] = 'arm64'
        else:
            info.return_value['config']['config']['Labels']['com.redhat.art.' + field] = 'different'
        with patch.object(self.merger, '_inspect_reuse_output', info):
            self.assertIsNone(await self.merger._find_reusable_build('quay.io/test/fbc'))

    async def test_provenance_is_read_from_the_recorded_commit(self):
        _, record, provenance, _, _ = await self._reuse_fixture()
        repo = Mock()
        repo.get_contents.return_value.decoded_content = json.dumps(provenance).encode()
        with patch('doozerlib.backend.konflux_fbc_merge.get_github_client_for_org') as github:
            github.return_value.get_repo.return_value = repo
            result = LayeredFbcMerger._read_build_provenance(self.merger, record)
        github.assert_called_once_with('openshift-priv')
        github.return_value.get_repo.assert_called_once_with('openshift-priv/art-fbc')
        repo.get_contents.assert_called_once_with('unified-provenance.json', ref=record.rebase_commitish)
        self.assertEqual(result, provenance)

    async def test_invalid_or_unavailable_provenance_falls_back_to_building(self):
        _, _, _, read, _ = await self._reuse_fixture()
        for invalid in (None, [], {'inputs': None}):
            with self.subTest(invalid=invalid):
                read.return_value = invalid
                self.assertIsNone(await self.merger._find_reusable_build('quay.io/test/fbc'))
        read.side_effect = OSError('source commit unavailable')
        self.assertIsNone(await self.merger._find_reusable_build('quay.io/test/fbc'))

    async def test_build_overrides_bypass_reuse(self):
        _, _, _, read, _ = await self._reuse_fixture()
        for field, value in (
            ('skip_checks', True),
            ('skip_fips_check', True),
            ('skip_tasks', ('task',)),
            ('plr_template', 'https://custom/template'),
        ):
            with self.subTest(field=field):
                original = getattr(self.merger, field)
                setattr(self.merger, field, value)
                self.assertIsNone(await self.merger._find_reusable_build('quay.io/test/fbc'))
                setattr(self.merger, field, original)
        read.assert_not_called()

    def _build_fixture(self):
        self.merger.dry_run = False
        client = self.merger._konflux_client
        client.ensure_git_auth_secret = AsyncMock(return_value='git-auth-merge')
        client.delete_git_auth_secret = AsyncMock()
        client.token_refresh_loop = AsyncMock()
        client.resource_url.return_value = 'https://konflux.example/build'
        plr = PipelineRunInfo(
            {
                'metadata': {'name': 'unified-build', 'namespace': 'art-quay-tenant'},
                'status': {
                    'conditions': [{'type': 'Succeeded', 'status': 'True'}],
                    'results': [
                        {'name': 'IMAGE_URL', 'value': 'registry.example.com:5000/fbc:tag'},
                        {'name': 'IMAGE_DIGEST', 'value': 'sha256:' + 'd' * 64},
                    ],
                },
            },
            {},
        )
        self.merger._start_build = AsyncMock(return_value=plr)
        client.wait_for_pipelinerun = AsyncMock(return_value=plr)
        client.verify_enterprise_contract = AsyncMock(
            return_value=ECVerificationResult('https://konflux.example/ec', False, [Mock()])
        )
        report = Mock()
        for method in ('set_status', 'configure_checks', 'observe', 'failed', 'finish_checks'):
            setattr(report, method, AsyncMock())
        self.enterContext(
            patch('doozerlib.backend.konflux_fbc_merge.get_reporter')
        ).return_value.component.return_value = report
        self.its_logs = self.enterContext(
            patch('doozerlib.backend.konflux_fbc_merge.record_its_taskruns', new_callable=AsyncMock)
        )
        repo = SimpleNamespace(https_url='https://github.com/openshift-priv/art-fbc', commit_hash='a' * 40)
        return repo, plr, report

    @parameterized.expand(
        [
            ('quay', 'fbc-art-quay-stage'),
            ('rhacm2', 'fbc-art-acm-stage'),
            ('multicluster-engine', 'fbc-art-acm-stage'),
            ('cluster-observability-operator', 'fbc-art-coo-stage'),
            ('mta', 'fbc-art-mta-stage'),
            ('oadp', 'fbc-art-oadp-stage'),
            ('ocp', 'fbc-ocp-art-stage'),
        ]
    )
    async def test_build_verifies_before_recording_success(self, product, policy_name):
        repo, _, report = self._build_fixture()
        self.merger.product = product

        async def verify(**kwargs):
            outcomes = [call.args[0].outcome for call in self.merger.db.add_build.call_args_list]
            self.assertEqual(outcomes, [KonfluxBuildOutcome.PENDING])
            return ECVerificationResult('https://konflux.example/ec', False, [Mock()])

        client = self.merger._konflux_client
        client.verify_enterprise_contract.side_effect = verify
        await self.merger._build(repo, 'quay.io/test/fbc:tag', None)
        client.verify_enterprise_contract.assert_awaited_once_with(
            namespace='art-quay-tenant',
            application_name=self.merger.get_application_name(self.merger.group),
            component_name=self.merger.identity,
            image_pullspec='registry.example.com:5000/fbc@sha256:' + 'd' * 64,
            source_url=repo.https_url,
            commit_sha=repo.commit_hash,
            ec_policy=f'rhtap-releng-tenant/{policy_name}',
            logger=ANY,
            on_check_update=report.check_callback.return_value,
        )
        record = self.merger.db.add_build.call_args.args[0]
        self.assertEqual(record.outcome, KonfluxBuildOutcome.SUCCESS)
        self.assertEqual(record.ec_pipeline_url, 'https://konflux.example/ec')
        self.its_logs.assert_awaited_once_with(ANY, record, self.merger._logger)
        self.assertEqual(report.observe.await_count, 2)
        report.configure_checks.assert_awaited_once_with([{'kind': 'conforma', 'name': 'Conforma', 'blocking': True}])
        report.check_callback.assert_called_once_with('conforma')
        report.finish_checks.assert_awaited_once()

    async def test_verification_failure_preserves_image_and_does_not_rebuild(self):
        repo, _, report = self._build_fixture()
        client = self.merger._konflux_client
        client.verify_enterprise_contract.return_value.ec_failed = True
        with self.assertRaisesRegex(KonfluxFbcBuildError, 'ITS_ERROR'):
            await self.merger._build(repo, 'quay.io/test/fbc:tag', None)
        self.merger._start_build.assert_awaited_once()
        records = [call.args[0] for call in self.merger.db.add_build.call_args_list]
        self.assertEqual(
            [record.outcome for record in records], [KonfluxBuildOutcome.PENDING, KonfluxBuildOutcome.ITS_ERROR]
        )
        self.assertEqual(records[-1].image_pullspec, 'registry.example.com:5000/fbc@sha256:' + 'd' * 64)
        self.assertEqual(records[-1].ec_pipeline_url, 'https://konflux.example/ec')
        self.its_logs.assert_awaited_once_with(
            client.verify_enterprise_contract.return_value.pipeline_runs, records[-1], ANY
        )
        report.failed.assert_awaited_once()
        report.finish_checks.assert_awaited_once()
        client.delete_git_auth_secret.assert_awaited_once()

    @parameterized.expand([('IMAGE_URL',), ('IMAGE_DIGEST',)])
    async def test_missing_image_results_never_records_success(self, missing):
        repo, plr, _ = self._build_fixture()
        data = plr.to_dict()
        data['status']['results'] = [result for result in data['status']['results'] if result['name'] != missing]
        self.merger._konflux_client.wait_for_pipelinerun.return_value = PipelineRunInfo(data, {})
        with self.assertRaisesRegex(ValueError, 'no image URL or digest for Conforma'):
            await self.merger._build(repo, 'quay.io/test/fbc:tag', None)
        self.merger._konflux_client.verify_enterprise_contract.assert_not_awaited()
        self.assertEqual(
            [call.args[0].outcome for call in self.merger.db.add_build.call_args_list], [KonfluxBuildOutcome.PENDING]
        )

    async def test_no_policy_skips_verification(self):
        repo, _, report = self._build_fixture()
        self.merger.product = 'oc-mirror'
        await self.merger._build(repo, 'quay.io/test/fbc:tag', None)
        self.merger._konflux_client.verify_enterprise_contract.assert_not_awaited()
        self.assertEqual(self.merger.db.add_build.call_args.args[0].outcome, KonfluxBuildOutcome.SUCCESS)
        report.configure_checks.assert_awaited_once_with([])
        self.its_logs.assert_not_awaited()

    async def test_existing_source_build_also_verifies(self):
        repo, _, _ = self._build_fixture()
        self.merger.build_source = repo
        with patch.object(self.merger, '_prepare_existing_source', new_callable=AsyncMock):
            result = await self.merger.merge('quay.io/test/fbc', skip_rebase=True)
        self.merger._konflux_client.verify_enterprise_contract.assert_awaited_once()
        self.assertFalse(result['reused'])
        self.assertEqual(self.merger.db.add_build.call_args.args[0].outcome, KonfluxBuildOutcome.SUCCESS)

    async def test_build_failure_never_verifies(self):
        repo, plr, _ = self._build_fixture()
        data = plr.to_dict()
        data['status']['conditions'][0]['status'] = 'False'
        self.merger._konflux_client.wait_for_pipelinerun.return_value = PipelineRunInfo(data, {})
        with self.assertRaises(KonfluxFbcBuildError):
            await self.merger._build(repo, 'quay.io/test/fbc:tag', None)
        self.assertEqual(self.merger._start_build.await_count, 2)
        self.merger._konflux_client.verify_enterprise_contract.assert_not_awaited()
        self.assertNotIn(
            KonfluxBuildOutcome.SUCCESS, [call.args[0].outcome for call in self.merger.db.add_build.call_args_list]
        )

    async def test_retries_and_records_failed_attempt_before_success(self):
        self._build_fixture()
        self.merger.dry_run = False
        self.merger._konflux_client.ensure_git_auth_secret = AsyncMock(return_value='git-auth-merge')
        self.merger._konflux_client.delete_git_auth_secret = AsyncMock()
        self.merger._konflux_client.token_refresh_loop = AsyncMock()
        failed = Mock()
        failed.find_condition.return_value = KubeCondition({'type': 'Succeeded', 'status': 'False', 'reason': 'Failed'})
        succeeded = Mock()
        succeeded.find_condition.return_value = KubeCondition(
            {'type': 'Succeeded', 'status': 'True', 'reason': 'Succeeded'}
        )
        for plr in (failed, succeeded):
            plr.to_dict.return_value = {
                'status': {
                    'results': [
                        {'name': 'IMAGE_URL', 'value': 'quay.io/test/fbc:tag'},
                        {'name': 'IMAGE_DIGEST', 'value': 'sha256:' + 'd' * 64},
                    ]
                }
            }
        self.merger._start_build = AsyncMock(side_effect=[failed, succeeded])
        self.merger._record_build = AsyncMock(wraps=self.merger._record_build)
        self.merger._konflux_client.wait_for_pipelinerun = AsyncMock(side_effect=[failed, succeeded])
        repo = SimpleNamespace(https_url='https://github.com/openshift-priv/art-fbc', commit_hash='a' * 40)
        await self.merger._build(repo, 'quay.io/example/art-fbc:tag', None)
        self.assertEqual(self.merger._start_build.await_count, 2)
        self.assertEqual(
            [call.args[2] for call in self.merger._record_build.await_args_list],
            [
                KonfluxBuildOutcome.PENDING,
                KonfluxBuildOutcome.BUILD_ERROR,
                KonfluxBuildOutcome.PENDING,
                KonfluxBuildOutcome.SUCCESS,
            ],
        )
        self.merger._konflux_client.delete_git_auth_secret.assert_awaited_once()
        self.assertEqual([call.args[0].arches for call in self.merger.db.add_build.call_args_list], [['x86_64']] * 4)

    async def test_source_group_rejects_other_products_and_targets(self):
        for config in (
            {'product': 'logging', 'OCP_TARGET_VERSIONS': ['4.20']},
            {'product': 'quay', 'OCP_TARGET_VERSIONS': ['5.0']},
        ):
            with (
                patch('doozerlib.backend.konflux_fbc_merge.GitData'),
                patch('doozerlib.backend.konflux_fbc_merge.BuildDataLoader') as loader,
            ):
                loader.return_value.load_group_config.return_value = config
                with self.assertRaisesRegex(ValueError, 'does not support product'):
                    self.merger._load_group('quay-3.18')

    async def test_source_group_reads_named_assembly_at_the_recorded_revision(self):
        revision = 'd' * 40
        config = {'product': 'quay', 'OCP_TARGET_VERSIONS': ['4.20']}
        with (
            patch('doozerlib.backend.konflux_fbc_merge.GitData') as gitdata,
            patch('doozerlib.backend.konflux_fbc_merge.BuildDataLoader') as loader,
        ):
            gitdata.return_value.commit_hash = revision
            loader.return_value.load_group_config.return_value = config
            self.assertEqual(
                self.merger._load_group('quay-3.18', revision=revision, assembly='3.18.5'), (config, revision)
            )
        self.assertEqual(gitdata.call_args.kwargs['commitish'], revision)
        self.assertEqual(loader.call_args.kwargs['commitish'], revision)
        loader.return_value.load_group_config.assert_called_once_with(assembly='3.18.5', releases_config=None)

    async def test_invalid_groups_and_revisions_never_reach_gitdata(self):
        for group in ('.', '..', '--detach', 'quay/3.18', 'quay-3..18'):
            with self.subTest(group=group), patch('doozerlib.backend.konflux_fbc_merge.GitData') as gitdata:
                with self.assertRaises(ValueError):
                    self.merger._load_group(group)
                gitdata.assert_not_called()
        with patch('doozerlib.backend.konflux_fbc_merge.GitData') as gitdata:
            with self.assertRaisesRegex(ValueError, 'Invalid source group revision'):
                self.merger._load_group('quay-3.18', revision='--detach')
            gitdata.assert_not_called()

    async def test_symlinked_clone_paths_are_rejected_without_touching_other_checkouts(self):
        root = Path(self.temp.name)
        outside = root / 'other-checkout'
        outside.mkdir()
        marker = outside / 'keep.txt'
        marker.write_text('preserve')
        base = root / 'fbc-merge-build-data'
        base.mkdir()
        (base / 'quay-3.18').symlink_to(outside, target_is_directory=True)
        with patch('doozerlib.backend.konflux_fbc_merge.GitData') as gitdata:
            with self.assertRaisesRegex(ValueError, 'escapes'):
                self.merger._load_group('quay-3.18')
        gitdata.assert_not_called()
        self.assertEqual(marker.read_text(), 'preserve')

    async def test_option_like_branch_is_rejected_before_creating_clients(self):
        with patch('doozerlib.backend.konflux_fbc_merge.KonfluxDb') as db:
            with self.assertRaisesRegex(ValueError, 'Invalid Git branch'):
                LayeredFbcMerger(
                    runtime=self.runtime, target_version='4.20', registry_auth=None, fbc_branch='--upload-pack=command'
                )
        db.assert_not_called()

    async def test_credential_urls_are_rejected_before_rebase_or_existing_source_logs(self):
        for branch in (None, 'codex/production'):
            for url in (
                'https://user:dummy-secret@example.invalid/fbc.git',
                'https://dummy-secret@github.com/example/fbc.git',
            ):
                with (
                    self.subTest(branch=branch, url=url),
                    self.assertNoLogs('doozerlib.backend.konflux_fbc', level='DEBUG'),
                ):
                    with patch('doozerlib.backend.konflux_fbc_merge.KonfluxDb') as db:
                        with self.assertRaisesRegex(ValueError, 'embedded credentials') as exc:
                            LayeredFbcMerger(
                                runtime=self.runtime,
                                target_version='4.20',
                                registry_auth=None,
                                fbc_branch=branch,
                                fbc_git_repo=url,
                            )
                    db.assert_not_called()
                    self.assertNotIn('dummy-secret', str(exc.exception))

    async def test_credential_bearing_source_record_is_rejected_before_clone(self):
        selected = self.merger.inputs[0]
        selected.record.rebase_repo_url = 'https://user:dummy-secret@github.com/example/fbc.git'
        self._fbc_query(selected.record)
        with patch.object(self.merger, '_load_group') as load:
            with self.assertRaisesRegex(ValueError, 'embedded credentials') as exc:
                await self.merger.prepare((selected.record.nvr,))
        load.assert_not_called()
        self.assertNotIn('dummy-secret', str(exc.exception))

    async def test_group_selections_must_be_consistent_for_every_operator(self):
        selected = [
            source(
                '3.18',
                [
                    package(pkg, 'stable-3.18'),
                    channel('stable-3.18', [{'name': f'{pkg}.v3.18.1'}], pkg),
                    bundle(f'{pkg}.v3.18.1', pkg),
                ],
                pkg=pkg,
            )
            for pkg in ('one', 'two')
        ]
        for i, item in enumerate(selected):
            item.record.image_pullspec = 'quay.io/test/fbc@sha256:' + str(i + 1) * 64
        inputs = {
            s.record.nvr: {
                'group': s.record.group,
                'assembly': '3.18.1',
                'group_revision': 'c' * 40,
                'operator': s.record.name.removesuffix('-fbc'),
                'pullspec': s.record.image_pullspec,
            }
            for s in selected
        }
        await self._prepare_inputs(selected, assembly_inputs=inputs)
        self.merger._load_group.assert_called_once_with('quay-3.18', revision='c' * 40, assembly='3.18.1')
        self.assertTrue(
            all(p['group_revision'] == p['assembly_group_revision'] for p in self.merger.provenance['inputs'])
        )
        for field, value in (('assembly', '3.18.2'), ('group_revision', 'd' * 40), ('group_revision', None)):
            changed = copy.deepcopy(inputs)
            changed[selected[1].record.nvr][field] = value
            expected = 'Invalid assembly provenance' if value is None else 'Conflicting assembly selections'
            with self.subTest(field=field, value=value), self.assertRaisesRegex(ValueError, expected):
                await self._prepare_inputs(selected, assembly_inputs=changed)
            self.assertEqual(self.merger._load_group.call_count, 1)

    async def test_resolved_revision_must_equal_the_requested_assembly_revision(self):
        selected = source('3.18', [package()])
        inputs = {
            selected.record.nvr: {
                'group': selected.record.group,
                'assembly': '3.18.1',
                'group_revision': 'd' * 40,
                'operator': 'quay-operator',
                'pullspec': selected.record.image_pullspec,
            }
        }
        with self.assertRaisesRegex(ValueError, 'Resolved source group revision'):
            await self._prepare_inputs([selected], assembly_inputs=inputs)
