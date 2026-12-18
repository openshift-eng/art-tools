import unittest
from unittest.mock import Mock, patch

from artcommonlib.model import Model
from elliottlib.cli.attach_cve_flaws_cli import (
    AttachCveFlaws,
    get_konflux_component_by_component,
)
from elliottlib.cli.process_release_from_fbc_bugs_cli import process_bugs
from elliottlib.imagecfg import ImageMetadata
from elliottlib.util import get_component_by_delivery_repo


def _operator_image():
    image = ImageMetadata.__new__(ImageMetadata)
    image.config = Model(
        {
            'update-csv': {'manifests-dir': 'manifests'},
            'distgit': {},
            'delivery': {
                'delivery_repo_names': ['quay/quay-bridge-rhel9-operator'],
                'bundle_delivery_repo_name': 'quay/quay-bridge-operator-bundle',
            },
        }
    )
    image.distgit_key = 'quay-bridge-operator'
    image._component_name = 'quay-bridge-operator-container'
    return image


class TestDeliveryRepoLookup(unittest.TestCase):
    def setUp(self):
        self.image = _operator_image()
        self.runtime = Mock()
        self.runtime.group = 'quay-3.18'
        self.runtime.image_metas.return_value = [self.image]

    def test_bundle_repository_matches_bundle_component(self):
        self.assertEqual(
            get_component_by_delivery_repo(self.runtime, 'quay/quay-bridge-operator-bundle'),
            'quay-bridge-operator-metadata-container',
        )
        self.assertEqual(
            self.image.config.delivery.delivery_repo_names,
            ['quay/quay-bridge-rhel9-operator'],
        )

    def test_image_repository_still_matches(self):
        self.assertEqual(
            get_component_by_delivery_repo(self.runtime, 'quay/quay-bridge-rhel9-operator'),
            'quay-bridge-operator-container',
        )

    def test_image_without_bundle_repository(self):
        del self.image.config.delivery['bundle_delivery_repo_name']
        self.assertEqual(
            get_component_by_delivery_repo(self.runtime, 'quay/quay-bridge-rhel9-operator'),
            'quay-bridge-operator-container',
        )
        self.assertIsNone(get_component_by_delivery_repo(self.runtime, 'quay/quay-bridge-operator-bundle'))

    def test_rhel_suffix_normalization_is_preserved(self):
        self.image.config.delivery.delivery_repo_names = ['quay/quay-bridge-operator-rhel8']
        for repo in ['quay/quay-bridge-operator', 'quay/quay-bridge-operator-rhel9']:
            with self.subTest(repo=repo):
                self.assertEqual(
                    get_component_by_delivery_repo(self.runtime, repo),
                    'quay-bridge-operator-container',
                )

    def test_unknown_repository_does_not_match(self):
        self.assertIsNone(get_component_by_delivery_repo(self.runtime, 'quay/another-operator-bundle'))

    def test_bundle_brew_component_override(self):
        self.image.config.distgit.bundle_component = 'custom-bundle-container'
        self.assertEqual(
            get_component_by_delivery_repo(self.runtime, 'quay/quay-bridge-operator-bundle'),
            'custom-bundle-container',
        )
        self.assertEqual(
            get_konflux_component_by_component(self.runtime, 'custom-bundle-container'),
            'quay-3-18-quay-bridge-operator-bundle',
        )

    def test_image_konflux_component_is_preserved(self):
        self.assertEqual(
            get_konflux_component_by_component(self.runtime, 'quay-bridge-operator-container'),
            'quay-3-18-quay-bridge-operator',
        )

    def test_bundle_konflux_component_override(self):
        self.image.config.konflux = {'component': {'bundle_name_override': 'custom-konflux-bundle'}}
        self.assertEqual(
            get_konflux_component_by_component(self.runtime, 'quay-bridge-operator-metadata-container'),
            'custom-konflux-bundle',
        )

    def test_bundle_short_name_override(self):
        self.image.config.bundle_name_override = 'custom-bundle'
        self.assertEqual(
            get_konflux_component_by_component(self.runtime, 'quay-bridge-operator-metadata-container'),
            'quay-3-18-custom-bundle',
        )

    def test_non_operator_has_no_bundle_component(self):
        del self.image.config['update-csv']
        self.assertIsNone(get_konflux_component_by_component(self.runtime, 'quay-bridge-operator-metadata-container'))

    def test_unknown_component_does_not_match(self):
        self.assertIsNone(get_konflux_component_by_component(self.runtime, 'unknown-container'))

    def test_exact_delivery_repositories_select_one_rhel_variant(self):
        self.runtime.group = 'openshift-5.1'
        images = []
        for el_target in (9, 10):
            image = _operator_image()
            image.distgit_key = f'test-operator-rhel{el_target}'
            image.config.delivery.delivery_repo_names = [f'openshift5/test-operator-rhel{el_target}']
            image.config.delivery.bundle_delivery_repo_name = f'openshift5/test-operator-bundle-rhel{el_target}'
            image.config.konflux = {'component': {'bundle_name_override': f'custom-bundle-rhel{el_target}'}}
            images.append(image)
        self.runtime.image_metas.return_value = images
        attached = {
            'ose-5-1-test-operator-rhel9',
            'ose-5-1-test-operator-rhel10',
            'custom-bundle-rhel9',
            'custom-bundle-rhel10',
        }
        for repo, expected in (
            ('openshift5/test-operator-rhel10', 'ose-5-1-test-operator-rhel10'),
            ('openshift5/test-operator-bundle-rhel10', 'custom-bundle-rhel10'),
        ):
            with self.subTest(repo=repo):
                result = AttachCveFlaws.get_cve_component_mapping(
                    self.runtime,
                    [Mock(id=101, alias=['CVE-2026-12345'])],
                    [Mock(id='OCPBUGS-1', whiteboard_component=repo)],
                    {'OCPBUGS-1': [101]},
                    attached,
                    konflux=True,
                )
                self.assertEqual(result, {'CVE-2026-12345': {expected}})


class TestBundleCveReleaseNotes(unittest.IsolatedAsyncioTestCase):
    @patch('elliottlib.cli.process_release_from_fbc_bugs_cli._create_jira_tracker')
    async def test_bundle_and_operator_cves_remain_distinct(self, create_tracker):
        runtime = Mock()
        runtime.group = 'quay-3.18'
        runtime.image_metas.return_value = [_operator_image()]
        bugs = {}
        for key, repo in [
            ('PROJQUAY-13105', 'quay/quay-bridge-operator-bundle'),
            ('PROJQUAY-13104', 'quay/quay-bridge-rhel9-operator'),
        ]:
            bug = Mock()
            bug.is_type_vulnerability.return_value = True
            bug.bug.fields.labels = ['CVE-2026-85466', f'pscomponent:{repo}', 'flaw:bz#2528216']
            bugs[key] = bug
        create_tracker.return_value.get_bug.side_effect = bugs.__getitem__

        notes = await process_bugs(runtime, list(bugs))

        self.assertEqual(notes.type, 'RHSA')
        self.assertEqual(len(notes.cves), 2)
        self.assertEqual(
            {(cve.key, cve.component) for cve in notes.cves},
            {
                ('CVE-2026-85466', 'quay-3-18-quay-bridge-operator-bundle'),
                ('CVE-2026-85466', 'quay-3-18-quay-bridge-operator'),
            },
        )
        self.assertEqual({issue.id for issue in notes.issues.fixed}, {*bugs, '2528216'})
