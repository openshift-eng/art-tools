import unittest
from unittest.mock import Mock, patch

from artcommonlib.model import Model
from elliottlib.cli.process_release_from_fbc_bugs_cli import process_bugs
from elliottlib.util import get_component_by_delivery_repo


class TestDeliveryRepoLookup(unittest.TestCase):
    def setUp(self):
        self.image = Mock()
        self.image.config = Model(
            {
                'delivery': {
                    'delivery_repo_names': ['quay/quay-bridge-rhel9-operator'],
                    'bundle_delivery_repo_name': 'quay/quay-bridge-operator-bundle',
                }
            }
        )
        self.image.get_component_name.return_value = 'quay-bridge-operator-container'
        self.runtime = Mock()
        self.runtime.image_metas.return_value = [self.image]

    def test_bundle_repository_matches_owning_image(self):
        self.assertEqual(
            get_component_by_delivery_repo(self.runtime, 'quay/quay-bridge-operator-bundle'),
            'quay-bridge-operator-container',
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


class TestBundleCveReleaseNotes(unittest.IsolatedAsyncioTestCase):
    @patch('elliottlib.cli.process_release_from_fbc_bugs_cli._create_jira_tracker')
    async def test_bundle_pscomponent_produces_cve_association(self, create_tracker):
        image = Mock()
        image.config = Model(
            {
                'delivery': {
                    'delivery_repo_names': ['quay/quay-bridge-rhel9-operator'],
                    'bundle_delivery_repo_name': 'quay/quay-bridge-operator-bundle',
                }
            }
        )
        image.distgit_key = 'quay-bridge-operator'
        image.get_component_name.return_value = 'quay-bridge-operator-container'
        runtime = Mock()
        runtime.group = 'quay-3.18'
        runtime.image_metas.return_value = [image]
        bug = Mock()
        bug.is_type_vulnerability.return_value = True
        bug.bug.fields.labels = [
            'CVE-2026-85466',
            'pscomponent:quay/quay-bridge-operator-bundle',
            'flaw:bz#2528216',
        ]
        create_tracker.return_value.get_bug.return_value = bug

        notes = await process_bugs(runtime, ['PROJQUAY-13105'])

        self.assertEqual(notes.type, 'RHSA')
        self.assertEqual(len(notes.cves), 1)
        self.assertEqual(notes.cves[0].key, 'CVE-2026-85466')
        self.assertEqual(notes.cves[0].component, 'quay-3-18-quay-bridge-operator')
        self.assertEqual({issue.id for issue in notes.issues.fixed}, {'PROJQUAY-13105', '2528216'})
