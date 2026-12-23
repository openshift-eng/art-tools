import logging
from datetime import datetime
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from artcommonlib.model import Model
from elliottlib.bzutil import JIRABug, JIRABugTracker
from elliottlib.cli.find_bugs_cli import FindBugsCli
from elliottlib.imagecfg import ImageMetadata
from github import GithubException, UnknownObjectException

MCO_PR = 'https://github.com/openshift/machine-config-operator/pull/6767'
CUTOFF = '2026-12-10T12:52:48+00:00'


def jira_issue(key):
    return SimpleNamespace(
        key=key,
        fields=SimpleNamespace(
            labels=[],
            summary='Add Azure routes timer',
            status=SimpleNamespace(name='Verified'),
            components=[SimpleNamespace(name='Machine Config Operator')],
            issuetype=SimpleNamespace(name='Bug'),
        ),
    )


class TestPayloadBugs(IsolatedAsyncioTestCase):
    def setUp(self):
        self.assembly = {'basis': {'time': CUTOFF}}
        self.db = Mock()
        self.build = SimpleNamespace(nvr='mco-4.22-1', commitish='dad921b')
        self.db.get_latest_build = AsyncMock(return_value=self.build)
        self.runtime = SimpleNamespace(
            logger=logging.getLogger(__name__),
            group='openshift-4.22',
            group_config=Model({}),
            build_system='konflux',
            assembly='4.22.26',
            assembly_basis_event=datetime.fromisoformat(CUTOFF),
            get_releases_config=lambda: Model({'releases': {'4.22.26': {'assembly': self.assembly}}}),
            get_default_advisories=lambda: {},
            get_major_minor=lambda: (4, 22),
            konflux_db=self.db,
            debug=False,
        )
        self.git = {
            'url': 'git@github.com:openshift-priv/machine-config-operator.git',
            'web': MCO_PR.split('/pull/')[0],
            'branch': {'target': 'release-4.22'},
        }
        self.data = SimpleNamespace(
            filename='mco.yml',
            path='images/mco.yml',
            key='mco',
            data={'name': 'mco', 'for_payload': True, 'el_target': 9, 'content': {'source': {'git': self.git}}},
        )
        self.runtime.image_metas = lambda: [ImageMetadata(self.runtime, self.data)]
        self.issue = jira_issue('OCPBUGS-141913')
        self.jira = Mock()
        self.jira.search_issues.return_value = [self.issue]
        self.jira._get_json.return_value = {
            'isLast': True,
            'values': [
                {
                    'created': '2026-12-11T05:38:51.607+0000',
                    'items': [{'field': 'status', 'fromString': 'On QA', 'toString': 'Verified'}],
                }
            ],
        }
        self.set_links(MCO_PR)
        with (
            patch.object(JIRABugTracker, 'login', return_value=self.jira),
            patch.object(JIRABugTracker, '_init_fields'),
        ):
            tracker = JIRABugTracker({'project': 'OCPBUGS', 'server': 'https://jira.example.com'})
        tracker.target_release = lambda: ['4.22.z']
        tracker.search = lambda *args, **kwargs: [JIRABug(i) for i in self.jira.search_issues.return_value]
        self.cli = FindBugsCli(
            self.runtime,
            permissive=False,
            output='json',
            cve_only=False,
            exclude_trackers=False,
            art_managed_trackers_only=False,
            filter_attached_bugs=False,
        )
        self.cli.bug_tracker = tracker
        self.github = self.enterContext(patch('elliottlib.payload_bugs.get_github_client_for_org'))
        self.repo = self.github.return_value.get_repo.return_value
        self.pr = SimpleNamespace(merged=True, merge_commit_sha='4f504d2', base=SimpleNamespace(ref='release-4.22'))
        self.repo.get_pull.return_value = self.pr
        self.repo.compare.return_value.status = 'ahead'

    def set_links(self, *urls):
        self.jira.remote_links.return_value = [SimpleNamespace(object=SimpleNamespace(url=url)) for url in urls]

    async def image_ids(self):
        result = await self.cli.find_bugs()
        return {bug.id for bug in result['image']}

    async def test_pre_fix_pin_excluded_even_when_stream_contains_fix(self):
        self.assembly['members'] = {'images': [{'distgit_key': 'mco', 'metadata': {'is': {'nvr': 'mco-4.22-0'}}}]}
        self.db.get_build_record_by_nvr = AsyncMock(return_value=SimpleNamespace(nvr='mco-4.22-0', commitish='99ef265'))
        self.repo.compare.return_value.status = 'behind'
        self.assertEqual(await self.image_ids(), set())
        self.repo.compare.assert_called_once_with('4f504d2', '99ef265')
        self.db.get_latest_build.assert_not_called()

    def pin_source(self, sha):
        metadata = {
            'is': {'nvr': 'mco-4.22-pinned'},
            'content': {'source': {'git': {'branch': {'target': sha}}}},
        }
        self.assembly['members'] = {'images': [{'distgit_key': 'mco', 'metadata': metadata}]}
        self.db.get_build_record_by_nvr = AsyncMock(return_value=SimpleNamespace(nvr='mco-4.22-pinned', commitish=sha))

    async def test_sha_pin_uses_configured_public_branch_for_pr(self):
        self.git['branch']['target'] = 'private-4.22'
        self.runtime.group_config.public_upstreams = [
            {'private': self.git['url'], 'public': self.git['web'], 'public_branch': 'release-4.22'}
        ]
        self.pin_source('a' * 40)
        self.assertEqual(await self.image_ids(), {self.issue.key})
        self.repo.compare.assert_called_once_with('4f504d2', 'a' * 40)
        self.db.get_latest_build.assert_not_called()

    async def test_sha_pin_uses_original_branch_and_cannot_be_masked_by_fixed_sibling(self):
        self.pin_source('b' * 40)
        sibling = SimpleNamespace(**{**vars(self.data), 'key': 'sibling'})
        self.runtime.image_metas = lambda: [ImageMetadata(self.runtime, data) for data in (sibling, self.data)]
        self.repo.compare.side_effect = [SimpleNamespace(status='ahead'), SimpleNamespace(status='behind')]

        self.assertEqual(await self.image_ids(), set())
        self.repo.compare.assert_called_with('4f504d2', 'b' * 40)
        self.db.get_build_record_by_nvr.assert_awaited_once()

    async def test_descendant_in_assembly_and_shared_lookups(self):
        self.jira.search_issues.return_value.append(jira_issue('OCPBUGS-2'))
        self.assertEqual(await self.image_ids(), {self.issue.key, 'OCPBUGS-2'})
        self.repo.get_pull.assert_called_once_with(6767)
        self.repo.compare.assert_called_once_with('4f504d2', 'dad921b')
        self.db.get_latest_build.assert_awaited_once()
        query = self.db.get_latest_build.call_args.kwargs
        self.assertEqual(query['completed_before'], datetime.fromisoformat(CUTOFF))
        self.assertFalse(query['embargoed'])

    async def test_verified_at_cutoff_bypasses_all_lookups(self):
        self.jira._get_json.return_value = {'isLast': True, 'values': []}
        self.assertEqual(await self.image_ids(), {self.issue.key})
        self.jira.remote_links.assert_not_called()
        self.db.get_latest_build.assert_not_called()
        self.github.assert_not_called()

    async def test_explicit_include_overrides_automatic_selection(self):
        self.assembly['issues'] = {'include': [{'id': self.issue.key}]}
        self.assertEqual(await self.image_ids(), {self.issue.key})
        self.jira.remote_links.assert_not_called()

    async def test_exact_private_source_match_needs_no_compare(self):
        self.set_links(MCO_PR.replace('/openshift/', '/openshift-priv/') + '#issuecomment-1')
        self.build.commitish = self.pr.merge_commit_sha
        self.assertEqual(await self.image_ids(), {self.issue.key})
        self.github.assert_called_once_with('openshift-priv')
        self.repo.compare.assert_not_called()

    async def test_all_matching_prs_required(self):
        self.set_links(MCO_PR, MCO_PR.replace('6767', '6789'))
        self.repo.get_pull.side_effect = [
            self.pr,
            SimpleNamespace(merged=True, merge_commit_sha='other', base=self.pr.base),
        ]
        self.repo.compare.side_effect = [SimpleNamespace(status='ahead'), SimpleNamespace(status='diverged')]
        self.assertEqual(await self.image_ids(), set())
        self.assertEqual(self.repo.compare.call_count, 2)

    async def test_no_matching_release_pr_excluded(self):
        self.set_links('https://example.com/unrelated', MCO_PR)
        self.pr.base.ref = 'main'
        self.assertEqual(await self.image_ids(), set())
        self.pr.base.ref = 'release-4.22'
        self.pr.merged = False
        self.assertEqual(await self.image_ids(), set())
        self.set_links()
        self.assertEqual(await self.image_ids(), set())
        self.db.get_latest_build.assert_not_called()
        self.repo.compare.assert_not_called()

    async def test_missing_source_revision_excluded(self):
        self.build.commitish = ''
        self.assertEqual(await self.image_ids(), set())
        self.repo.compare.assert_not_called()

    async def test_unavailable_pr_or_commit_excludes_only_affected_bug(self):
        other = jira_issue('OCPBUGS-2')
        self.jira.search_issues.return_value.append(other)
        history = self.jira._get_json.return_value
        self.jira._get_json.side_effect = lambda path, **kwargs: (
            history if self.issue.key in path else {'isLast': True, 'values': []}
        )
        self.repo.get_pull.side_effect = UnknownObjectException(404)
        self.assertEqual(await self.image_ids(), {other.key})
        self.repo.get_pull.side_effect = None
        self.repo.compare.side_effect = GithubException(404)
        self.assertEqual(await self.image_ids(), {other.key})

    async def test_github_outage_fails_sweep(self):
        self.repo.compare.side_effect = GithubException(503)
        with self.assertRaises(GithubException):
            await self.image_ids()

    async def test_tracker_and_extras_skip_ancestry(self):
        self.issue.fields.issuetype.name = 'Vulnerability'
        self.issue.fields.summary = '[openshift-4.22] Tracker'
        extra = jira_issue('OCPBUGS-3')
        extra.fields.components[0].name = 'Logging'
        self.jira.search_issues.return_value.append(extra)
        result = await self.cli.find_bugs()
        self.assertEqual({bug.id for bug in result['image']}, {self.issue.key})
        self.assertEqual({bug.id for bug in result['extras']}, {extra.key})
        self.jira.remote_links.assert_not_called()
        self.github.assert_not_called()
