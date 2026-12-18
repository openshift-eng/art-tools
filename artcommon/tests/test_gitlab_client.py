"""
Unit tests for GitLabClient.
"""

import asyncio
import json
import unittest
from unittest.mock import MagicMock, patch

from requests import Response


class TestGitLabClient(unittest.TestCase):
    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_list_merge_requests_delegates_to_python_gitlab(self, mock_gitlab_class):
        """
        list_merge_requests should call project.mergerequests.list
        with the given state and extra kwargs.
        """
        from artcommonlib.gitlab import GitLabClient

        mock_gl = mock_gitlab_class.return_value
        mock_project = MagicMock()
        mock_gl.projects.get.return_value = mock_project
        mock_mr1 = MagicMock()
        mock_mr2 = MagicMock()
        mock_project.mergerequests.list.return_value = [mock_mr1, mock_mr2]

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        result = client.list_merge_requests("group/project", state="opened", target_branch="main")

        mock_gl.projects.get.assert_called_with("group/project")
        mock_project.mergerequests.list.assert_called_once_with(state="opened", get_all=True, target_branch="main")
        self.assertEqual(result, [mock_mr1, mock_mr2])

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_list_merge_requests_defaults_to_opened(self, mock_gitlab_class):
        """
        list_merge_requests should default state to 'opened'.
        """
        from artcommonlib.gitlab import GitLabClient

        mock_gl = mock_gitlab_class.return_value
        mock_project = MagicMock()
        mock_gl.projects.get.return_value = mock_project
        mock_project.mergerequests.list.return_value = []

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        client.list_merge_requests("group/project")

        mock_project.mergerequests.list.assert_called_once_with(state="opened", get_all=True)

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_list_merge_requests_reuses_prefetched_project(self, mock_gitlab_class):
        """A caller can avoid fetching a project it has already loaded."""
        from artcommonlib.gitlab import GitLabClient

        mock_gl = mock_gitlab_class.return_value
        mock_project = MagicMock()
        mock_project.mergerequests.list.return_value = []

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        client.list_merge_requests("group/project", project=mock_project)

        mock_gl.projects.get.assert_not_called()
        mock_project.mergerequests.list.assert_called_once_with(state="opened", get_all=True)

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_from_url_extracts_server_and_reads_token_from_env(self, mock_gitlab_class):
        """
        from_url should extract the server base URL and read GITLAB_TOKEN from env.
        """
        import os
        from unittest.mock import patch as mock_patch

        from artcommonlib.gitlab import GitLabClient

        with mock_patch.dict(os.environ, {"GITLAB_TOKEN": "env-token"}):
            client = GitLabClient.from_url("https://gitlab.cee.redhat.com/group/project/-/merge_requests/1")

        mock_gitlab_class.assert_called_once_with(
            "https://gitlab.cee.redhat.com", private_token="env-token", timeout=None
        )
        self.assertIsInstance(client, GitLabClient)

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_from_url_uses_explicit_token_over_env(self, mock_gitlab_class):
        """
        from_url should prefer an explicit token over the env var.
        """
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient.from_url("https://gitlab.example.com/project", gitlab_token="explicit-token")

        mock_gitlab_class.assert_called_once_with(
            "https://gitlab.example.com", private_token="explicit-token", timeout=None
        )
        self.assertIsInstance(client, GitLabClient)

    @patch("requests.Session.request")
    def test_default_and_explicit_timeout_cover_authentication_and_comment_requests(self, request):
        from artcommonlib.gitlab import GitLabClient

        for timeout in (None, 60):
            with self.subTest(timeout=timeout):
                request.reset_mock()
                payloads = iter(
                    [
                        {"id": 1, "username": "test-bot"},
                        {"id": 2, "path_with_namespace": "group/project"},
                        {"id": 3, "iid": 17},
                        {"id": 4, "body": "https://jenkins.example.com/job/verify/42"},
                    ]
                )

                def respond(**kwargs):
                    response = Response()
                    response.status_code = 200
                    response.headers["Content-Type"] = "application/json"
                    response.url = kwargs["url"]
                    response._content = json.dumps(next(payloads)).encode()
                    return response

                request.side_effect = respond
                options = {} if timeout is None else {"timeout": timeout}
                client = GitLabClient.from_url(
                    "https://gitlab.example.com/group/project/-/merge_requests/17", gitlab_token="fake-token", **options
                )
                note = client.add_mr_comment(
                    "https://gitlab.example.com/group/project/-/merge_requests/17",
                    "https://jenkins.example.com/job/verify/42",
                )

                self.assertEqual(note.id, 4)
                self.assertEqual(request.call_count, 4)
                self.assertTrue(request.call_args_list[0].kwargs["url"].endswith("/user"))
                self.assertTrue(request.call_args_list[-1].kwargs["url"].endswith("/notes"))
                for call in request.call_args_list:
                    self.assertEqual(call.kwargs["timeout"], timeout)


class TestMrApprovalUserResolution(unittest.TestCase):
    MR_URL = "https://gitlab.example.com/group/project/-/merge_requests/10"

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_preflight_resolves_users_without_accessing_an_mr(self, gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        client._client.users.list.side_effect = lambda username: [MagicMock(id={'alice': 1, 'bob': 2}[username])]
        self.assertEqual(client.validate_mr_approvers({'QE': ['alice', 'bob']}), {'QE': [1, 2]})
        client._client.projects.get.assert_not_called()

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_preflight_missing_user_reports_approval_rule(self, gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        client._client.users.list.return_value = []
        with self.assertRaisesRegex(ValueError, "Approval rule 'QE': Could not resolve GitLab username: missing"):
            client.validate_mr_approvers({'QE': ['missing']})
        client._client.projects.get.assert_not_called()

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_any_missing_username_preserves_existing_rules(self, gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        mr = gitlab_class.return_value.projects.get.return_value.mergerequests.get.return_value
        existing_rule = MagicMock()
        mr.approval_rules.list.return_value = [existing_rule]
        client._client.users.list.side_effect = lambda username: [] if username == 'missing' else [MagicMock(id=1)]

        for rules in (
            {'QE': ['missing']},
            {'QE': ['valid', 'missing']},
            {'Release': ['valid'], 'QE': ['missing']},
        ):
            with self.subTest(rules=rules):
                with self.assertRaisesRegex(ValueError, 'Could not resolve GitLab username: missing'):
                    asyncio.run(client.set_mr_approval_rules(self.MR_URL, rules, fail_on_missing_users=True))
                mr.approval_rules.list.assert_not_called()
                existing_rule.delete.assert_not_called()
                mr.approval_rules.create.assert_not_called()

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_resolves_every_rule_before_deleting_existing_rules(self, gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        mr = gitlab_class.return_value.projects.get.return_value.mergerequests.get.return_value
        existing_rule = MagicMock()
        mr.approval_rules.list.return_value = [existing_rule]
        users = {'alice': MagicMock(id=1), 'bob': MagicMock(id=2)}

        def resolve(username):
            existing_rule.delete.assert_not_called()
            return [users[username]]

        client._client.users.list.side_effect = resolve
        mr.approval_rules.create.side_effect = lambda data: MagicMock(users=[{'id': i} for i in data['user_ids']])
        asyncio.run(
            client.set_mr_approval_rules(
                self.MR_URL,
                {'QE': ['alice'], 'Release': ['bob']},
                fail_on_missing_users=True,
            )
        )
        existing_rule.delete.assert_called_once()
        self.assertEqual(client._client.users.list.call_count, 2)
        self.assertEqual(mr.approval_rules.create.call_count, 2)
        mr.approval_rules.create.assert_any_call({'name': 'QE', 'approvals_required': 1, 'user_ids': [1]})
        mr.approval_rules.create.assert_any_call({'name': 'Release', 'approvals_required': 1, 'user_ids': [2]})

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_dry_run_does_not_resolve_users(self, gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient("https://gitlab.example.com", "fake-token", dry_run=True)
        asyncio.run(client.set_mr_approval_rules(self.MR_URL, {'QE': ['missing']}, fail_on_missing_users=True))
        client._client.users.list.assert_not_called()
        client._client.projects.get.assert_not_called()


class TestParseMrUrl(unittest.TestCase):
    def test_valid_url(self):
        from artcommonlib.gitlab import GitLabClient

        path, iid = GitLabClient._parse_mr_url(
            "https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data/-/merge_requests/549"
        )
        self.assertEqual(path, "hybrid-platforms/art/ocp-shipment-data")
        self.assertEqual(iid, "549")

    def test_invalid_url_raises(self):
        from artcommonlib.gitlab import GitLabClient

        with self.assertRaises(ValueError):
            GitLabClient._parse_mr_url("https://gitlab.cee.redhat.com/group/project")


class TestAddMrComment(unittest.TestCase):
    """Tests for adding merge request comments."""

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_adds_comment(self, mock_gitlab_class):
        """Create a note containing the requested Markdown body."""
        from artcommonlib.gitlab import GitLabClient

        mock_mr = MagicMock()
        mock_project = MagicMock()
        mock_project.mergerequests.get.return_value = mock_mr
        mock_gitlab_class.return_value.projects.get.return_value = mock_project

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        client.add_mr_comment(
            "https://gitlab.example.com/group/project/-/merge_requests/10",
            "Superseded by MR 11",
        )

        mock_mr.notes.create.assert_called_once_with({'body': "Superseded by MR 11"})

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_dry_run_does_not_resolve_or_comment(self, mock_gitlab_class):
        """Avoid GitLab project and note operations during dry runs."""
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient("https://gitlab.example.com", "fake-token", dry_run=True)
        client.add_mr_comment(
            "https://gitlab.example.com/group/project/-/merge_requests/10",
            "Superseded by MR 11",
        )

        mock_gitlab_class.return_value.projects.get.assert_not_called()


class TestAddMrDependency(unittest.TestCase):
    MR_URL = "https://gitlab.example.com/group/project/-/merge_requests/10"
    BLOCKING_URL = "https://gitlab.example.com/group/project/-/merge_requests/5"
    CROSS_PROJECT_URL = "https://gitlab.example.com/other/repo/-/merge_requests/7"

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_same_project(self, mock_gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        mock_gl = mock_gitlab_class.return_value
        mock_project = MagicMock()
        mock_project.id = 42
        mock_gl.projects.get.return_value = mock_project

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        client.add_mr_dependency(self.MR_URL, self.BLOCKING_URL)

        mock_gl.http_post.assert_called_once_with(
            "/projects/42/merge_requests/10/blocks",
            query_data={"blocking_merge_request_iid": 5},
        )

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_cross_project(self, mock_gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        mock_gl = mock_gitlab_class.return_value

        project_a = MagicMock()
        project_a.id = 42
        project_b = MagicMock()
        project_b.id = 99

        def get_project(path):
            if path == "group/project":
                return project_a
            return project_b

        mock_gl.projects.get.side_effect = get_project

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        client.add_mr_dependency(self.MR_URL, self.CROSS_PROJECT_URL)

        mock_gl.http_post.assert_called_once_with(
            "/projects/42/merge_requests/10/blocks",
            query_data={"blocking_merge_request_iid": 7, "blocking_project_id": 99},
        )

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_dry_run_skips_api_call(self, mock_gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        mock_gl = mock_gitlab_class.return_value

        client = GitLabClient("https://gitlab.example.com", "fake-token", dry_run=True)
        client.add_mr_dependency(self.MR_URL, self.BLOCKING_URL)

        mock_gl.http_post.assert_not_called()


if __name__ == "__main__":
    unittest.main()


class TestAddMrLabels(unittest.TestCase):
    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_adds_labels_without_replacing_existing_labels_or_fetching_mr(self, gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        project = gitlab_class.return_value.projects.get.return_value
        result = client.add_mr_labels("https://gitlab.example.com/group/project/-/merge_requests/42", ["one", "two"])
        project.mergerequests.update.assert_called_once_with(42, add_labels="one,two")
        project.mergerequests.get.assert_not_called()
        self.assertIs(result, project.mergerequests.update.return_value)

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_dry_run_does_not_resolve_project_or_update_labels(self, gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient("https://gitlab.example.com", "fake-token", dry_run=True)
        client.add_mr_labels("https://gitlab.example.com/group/project/-/merge_requests/42", ["one"])
        gitlab_class.return_value.projects.get.assert_not_called()

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_api_failure_is_not_hidden(self, gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        gitlab_class.return_value.projects.get.return_value.mergerequests.update.side_effect = RuntimeError("403")
        with self.assertRaisesRegex(RuntimeError, "403"):
            client.add_mr_labels("https://gitlab.example.com/group/project/-/merge_requests/42", ["one"])

    @patch("artcommonlib.gitlab.gitlab.Gitlab")
    def test_replaces_outcome_in_one_update_preserving_unrelated_labels(self, gitlab_class):
        from artcommonlib.gitlab import GitLabClient

        client = GitLabClient("https://gitlab.example.com", "fake-token")
        project = gitlab_class.return_value.projects.get.return_value
        client.add_mr_labels(
            "https://gitlab.example.com/group/project/-/merge_requests/42",
            ["advisory-transition-success"],
            remove_labels=["advisory-transition-fail"],
        )
        project.mergerequests.update.assert_called_once_with(
            42, add_labels="advisory-transition-success", remove_labels="advisory-transition-fail"
        )
        project.mergerequests.get.assert_not_called()
