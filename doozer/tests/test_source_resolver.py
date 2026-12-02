from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, Mock, patch

from artcommonlib import constants, exectools
from artcommonlib.model import Missing, Model
from doozerlib.source_resolver import SourceResolution, SourceResolver
from flexmock import flexmock

from conftest import subprocess_calls_legit


class SourceResolverTestCase(TestCase):
    @staticmethod
    def create_source_resolver():
        return SourceResolver(
            sources_base_dir="/path/to/sources",
            cache_dir="/path/to/cache",
            group_config=Model(),
        )

    @patch("doozerlib.source_resolver.get_github_git_auth_env", return_value={"GIT_ASKPASS": "/tmp/askpass.sh"})
    @patch("doozerlib.source_resolver.art_util.ensure_github_https_url", side_effect=lambda u: u)
    def test_get_remote_branch_ref(self, mock_ensure, mock_auth):
        sr = self.create_source_resolver()
        flexmock(exectools).should_receive("cmd_assert").once().and_return("spam", "")
        res = sr._get_remote_branch_ref("giturl", "branch")
        self.assertEqual(res, "spam")

        flexmock(exectools).should_receive("cmd_assert").once().and_return("", "")
        self.assertIsNone(sr._get_remote_branch_ref("giturl", "branch"))

        flexmock(exectools).should_receive("cmd_assert").once().and_raise(Exception("whatever"))
        self.assertIsNone(sr._get_remote_branch_ref("giturl", "branch"))

    def test_detect_remote_source_branch(self):
        sr = self.create_source_resolver()
        source_details = dict(
            url='some_git_repo',
            branch=dict(
                target='main_branch',
                fallback='fallback_branch',
                stage='stage_branch',
            ),
        )

        # got a hit on the first branch
        flexmock(SourceResolver).should_receive("_get_remote_branch_ref").once().and_return("spam")
        self.assertEqual(("main_branch", "spam"), sr.detect_remote_source_branch(source_details, stage=False))

        # got a hit on the fallback branch
        (flexmock(SourceResolver).should_receive("_get_remote_branch_ref").and_return(None).and_return("eggs"))
        self.assertEqual(("fallback_branch", "eggs"), sr.detect_remote_source_branch(source_details, stage=False))

        # no target or fallback branch
        flexmock(SourceResolver).should_receive("_get_remote_branch_ref").and_return(None)
        with self.assertRaises(IOError):
            sr.detect_remote_source_branch(source_details, stage=False)

        # request stage branch, get it
        flexmock(SourceResolver).should_receive("_get_remote_branch_ref").once().and_return("spam")
        self.assertEqual(("stage_branch", "spam"), sr.detect_remote_source_branch(source_details, stage=True))

        # request stage branch, not there
        flexmock(SourceResolver).should_receive("_get_remote_branch_ref").once().and_return(None)
        with self.assertRaises(IOError):
            sr.detect_remote_source_branch(source_details, stage=True)

    def test_get_source_dir(self):
        source = Mock(source_path="/path/to/sources/foo")
        metadata = Mock()
        metadata.config.content.source.path = Missing
        self.assertEqual(Path("/path/to/sources/foo"), SourceResolver.get_source_dir(source, metadata, check=False))

        metadata.config.content.source.path = "subdir"
        self.assertEqual(
            Path("/path/to/sources/foo/subdir"), SourceResolver.get_source_dir(source, metadata, check=False)
        )

    def test_public_source_checkout_keeps_the_configured_build_repository(self):
        build_url = 'https://github.com/openshift-priv/installer'
        public_url = 'https://github.com/openshift/installer'
        meta = Mock(
            distgit_key='installer',
            commitish=None,
            config=Model({'content': {'source': {'git': {'url': build_url, 'branch': {'target': 'release-4.22'}}}}}),
        )
        config = Model({'public_upstreams': [{'private': build_url, 'public': public_url}]})
        source = SourceResolution(
            source_path='/tmp/public-checkout',
            url=public_url,
            branch='release-4.22',
            https_url=public_url,
            commit_hash='abcdef0',
            committer_date=datetime.fromtimestamp(0, timezone.utc),
            latest_tag='v1',
            has_public_upstream=False,
            public_upstream_url=public_url,
            public_upstream_branch='release-4.22',
        )
        with (
            TemporaryDirectory() as directory,
            patch('doozerlib.source_resolver.git_clone') as clone,
            patch('doozerlib.source_resolver.get_github_client_for_org') as github,
            patch.object(SourceResolver, 'detect_remote_source_branch') as check_branch,
            patch.object(SourceResolver, 'register_source_alias', return_value=source),
        ):
            resolver = SourceResolver(directory, None, config)
            repo = github.return_value.get_repo.return_value
            repo.visibility = 'public'
            checkout = resolver.resolve_public_source(meta)
            self.assertEqual(checkout.url, build_url)
            self.assertEqual(checkout.https_url, public_url)
            self.assertEqual(clone.call_args.args[0], public_url)
            self.assertIn('release-4.22', clone.call_args.kwargs['gitargs'])
            self.assertFalse(clone.call_args.kwargs['recurse_submodules'])
            self.assertEqual(check_branch.call_args.kwargs['use_source_fallback_branch'], 'never')

            clone.reset_mock()
            repo.visibility = 'private'
            with self.assertRaisesRegex(IOError, 'is not public'):
                resolver.resolve_public_source(meta)
            clone.assert_not_called()

    # SourceResolution tests
    def test_source_resolution_with_pull_url(self):
        """Test SourceResolution with separate pull URL."""
        resolution = SourceResolution(
            source_path="/path/to/source",
            url="https://push.example.com/repo.git",
            branch="main",
            https_url="https://push.example.com/repo.git",
            commit_hash="deadbeef",
            committer_date=datetime.fromtimestamp(0, timezone.utc),
            latest_tag="v1.0.0",
            has_public_upstream=False,
            public_upstream_url="https://push.example.com/repo.git",
            public_upstream_branch="main",
            pull_url="https://pull.example.com/repo.git",
        )

        self.assertEqual(resolution.url, "https://push.example.com/repo.git")
        self.assertEqual(resolution.pull_url, "https://pull.example.com/repo.git")

    def test_source_resolution_without_pull_url(self):
        """Test SourceResolution without pull URL defaults to None."""
        resolution = SourceResolution(
            source_path="/path/to/source",
            url="https://push.example.com/repo.git",
            branch="main",
            https_url="https://push.example.com/repo.git",
            commit_hash="deadbeef",
            committer_date=datetime.fromtimestamp(0, timezone.utc),
            latest_tag="v1.0.0",
            has_public_upstream=False,
            public_upstream_url="https://push.example.com/repo.git",
            public_upstream_branch="main",
        )

        self.assertEqual(resolution.url, "https://push.example.com/repo.git")
        self.assertEqual(resolution.pull_url, None)

    @patch("artcommonlib.util.convert_remote_git_to_https")
    def test_https_pull_url_property_with_pull_url(self, mock_convert):
        """Test https_pull_url property with separate pull URL."""
        mock_convert.return_value = "https://converted.pull.example.com/repo.git"

        resolution = SourceResolution(
            source_path="/path/to/source",
            url="https://push.example.com/repo.git",
            branch="main",
            https_url="https://push.example.com/repo.git",
            commit_hash="deadbeef",
            committer_date=datetime.fromtimestamp(0, timezone.utc),
            latest_tag="v1.0.0",
            has_public_upstream=False,
            public_upstream_url="https://push.example.com/repo.git",
            public_upstream_branch="main",
            pull_url="git@pull.example.com:repo.git",
        )

        result = resolution.https_pull_url
        mock_convert.assert_called_with("git@pull.example.com:repo.git")
        self.assertEqual(result, "https://converted.pull.example.com/repo.git")

    def test_https_pull_url_property_without_pull_url(self):
        """Test https_pull_url property without pull URL returns https_url."""
        resolution = SourceResolution(
            source_path="/path/to/source",
            url="https://push.example.com/repo.git",
            branch="main",
            https_url="https://push.example.com/repo.git",
            commit_hash="deadbeef",
            committer_date=datetime.fromtimestamp(0, timezone.utc),
            latest_tag="v1.0.0",
            has_public_upstream=False,
            public_upstream_url="https://push.example.com/repo.git",
            public_upstream_branch="main",
        )

        result = resolution.https_pull_url
        self.assertEqual(result, "https://push.example.com/repo.git")

    def test_detect_remote_source_branch_uses_pull_url(self):
        """Test that detect_remote_source_branch uses url_pull when available."""
        sr = self.create_source_resolver()
        source_details = dict(
            url='https://push.example.com/repo.git',
            url_pull='https://pull.example.com/repo.git',
            branch=dict(
                target='main_branch',
                fallback='fallback_branch',
            ),
        )

        # Mock the _get_remote_branch_ref to expect pull URL
        flexmock(SourceResolver).should_receive("_get_remote_branch_ref").with_args(
            'https://pull.example.com/repo.git', 'main_branch'
        ).once().and_return("commit_hash")

        result = sr.detect_remote_source_branch(source_details, stage=False)
        self.assertEqual(result, ("main_branch", "commit_hash"))

    def test_detect_remote_source_branch_falls_back_to_url(self):
        """Test that detect_remote_source_branch falls back to url when url_pull is not available."""
        sr = self.create_source_resolver()
        source_details = dict(
            url='https://push.example.com/repo.git',
            branch=dict(
                target='main_branch',
                fallback='fallback_branch',
            ),
        )

        # Mock the _get_remote_branch_ref to expect main URL
        flexmock(SourceResolver).should_receive("_get_remote_branch_ref").with_args(
            'https://push.example.com/repo.git', 'main_branch'
        ).once().and_return("commit_hash")

        result = sr.detect_remote_source_branch(source_details, stage=False)
        self.assertEqual(result, ("main_branch", "commit_hash"))

    # Branch protection tests (ART-14540)
    @patch("doozerlib.source_resolver.get_github_client_for_org")
    def test_check_branch_protection_protected(self, mock_get_client):
        """
        Test that _check_branch_protection returns True when the branch is protected.
        """
        mock_branch = Mock(protected=True)
        mock_get_client.return_value.get_repo.return_value.get_branch.return_value = mock_branch
        result = SourceResolver._check_branch_protection("git@github.com:openshift/etcd.git", "openshift-4.19")
        self.assertTrue(result)
        mock_get_client.assert_called_once_with("openshift")
        mock_get_client.return_value.get_repo.assert_called_with("openshift/etcd")
        mock_get_client.return_value.get_repo.return_value.get_branch.assert_called_with("openshift-4.19")

    @patch("doozerlib.source_resolver.get_github_client_for_org")
    def test_check_branch_protection_unprotected(self, mock_get_client):
        """
        Test that _check_branch_protection returns False when the branch is not protected.
        """
        mock_branch = Mock(protected=False)
        mock_get_client.return_value.get_repo.return_value.get_branch.return_value = mock_branch
        result = SourceResolver._check_branch_protection("https://github.com/openshift/etcd", "openshift-4.19")
        self.assertFalse(result)

    @patch("doozerlib.source_resolver.get_github_client_for_org")
    def test_check_branch_protection_not_found(self, mock_get_client):
        """
        Test that _check_branch_protection returns True (fail-open) when repo/branch
        is not found (404). Let the clone step surface the real error.
        """
        from github import UnknownObjectException

        mock_get_client.return_value.get_repo.return_value.get_branch.side_effect = UnknownObjectException(
            404, {"message": "Not Found"}, None
        )
        result = SourceResolver._check_branch_protection("https://github.com/openshift/etcd", "openshift-4.19")
        self.assertTrue(result)

    @patch("doozerlib.source_resolver.get_github_client_for_org")
    def test_check_branch_protection_api_error(self, mock_get_client):
        """
        Test that _check_branch_protection returns True on GitHub API errors
        (don't block builds on API issues).
        """
        from github import GithubException

        mock_get_client.return_value.get_repo.return_value.get_branch.side_effect = GithubException(
            500, {"message": "Internal Server Error"}, None
        )
        result = SourceResolver._check_branch_protection("https://github.com/openshift/etcd", "openshift-4.19")
        self.assertTrue(result)

    @patch("doozerlib.source_resolver.get_github_client_for_org")
    def test_check_branch_protection_network_error(self, mock_get_client):
        """
        Test that _check_branch_protection returns True on network errors.
        """
        mock_get_client.return_value.get_repo.side_effect = Exception("Connection refused")
        result = SourceResolver._check_branch_protection("https://github.com/openshift/etcd", "openshift-4.19")
        self.assertTrue(result)

    def test_check_branch_protection_non_github(self):
        """
        Test that _check_branch_protection skips non-GitHub repos.
        """
        result = SourceResolver._check_branch_protection("https://gitlab.internal.example.com/org/repo", "main")
        self.assertTrue(result)

    @patch("doozerlib.source_resolver.get_github_client_for_org")
    def test_check_branch_protection_auth_failure_failopen(self, mock_get_client):
        """
        Test that _check_branch_protection returns True (fail-open) when auth fails.
        """
        mock_get_client.side_effect = EnvironmentError("No credentials configured")
        result = SourceResolver._check_branch_protection("https://github.com/openshift/etcd", "openshift-4.19")
        self.assertTrue(result)

    @patch("doozerlib.source_resolver.get_github_client_for_org")
    def test_check_branch_protection_special_chars_in_branch(self, mock_get_client):
        """
        Test that branch names with special characters are passed correctly to PyGithub.
        """
        mock_branch = Mock(protected=True)
        mock_get_client.return_value.get_repo.return_value.get_branch.return_value = mock_branch
        SourceResolver._check_branch_protection("https://github.com/openshift/etcd", "release/4.19")
        mock_get_client.return_value.get_repo.return_value.get_branch.assert_called_with("release/4.19")

    # ART-24447: resolve_source must skip public upstream fetch for fork builds
    @patch("doozerlib.source_resolver.get_github_git_auth_env", return_value={})
    @patch("doozerlib.source_resolver.get_github_client_for_org")
    @patch("doozerlib.source_resolver.git_clone")
    def test_resolve_source_fetches_public_upstream_for_normal_build(self, mock_clone, mock_gh, mock_auth):
        """Normal build (no url_pull): public upstream IS fetched."""
        group_config = Model(
            dict(
                public_upstreams=[
                    {"private": "https://github.com/openshift-priv", "public": "https://github.com/openshift"}
                ],
            )
        )
        sr = SourceResolver(
            sources_base_dir="/tmp/sources",
            cache_dir="/tmp/cache",
            group_config=group_config,
        )
        meta = Mock()
        meta.qualified_key = "image/test-image"
        meta.distgit_key = "test-image"
        meta.namespace = "image"
        meta.name = "test-image"
        meta.prevent_cloning = False
        meta.commitish = None
        meta.config.content.source = Model(
            dict(
                git=dict(
                    url="https://github.com/openshift-priv/test-repo",
                    branch=dict(target="release-4.18"),
                ),
            )
        )

        resolution = SourceResolution(
            source_path="/tmp/sources/test",
            url="https://github.com/openshift-priv/test-repo",
            branch="release-4.18",
            https_url="https://github.com/openshift-priv/test-repo",
            commit_hash="abc123",
            committer_date=datetime.fromtimestamp(0, timezone.utc),
            latest_tag="v1.0",
            has_public_upstream=True,
            public_upstream_url="https://github.com/openshift/test-repo",
            public_upstream_branch="release-4.18",
        )

        def fake_register(alias, path):
            sr.source_resolutions[alias] = resolution
            return resolution

        flexmock(SourceResolver).should_receive("detect_remote_source_branch").and_return(("release-4.18", "abc123"))
        flexmock(SourceResolver).should_receive("_check_branch_protection").and_return(True)
        flexmock(SourceResolver).should_receive("setup_and_fetch_public_upstream_source").once()
        flexmock(sr).should_receive("register_source_alias").replace_with(fake_register)

        sr.resolve_source(meta)

    @patch("doozerlib.source_resolver.get_github_git_auth_env", return_value={})
    @patch("doozerlib.source_resolver.get_github_client_for_org")
    @patch("doozerlib.source_resolver.git_clone")
    def test_resolve_source_skips_public_upstream_for_fork_build(self, mock_clone, mock_gh, mock_auth):
        """Fork build (url_pull set and differs from url): public upstream is NOT fetched."""
        group_config = Model(
            dict(
                public_upstreams=[
                    {"private": "https://github.com/openshift-priv", "public": "https://github.com/openshift"}
                ],
            )
        )
        sr = SourceResolver(
            sources_base_dir="/tmp/sources",
            cache_dir="/tmp/cache",
            group_config=group_config,
        )
        meta = Mock()
        meta.qualified_key = "image/test-image"
        meta.distgit_key = "test-image"
        meta.namespace = "image"
        meta.name = "test-image"
        meta.prevent_cloning = False
        meta.commitish = None
        meta.config.content.source = Model(
            dict(
                git=dict(
                    url="https://github.com/openshift-priv/test-repo",
                    url_pull="https://github.com/myuser/test-repo-fork",
                    branch=dict(target="my-feature-branch"),
                ),
            )
        )

        resolution = SourceResolution(
            source_path="/tmp/sources/test",
            url="https://github.com/openshift-priv/test-repo",
            branch="my-feature-branch",
            https_url="https://github.com/openshift-priv/test-repo",
            commit_hash="def456",
            committer_date=datetime.fromtimestamp(0, timezone.utc),
            latest_tag="v1.0",
            has_public_upstream=True,
            public_upstream_url="https://github.com/openshift/test-repo",
            public_upstream_branch="my-feature-branch",
            pull_url="https://github.com/myuser/test-repo-fork",
        )

        def fake_register(alias, path):
            sr.source_resolutions[alias] = resolution
            return resolution

        flexmock(SourceResolver).should_receive("detect_remote_source_branch").and_return(
            ("my-feature-branch", "def456")
        )
        flexmock(SourceResolver).should_receive("_check_branch_protection").and_return(True)
        # setup_and_fetch_public_upstream_source must NOT be called
        flexmock(SourceResolver).should_receive("setup_and_fetch_public_upstream_source").never()
        flexmock(exectools).should_receive("cmd_assert").with_args(
            "git remote set-url --push origin https://github.com/openshift-priv/test-repo"
        ).and_return(("", ""))
        flexmock(sr).should_receive("register_source_alias").replace_with(fake_register)

        sr.resolve_source(meta)

    @patch("doozerlib.source_resolver.get_github_git_auth_env")
    def test_setup_and_fetch_public_upstream_source_uses_auth(self, mock_auth):
        """
        Test that setup_and_fetch_public_upstream_source passes auth env to git fetch.
        """
        mock_auth.return_value = {"GIT_ASKPASS": "/tmp/askpass.sh", "GIT_PASSWORD": "token123"}
        flexmock(exectools).should_receive("cmd_assert").with_args(["git", "-C", "/src", "remote"]).once().and_return(
            "origin", ""
        )
        flexmock(exectools).should_receive("cmd_assert").with_args(
            ["git", "-C", "/src", "remote", "add", "--", "public_upstream", "https://github.com/openshift/repo"]
        ).once().and_return("", "")

        expected_env = {**constants.GIT_NO_PROMPTS, "GIT_ASKPASS": "/tmp/askpass.sh", "GIT_PASSWORD": "token123"}
        flexmock(exectools).should_receive("cmd_assert").with_args(
            ["git", "-C", "/src", "fetch", "--", "public_upstream", "main"],
            retries=3,
            set_env=expected_env,
        ).once().and_return("", "")

        SourceResolver.setup_and_fetch_public_upstream_source("https://github.com/openshift/repo", "main", "/src")
        mock_auth.assert_called_once_with(url="https://github.com/openshift/repo")


class TestSourceResolutionIsForkBuild(IsolatedAsyncioTestCase):
    """Tests for fork detection and public fork source verification."""

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.source_dir = Path(directory.name)
        self.source = self._make_source_resolution(
            url='git@github.com:openshift-priv/router.git',
            pull_url='git@github.com:developer/router-fork.git',
        )
        self.source.commit_hash = 'a' * 40

    def _make_source_resolution(self, url: str, pull_url=None):
        """Helper to create a SourceResolution with the given url and pull_url."""
        from datetime import datetime, timezone

        return SourceResolution(
            source_path="/tmp/source",
            url=url,
            branch="release-4.18",
            https_url=url.replace("git@github.com:", "https://github.com/").rstrip(".git"),
            commit_hash="abc123def456789",
            committer_date=datetime.now(timezone.utc),
            latest_tag="v4.18.0",
            has_public_upstream=True,
            public_upstream_url="https://github.com/openshift/router",
            public_upstream_branch="release-4.18",
            pull_url=pull_url,
        )

    def test_is_fork_build_pull_url_none(self):
        """When pull_url is None, is_fork_build should be False."""
        source = self._make_source_resolution(
            url="git@github.com:openshift-priv/router.git",
            pull_url=None,
        )
        self.assertFalse(source.is_fork_build)

    def test_is_fork_build_pull_url_equals_url(self):
        """When pull_url equals url, is_fork_build should be False."""
        source = self._make_source_resolution(
            url="git@github.com:openshift-priv/router.git",
            pull_url="git@github.com:openshift-priv/router.git",
        )
        self.assertFalse(source.is_fork_build)

    def test_is_fork_build_pull_url_differs_from_url(self):
        """When pull_url differs from url (fork build), is_fork_build should be True."""
        source = self._make_source_resolution(
            url="git@github.com:openshift-priv/router.git",
            pull_url="git@github.com:myuser/router-fork.git",
        )
        self.assertTrue(source.is_fork_build)

    def _mock_github_response(self, status=200, refs=None):
        patcher = patch('doozerlib.source_resolver.aiohttp.ClientSession')
        client = patcher.start()
        self.addCleanup(patcher.stop)
        session = MagicMock()
        client.return_value.__aenter__.return_value = session
        response = session.get.return_value.__aenter__.return_value
        response.status = status
        response.json = AsyncMock(return_value=refs if refs is not None else [])
        return client, session, response

    def _git(self, *args):
        # core.hooksPath=/dev/null keeps this fixture repo from running whatever hooks the
        # developer's machine has configured globally, which could reach the network or touch
        # files outside this test's tmp dir -- exactly what subprocess_calls_legit forbids.
        output, _ = exectools.cmd_assert(['git', '-c', 'core.hooksPath=/dev/null', '-C', str(self.source_dir), *args])
        return output.strip()

    async def test_verifies_exact_commit_at_anonymous_branch_tip(self):
        client, session, _ = self._mock_github_response(
            refs=[{'ref': 'refs/heads/test', 'object': {'sha': self.source.commit_hash}}]
        )

        self.assertTrue(await SourceResolver.is_fork_commit_public(self.source, self.source_dir))
        self.assertFalse(client.call_args.kwargs['trust_env'])
        session.get.assert_called_once_with(
            'https://api.github.com/repos/developer/router-fork/git/matching-refs/',
            allow_redirects=False,
        )

    @subprocess_calls_legit("builds a real local git fixture repo under a tmp dir to test ancestry checks; no network")
    async def test_checks_ancestry_against_advertised_branch_and_annotated_tag(self):
        self._git('init', '--initial-branch=test')
        self._git('config', 'user.name', 'Test')
        self._git('config', 'user.email', 'test@example.com')
        self._git('commit', '--allow-empty', '--no-gpg-sign', '-m', 'source')
        self.source.commit_hash = self._git('rev-parse', 'HEAD')
        self._git('commit', '--allow-empty', '--no-gpg-sign', '-m', 'next')
        self._git('tag', '--annotate', '--no-sign', '-m', 'snapshot', 'snapshot')
        _, _, response = self._mock_github_response()

        for name, tip in (
            ('refs/heads/test', self._git('rev-parse', 'HEAD')),
            ('refs/tags/snapshot', self._git('rev-parse', 'refs/tags/snapshot')),
        ):
            with self.subTest(ref=name):
                response.json.return_value = [{'ref': name, 'object': {'sha': tip}}]
                self.assertTrue(await SourceResolver.is_fork_commit_public(self.source, self.source_dir))

        response.json.return_value = [
            {'ref': 'refs/heads/test', 'object': {'sha': 'b' * 40}},
            {'ref': 'refs/pull/1/head', 'object': {'sha': self.source.commit_hash}},
        ]
        self.assertFalse(await SourceResolver.is_fork_commit_public(self.source, self.source_dir))

    async def test_unverifiable_github_response_fails_closed(self):
        _, session, response = self._mock_github_response()
        for status in (302, 403, 404, 429, 500):
            with self.subTest(status=status):
                response.status = status
                self.assertFalse(await SourceResolver.is_fork_commit_public(self.source, self.source_dir))

        session.get.return_value.__aenter__.side_effect = TimeoutError
        self.assertFalse(await SourceResolver.is_fork_commit_public(self.source, self.source_dir))

    async def test_non_github_pull_url_fails_closed(self):
        client, _, _ = self._mock_github_response()
        self.source.pull_url = 'https://git.example.com/developer/router-fork.git'
        self.assertFalse(await SourceResolver.is_fork_commit_public(self.source, self.source_dir))
        client.assert_not_called()
