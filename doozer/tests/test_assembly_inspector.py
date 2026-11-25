import asyncio
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, patch

from aiohttp import ClientConnectionError, ClientResponseError, RequestInfo
from artcommonlib.assembly import AssemblyIssueCode, AssemblyTypes
from artcommonlib.config.plashet import PlashetConfig
from artcommonlib.config.repo import ContentSet, PlashetRepo
from artcommonlib.config.repo import Repo as RepoConf
from artcommonlib.konflux.konflux_build_record import KonfluxBuildRecord
from artcommonlib.model import Model
from doozerlib.assembly_inspector import AssemblyInspector
from doozerlib.build_info import BrewBuildRecordInspector, KonfluxBuildRecordInspector
from doozerlib.image import ImageMetadata
from doozerlib.repodata import Repodata, Rpm
from doozerlib.repos import Repo
from multidict import CIMultiDict, CIMultiDictProxy
from tenacity import Future, RetryError
from yarl import URL

from conftest import subprocess_calls_legit


class TestAssemblyInspector(IsolatedAsyncioTestCase):
    async def test_check_image_source_repository(self):
        private_url = "https://example.com/private/component"
        public_url = "https://example.com/public/component"
        pinned_commit = "a" * 40
        runtime = MagicMock(
            releases_config=Model({"releases": {"custom": {"assembly": {"type": "custom", "visibility": "private"}}}}),
            group_config=Model({"public_upstreams": [{"private": private_url, "public": public_url}]}),
        )
        image = MagicMock(distgit_key="component")
        image.config = Model(
            {
                "content": {
                    "source": {
                        "git": {"url": "git@example.com:private/component.git", "branch": {"target": pinned_commit}}
                    }
                }
            }
        )
        image.get_assembly_rpm_package_dependencies.return_value = ({}, {})

        cases = [
            ("custom", KonfluxBuildRecordInspector, private_url, pinned_commit, None),
            ("custom", KonfluxBuildRecordInspector, public_url, pinned_commit, None),
            ("custom", KonfluxBuildRecordInspector, f"{private_url}-other", pinned_commit, "git source"),
            ("custom", KonfluxBuildRecordInspector, private_url, "b" * 40, "git commit"),
            ("stream", KonfluxBuildRecordInspector, private_url, pinned_commit, "git source"),
            ("custom", BrewBuildRecordInspector, private_url, pinned_commit, "git source"),
        ]
        for assembly, inspector_type, source_url, commit, expected_issue in cases:
            with self.subTest(assembly=assembly, build=inspector_type.__name__, source=source_url, commit=commit):
                runtime.assembly = assembly
                build = MagicMock(spec=inspector_type)
                build.get_image_meta.return_value = image
                build.get_all_installed_package_build_dicts.return_value = {}
                build.get_rhel_base_version.return_value = None
                build.get_source_git_url.return_value = source_url
                build.get_source_git_commit.return_value = commit

                issues = await AssemblyInspector(runtime).check_group_image_consistency(build, None)
                if expected_issue:
                    self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.IMPERMISSIBLE])
                    self.assertIn(expected_issue, issues[0].msg)
                else:
                    self.assertEqual(issues, [])

    @subprocess_calls_legit(reason="Exercise Git ancestry against a local repository with divergent branches")
    async def test_check_uses_the_public_build_commit_instead_of_the_current_branch_tip(self):
        inspector = AssemblyInspector(MagicMock(releases_config=Model({}), group_config=Model({}), assembly='stream'))
        repo = 'https://github.com/openshift/example'
        with TemporaryDirectory() as source_dir:

            def git(*args):
                return subprocess.run(
                    ['git', '-C', source_dir, *args],
                    check=True,
                    capture_output=True,
                    text=True,
                    input='',
                ).stdout.strip()

            git('init', '--bare', '--quiet')
            git('config', 'user.name', 'Release Tests')
            git('config', 'user.email', 'tests@example.com')
            git('config', 'uploadpack.allowFilter', 'true')
            tree = git('mktree')
            baseline = git('commit-tree', tree, '-m', 'Baseline')
            private_fix = git('commit-tree', tree, '-p', baseline, '-m', 'Private fix')
            old_public = git('commit-tree', tree, '-p', baseline, '-m', 'Public refresh')
            new_public = git('commit-tree', tree, '-p', old_public, '-p', private_fix, '-m', 'Publicize the fix')
            git('update-ref', 'refs/heads/release', new_public)

            with patch.dict(
                'os.environ',
                {
                    'GIT_CONFIG_COUNT': '1',
                    'GIT_CONFIG_KEY_0': f'url.{Path(source_dir).as_uri()}.insteadOf',
                    'GIT_CONFIG_VALUE_0': repo,
                },
            ):
                self.assertFalse(await inspector._public_source_contains(repo, private_fix, old_public))
                self.assertTrue(await inspector._public_source_contains(repo, private_fix, new_public))

    async def test_public_build_must_contain_fix_in_embargoed_parent_even_with_unchanged_child_source(self):
        inspector = AssemblyInspector(MagicMock(releases_config=Model({}), group_config=Model({}), assembly='stream'))
        repo = 'https://github.com/openshift/example'
        private_parent = KonfluxBuildRecord(
            name='parent',
            version='v4.22.0',
            release='1.p3.el9',
            source_repo=repo,
            commitish='a' * 40,
            embargoed=True,
        )
        public_parent = KonfluxBuildRecord(
            name='parent',
            version='v4.22.0',
            release='2.p2.el9',
            source_repo=repo,
            commitish='b' * 40,
        )
        private = KonfluxBuildRecord(
            name='child',
            version='v4.22.0',
            release='1.p3.el9',
            source_repo=repo,
            commitish='c' * 40,
            embargoed=True,
            parent_images=[private_parent.nvr],
        )
        public = KonfluxBuildRecord(
            name='child',
            version='v4.22.0',
            release='2.p2.el9',
            source_repo=repo,
            commitish=private.commitish,
            parent_images=[public_parent.nvr],
        )
        parent_builds = {private_parent.nvr: private_parent, public_parent.nvr: public_parent}

        with (
            patch.object(inspector, '_get_parent_build', AsyncMock(side_effect=parent_builds.get)),
            patch.object(inspector, '_public_source_contains', new_callable=AsyncMock) as contains,
        ):
            contains.side_effect = lambda repo, before, after: before == after
            self.assertFalse(await inspector.public_build_contains_private_fix(private, public))
            contains.side_effect = None
            contains.return_value = True
            self.assertTrue(await inspector.public_build_contains_private_fix(private, public))
            parent_builds.pop(public_parent.nvr)
            self.assertFalse(await inspector.public_build_contains_private_fix(private, public))

    async def test_check_installed_packages_for_rpm_delivery(self):
        # Test a standard release with a package tagged into my-ship-ok-tag
        rt = MagicMock(
            mode="both",
            group_config=Model(
                {
                    "rpm_deliveries": [
                        {
                            "packages": ["kernel", "kernel-rt"],
                            "rhel_tag": "my-rhel-tag",
                            "integration_tag": "my-integration-tag",
                            "stop_ship_tag": "my-stop-ship-tag",
                            "target_tag": "my-target-tag",
                        },
                    ],
                }
            ),
        )
        brew_session = MagicMock()
        brew_session.listTags.return_value = [
            {"name": "tag-a"},
            {"name": "my-integration-tag"},
        ]
        ai = AssemblyInspector(rt, brew_session)
        await ai.initialize()
        ai.assembly_type = AssemblyTypes.STANDARD
        rpm_packages = {
            "kernel": {"nvr": "kernel-1.2.3-1", "id": 1},
        }
        issues = ai._check_installed_packages_for_rpm_delivery("foo", "foo-1.2.3-1", rpm_packages)
        self.assertEqual(issues, [])

        # Test a stream "release" with a package not tagged into my-stop-ship-tag
        brew_session.listTags.return_value = [
            {"name": "tag-a"},
            {"name": "my-integration-tag"},
            {"name": "my-stop-ship-tag"},
        ]
        issues = ai._check_installed_packages_for_rpm_delivery("foo", "foo-1.2.3-1", rpm_packages)
        self.assertEqual(len(issues), 1)

    def test_check_installed_rpms_in_image(self):
        rt = MagicMock(
            mode="both",
            group_config=Model(
                {
                    "rpm_deliveries": [
                        {
                            "packages": ["kernel", "kernel-rt"],
                            "rhel_tag": "my-rhel-tag",
                            "integration_tag": "my-integration-tag",
                            "stop_ship_tag": "my-stop-ship-tag",
                            "target_tag": "my-target-tag",
                        },
                    ],
                }
            ),
        )
        brew_session = MagicMock()
        brew_session.listTags.return_value = [
            {"name": "tag-a"},
            {"name": "my-integration-tag"},
        ]
        ai = AssemblyInspector(rt, brew_session)
        ai.assembly_type = AssemblyTypes.STANDARD
        build_inspector = MagicMock()
        build_inspector.get_all_installed_package_build_dicts.return_value = {
            "kernel": {"nvr": "kernel-1.2.3-1", "id": 1},
        }
        issues = ai.check_installed_rpms_in_image("foo", build_inspector, None)
        self.assertEqual(issues, [])

    def test_is_installed_rpm_in_tag(self):
        rt = MagicMock(mode="both", group_config=Model({}))
        brew_session = MagicMock()
        ai = AssemblyInspector(rt, brew_session)

        # None installed_rpm returns False
        self.assertFalse(ai._is_installed_rpm_in_tag(None, "my-candidate-tag"))

        # Installed RPM is tagged in the candidate tag
        brew_session.listTags.return_value = [
            {"name": "my-candidate-tag"},
            {"name": "other-tag"},
        ]
        installed_rpm = {"id": 100, "nvr": "cri-o-1.28.0-1.el9"}
        self.assertTrue(ai._is_installed_rpm_in_tag(installed_rpm, "my-candidate-tag"))

        # Installed RPM is NOT tagged in the candidate tag
        brew_session.listTags.return_value = [
            {"name": "rhel-9.2.0-z"},
            {"name": "RHSA-2026:13971-released"},
        ]
        self.assertFalse(ai._is_installed_rpm_in_tag(installed_rpm, "my-candidate-tag"))

    pass


class TestRepoAwareImageConsistency(IsolatedAsyncioTestCase):
    """Exercise image dependency policy with real filtered, cached repositories."""

    def setUp(self):
        """Model an installed kernel older than the externally selected source build."""
        self.delivery_tag = "rhaos-4.16-rhel-9-candidate"
        self.runtime = MagicMock(
            group_config=Model(
                {
                    "check_external_packages": [],
                    "vars": {"MAJOR": 4, "MINOR": 16},
                    "rpm_deliveries": [
                        {
                            "packages": ["kernel", "kernel-rt"],
                            "integration_tag": "integration",
                            "stop_ship_tag": "stop-ship",
                            "target_tag": "rhaos-{MAJOR}.{MINOR}-rhel-9-candidate",
                        },
                        {
                            "packages": ["kernel"],
                            "integration_tag": "integration",
                            "stop_ship_tag": "stop-ship",
                            "target_tag": "another-delivery-tag",
                        },
                    ],
                }
            ),
            assembly_basis_event=123,
        )
        self.runtime.repos = {}
        self.inspector = AssemblyInspector(self.runtime, MagicMock())
        self.installed = {"id": 1, "nvr": "kernel-1-1", "name": "kernel", "version": "1", "release": "1"}
        self.expected = {"id": 2, "nvr": "kernel-2-1", "name": "kernel", "version": "2", "release": "1"}
        self.inspector.get_external_rpm_build_dicts = MagicMock(return_value={"candidate": {"kernel": self.expected}})
        self.inspector.get_group_rpm_build_dicts = MagicMock(return_value={})
        self.meta = MagicMock(spec=ImageMetadata)
        self.meta.logger = MagicMock()
        self.meta.runtime = self.runtime
        self.meta.config = Model(
            {
                "enabled_repos": [],
                "check_external_packages": [{"tag": "candidate", "name": "kernel", "condition": "match"}],
            }
        )
        self.meta.distgit_key = "image"
        self.meta.get_enabled_repos.side_effect = lambda: ImageMetadata.get_enabled_repos(self.meta)
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {})
        self.meta.candidate_brew_tag.return_value = "candidate"
        self.build = MagicMock(spec=BrewBuildRecordInspector)
        self.build.get_image_meta.return_value = self.meta
        self.build.get_all_installed_package_build_dicts.return_value = {"kernel": self.installed}
        self.build.get_rhel_base_version.return_value = 9
        self.archive = MagicMock()
        self.archive.image_arch.return_value = "x86_64"
        self.archive.get_installed_rpm_dicts.return_value = [{"name": "kernel-core", "arch": "x86_64", "build_id": 1}]
        self.build.get_image_inspectors.return_value = [self.archive]
        self.repodatas = {}
        self.loader = self.enterContext(patch("doozerlib.repos.RepodataLoader.load", new_callable=AsyncMock))
        self.loader.side_effect = lambda name, url, optional=False: self.repodatas[name]

    def add_repo(
        self,
        name,
        rpms=(),
        enabled=True,
        options=None,
        optional=True,
        baseurl="https://ocp-artifacts.example.invalid/repo/",
    ):
        """Select a real repository and supply metadata without network access."""
        repo = Repo(
            name,
            {
                "conf": {
                    "baseurl": baseurl,
                    "enabled": enabled,
                    "extra_options": options or {},
                },
                "content_set": {"optional": optional},
            },
            ["x86_64", "aarch64"],
        )
        self.runtime.repos[name] = repo
        self.meta.config.enabled_repos.append(name)
        for arch in repo.arches:
            self.repodatas[f"{name}-{arch}"] = Repodata(f"{name}-{arch}", list(rpms))
        return repo

    def rpm(self, name="kernel-core", source="kernel-2-1.src.rpm", arch="x86_64"):
        """Create a binary with independently selectable source linkage and arch."""
        return Rpm(name, 0, "2", "checksum", 1, "package.rpm", source, "1", arch)

    async def issues(self):
        """Run the async image consistency consumer against the fixture build."""
        return await self.inspector.check_group_image_consistency(self.build, None)

    async def assert_conflict(self):
        """Require exactly one inherited-dependency conflict and return its details."""
        issues = await self.issues()
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY])
        return issues

    async def test_no_enabled_repos(self):
        """An image with no enabled repositories cannot obtain the expected RPM."""
        self.assertEqual(await self.issues(), [])
        self.loader.assert_not_awaited()

    async def test_relevant_expected_binary_in_any_enabled_repo(self):
        """Repository names and candidate tagging must not hide an eligible mismatch."""
        for repo_name in ("ose", "dedicated", "arbitrary-name"):
            with self.subTest(repo=repo_name):
                self.runtime.repos.clear()
                self.meta.config.enabled_repos = []
                self.add_repo(repo_name, [self.rpm()])
                await self.assert_conflict()
        self.inspector.brew_session.listTags.assert_not_called()

    async def test_rhel_only_and_dedicated_without_expected_kernel(self):
        """Older RHEL packages and unrelated dedicated packages do not prove eligibility."""
        self.add_repo("rhel", [self.rpm(source="kernel-1-1.src.rpm")])
        self.add_repo("dedicated", [self.rpm(name="ironic")])
        self.assertEqual(await self.issues(), [])

    async def test_unrelated_subpackage_or_wrong_source_or_arch_is_not_eligible(self):
        """Eligibility requires the installed binary, selected source build and matching arch."""
        self.add_repo(
            "packages",
            [self.rpm(name="kernel-devel"), self.rpm(source="kernel-3-1.src.rpm"), self.rpm(arch="aarch64")],
        )
        self.assertEqual(await self.issues(), [])

    async def test_noarch_binary_is_eligible(self):
        """An expected noarch binary is obtainable on an architecture-specific image."""
        self.add_repo("packages", [self.rpm(arch="noarch")])
        await self.assert_conflict()

    async def test_brew_archive_arches_are_not_deduplicated(self):
        """A binary present on either image architecture must retain the mismatch."""
        self.add_repo("packages", [self.rpm(arch="aarch64")])
        other_archive = MagicMock()
        other_archive.image_arch.return_value = "aarch64"
        other_archive.get_installed_rpm_dicts.return_value = [{"name": "kernel-core", "arch": "aarch64", "build_id": 1}]
        self.build.get_image_inspectors.return_value.append(other_archive)
        await self.assert_conflict()

    async def test_global_and_image_enablement(self):
        """Only repositories enabled both globally and by the image are queried."""
        self.add_repo("globally-disabled", [self.rpm()], enabled=False)
        self.add_repo("not-selected", [self.rpm()])
        self.meta.config.enabled_repos.remove("not-selected")
        self.add_repo("selected", [])
        self.assertEqual(await self.issues(), [])
        self.assertEqual([call.args[0] for call in self.loader.await_args_list], ["selected-x86_64"])

    def add_arch_limited_plashet_repo(self, rpms=()):
        """Enable a real aarch64-only plashet for a two-architecture image."""
        repo = Repo.from_repo_config(
            RepoConf(
                name="limited",
                type="plashet",
                plashet=PlashetRepo(
                    arches=["aarch64"],
                    source={
                        "type": "brew",
                        "from_tags": [{"name": self.delivery_tag, "product_version": "RHEL-9-OSE-4.16"}],
                    },
                ),
                content_set=ContentSet(optional=True),
            ),
            ["x86_64", "aarch64"],
            plashet_config=PlashetConfig(base_dir="test", plashet_dir="test", base_url="https://ocp-artifacts.invalid"),
        )
        self.assertEqual(repo.arches, ["aarch64"])
        self.runtime.repos[repo.name] = repo
        self.meta.config.enabled_repos.append(repo.name)
        self.repodatas["limited-aarch64"] = Repodata("limited-aarch64", list(rpms))
        other_archive = MagicMock()
        other_archive.image_arch.return_value = "aarch64"
        other_archive.get_installed_rpm_dicts.return_value = [{"name": "kernel-core", "arch": "aarch64", "build_id": 1}]
        self.build.get_image_inspectors.return_value.append(other_archive)

    async def test_arch_limited_plashet_without_expected_binary(self):
        """Unsupported image arches must not be requested when proving absence."""
        self.add_arch_limited_plashet_repo()
        self.assertEqual(await self.issues(), [])
        self.loader.assert_awaited_once()
        self.assertEqual(self.loader.await_args.args[0], "limited-aarch64")

    async def test_arch_limited_plashet_with_expected_binary(self):
        """An eligible binary on a supported arch must retain the conflict."""
        self.add_arch_limited_plashet_repo([self.rpm(arch="aarch64")])
        await self.assert_conflict()
        self.loader.assert_awaited_once()
        self.assertEqual(self.loader.await_args.args[0], "limited-aarch64")

    async def test_arch_limited_plashet_metadata_failure_propagates(self):
        """Skipping unsupported arches must not hide supported-arch fetch failures."""
        self.add_arch_limited_plashet_repo()
        self.loader.side_effect = RuntimeError("metadata unavailable")
        with self.assertRaisesRegex(RuntimeError, "metadata unavailable"):
            await self.issues()
        self.loader.assert_awaited_once()
        self.assertEqual(self.loader.await_args.args[0], "limited-aarch64")

    async def test_dedicated_repo_include_and_exclude_filters(self):
        """Dedicated repositories cannot provide packages removed by their filters."""
        for options in ({"exclude": "kernel*"}, {"includepkgs": "ironic*"}, {"exclude": "kernel*", "includepkgs": "*"}):
            with self.subTest(options=options):
                self.add_repo("dedicated", [self.rpm()], options=options)
                self.assertEqual(await self.issues(), [])

    async def test_consistent_or_irrelevant_cases_do_not_fetch_metadata(self):
        """Consistent builds and inapplicable external checks retain the no-I/O fast path."""
        self.add_repo("packages", [self.rpm()])
        self.build.get_all_installed_package_build_dicts.return_value = {"kernel": self.expected}
        self.assertEqual(await self.issues(), [])
        self.build.get_all_installed_package_build_dicts.return_value = {}
        self.assertEqual(await self.issues(), [])
        self.build.get_all_installed_package_build_dicts.return_value = {"kernel": self.installed}
        self.runtime.assembly_basis_event = None
        self.assertEqual(await self.issues(), [])
        self.runtime.assembly_basis_event = 123
        self.meta.config.check_external_packages = []
        self.assertEqual(await self.issues(), [])
        self.loader.assert_not_awaited()

    async def test_greater_equal_satisfied_does_not_fetch(self):
        """Only an unsatisfied minimum-version check needs eligibility metadata."""
        self.add_repo("packages", [self.rpm()])
        self.meta.config.check_external_packages[0]["condition"] = "greater_equal"
        self.build.get_all_installed_package_build_dicts.return_value = {
            "kernel": {"nvr": "kernel-3-1", "name": "kernel", "version": "3", "release": "1"}
        }
        self.assertEqual(await self.issues(), [])
        self.loader.assert_not_awaited()
        self.build.get_all_installed_package_build_dicts.return_value = {"kernel": self.installed}
        await self.assert_conflict()

    async def test_unknown_inventory_retains_conflict_without_fetch(self):
        """Missing or invalid installed binary identities cannot waive a mismatch."""
        self.add_repo("packages", [])
        for rpms in (
            [],
            [{"name": "kernel-core", "arch": "x86_64"}],
            [{"name": "kernel-core", "arch": "src", "build_id": 1}],
        ):
            with self.subTest(rpms=rpms):
                self.archive.get_installed_rpm_dicts.return_value = rpms
                await self.assert_conflict()
        self.loader.assert_not_awaited()

    async def test_missing_source_linkage_retains_conflict(self):
        """Ambiguous or malformed source RPM metadata must fail closed."""
        for source in (None, "", "malformed", "malformed.src.rpm", "path/kernel-2-1.src.rpm", "kernel-1:2-1.src.rpm"):
            with self.subTest(source=source):
                self.add_repo("packages", [self.rpm(source=source)])
                await self.assert_conflict()

    async def test_nosrc_source_build_is_eligible(self):
        """A nosrc source filename can identify the expected source build."""
        self.add_repo("packages", [self.rpm(source="kernel-2-1.nosrc.rpm")])
        await self.assert_conflict()

    async def test_metadata_failure_propagates(self):
        """A repository retrieval error must not become a successful consistency check."""
        self.add_repo("packages", [])
        self.loader.side_effect = RuntimeError("metadata unavailable")
        with self.assertRaisesRegex(RuntimeError, "metadata unavailable"):
            await self.issues()

    def metadata_http_error(self, status):
        """Build a real HTTP response error with usable request and status details."""
        url = URL("https://example.invalid/repo/repodata/repomd.xml")
        request = RequestInfo(url, "GET", CIMultiDictProxy(CIMultiDict()), url)
        return ClientResponseError(request, (), status=status, message="metadata unavailable")

    async def test_optional_repo_404_with_remaining_repos(self):
        """An absent optional repo must not hide eligible binaries in other real repos."""
        for available in (False, True):
            with self.subTest(available=available):
                missing = self.add_repo("a-missing")
                missing.get_repodata_threadsafe = AsyncMock(side_effect=self.metadata_http_error(404))
                self.add_repo("z-remaining", [self.rpm()] if available else [])
                if available:
                    await self.assert_conflict()
                else:
                    self.assertEqual(await self.issues(), [])
                self.assertEqual(missing.get_repodata_threadsafe.await_count, 1)
                missing.get_repodata_threadsafe.assert_awaited_with("x86_64")
                self.assertIn("z-remaining-x86_64", [call.args[0] for call in self.loader.await_args_list])

    async def test_optional_repo_404_is_only_repo(self):
        """A definitively absent sole optional repo proves the expected RPM unavailable."""
        missing = self.add_repo("missing")
        missing.get_repodata_threadsafe = AsyncMock(side_effect=self.metadata_http_error(404))
        self.assertTrue(
            await self.inspector._external_rpm_is_unavailable(self.build, self.installed, "kernel-2-1", None)
        )
        self.assertEqual(await self.issues(), [])
        self.loader.assert_not_awaited()

    async def test_optional_repo_404_without_request_url_propagates(self):
        repo = self.add_repo("missing")
        for request in (None, MagicMock(url=None), MagicMock(url=object())):
            with self.subTest(request=request):
                error = ClientResponseError(request, (), status=404)
                repo.get_repodata_threadsafe = AsyncMock(side_effect=error)
                with self.assertRaises(ClientResponseError) as raised:
                    await self.issues()
                self.assertIs(raised.exception, error)

    async def test_required_repo_404_propagates(self):
        """Required-repo 404s must propagate even when another repo has the expected RPM."""
        self.add_repo("a-available", [self.rpm()])
        required = self.add_repo("z-required", optional=False)
        error = self.metadata_http_error(404)
        required.get_repodata_threadsafe = AsyncMock(side_effect=error)
        with self.assertRaises(ClientResponseError) as raised:
            await self.issues()
        self.assertIs(raised.exception, error)

    async def test_optional_repo_non_404_failure_propagates(self):
        """Only HTTP 404 can waive an optional repo; other failures remain fail-closed."""
        self.add_repo("a-available", [self.rpm()])
        for error in (
            self.metadata_http_error(503),
            asyncio.TimeoutError("metadata timeout"),
            ClientConnectionError("metadata connection failed"),
            ValueError("invalid metadata"),
        ):
            with self.subTest(error=type(error).__name__):
                optional = self.add_repo("z-optional")
                optional.get_repodata_threadsafe = AsyncMock(side_effect=error)
                with self.assertRaises(type(error)) as raised:
                    await self.issues()
                self.assertIs(raised.exception, error)

    async def test_repo_metadata_cache_is_reused(self):
        """Repeated consistency checks reuse the repository's existing metadata cache."""
        self.add_repo("packages", [])
        self.assertEqual(await self.issues(), [])
        self.assertEqual(await self.issues(), [])
        self.loader.assert_awaited_once()

    async def test_optional_repo_wrapped_404_is_skipped(self):
        """Wrapped optional 404s preserve absence and availability checks in other repos."""
        for remaining in (None, False, True):
            with self.subTest(remaining=remaining):
                self.runtime.repos.clear()
                missing = self.add_repo("a-missing")
                attempt = Future(3)
                attempt.set_exception(self.metadata_http_error(404))
                missing.get_repodata_threadsafe = AsyncMock(side_effect=RetryError(attempt))
                if remaining is not None:
                    self.add_repo("z-remaining", [self.rpm()] if remaining else [])
                if remaining:
                    await self.assert_conflict()
                else:
                    self.assertEqual(await self.issues(), [])

    async def test_wrapped_metadata_failures_propagate(self):
        """Retry wrappers cannot waive required 404s or optional non-404 failures."""
        self.add_repo("a-available", [self.rpm()])
        for optional, error in (
            (False, self.metadata_http_error(404)),
            (True, self.metadata_http_error(503)),
            (True, asyncio.TimeoutError("metadata timeout")),
        ):
            with self.subTest(optional=optional, error=type(error).__name__):
                repo = self.add_repo("z-failing", optional=optional)
                attempt = Future(3)
                attempt.set_exception(error)
                repo.get_repodata_threadsafe = AsyncMock(side_effect=RetryError(attempt))
                with self.assertRaises(type(error)) as raised:
                    await self.issues()
                self.assertIs(raised.exception, error)

    async def test_inherited_override_with_external_only_repos_is_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        repo = self.add_repo("rhel-baseos")
        repo.is_plashet = False
        repo.plashet_source_tags = []
        self.assertEqual(await self.issues(), [])
        self.meta.logger.info.assert_called_once_with(
            "Skipping inherited override dependency conflict for %s: image %s enables no plashet connected to the delivery tag",
            "kernel",
            "image",
        )
        self.loader.assert_not_awaited()

    async def test_inherited_override_without_enabled_repos_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        await self.assert_conflict()
        self.loader.assert_not_awaited()

    async def test_inherited_override_with_matching_delivery_plashet_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        for tag in (self.delivery_tag, "rhaos-{MAJOR}.{MINOR}-rhel-9-candidate", "another-delivery-tag"):
            with self.subTest(tag=tag):
                self.runtime.repos.clear()
                self.meta.config.enabled_repos = []
                repo = self.add_repo("packages", baseurl="https://example.invalid/")
                repo.is_plashet = True
                repo.plashet_source_tags = [tag]
                issues = await self.assert_conflict()
                self.assertIn("assembly override dependencies NVR kernel-3-1", str(issues[0]))
        self.loader.assert_not_awaited()

    async def test_inherited_override_with_unrelated_plashet_is_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        repo = self.add_repo("rhel-9-server-ose-ironic-rpms")
        repo.is_plashet = True
        repo.plashet_source_tags = ["ironic-candidate"]
        self.assertEqual(await self.issues(), [])
        self.loader.assert_not_awaited()

    async def test_inherited_override_with_old_schema_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        repo = self.add_repo("rhel-baseos", baseurl="https://rhel.example.invalid/")
        self.assertIsNone(repo.is_plashet)
        await self.assert_conflict()
        self.loader.assert_not_awaited()

    async def test_non_delivered_override_with_external_repos_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = ({}, {"kernel": "kernel-3-1"})
        self.runtime.group_config.rpm_deliveries = []
        self.inspector = AssemblyInspector(self.runtime, MagicMock())
        self.inspector.get_group_rpm_build_dicts = MagicMock(return_value={})
        repo = self.add_repo("rhel-baseos")
        repo.is_plashet = False
        repo.plashet_source_tags = []
        await self.assert_conflict()
        self.loader.assert_not_awaited()

    async def test_member_override_with_external_repos_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = (
            {"kernel": "kernel-3-1"},
            {"kernel": "kernel-3-1"},
        )
        repo = self.add_repo("rhel-baseos", [self.rpm()], baseurl="https://rhel.example.invalid/")
        repo.is_plashet = False
        repo.plashet_source_tags = []
        issues = await self.assert_conflict()
        self.assertIn("assembly override dependencies NVR kernel-3-1", str(issues[0]))
        self.loader.assert_not_awaited()

    async def test_missing_member_override_is_not_suppressed(self):
        self.meta.get_assembly_rpm_package_dependencies.return_value = (
            {"kernel": "kernel-3-1"},
            {"kernel": "kernel-3-1"},
        )
        self.build.get_all_installed_package_build_dicts.return_value = {}
        issues = await self.issues()
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.MISSING_INHERITED_DEPENDENCY])
        self.loader.assert_not_awaited()

    async def test_managed_rpm_mismatch_is_not_repo_gated(self):
        """ART-managed RPM policy remains independent of external repository availability."""
        self.meta.config.check_external_packages = []
        repo = self.add_repo("external")
        repo.is_plashet = False
        repo.plashet_source_tags = []
        self.inspector.get_group_rpm_build_dicts.return_value = {
            "kernel": {"package_name": "kernel", "nvr": "kernel-3-1"}
        }
        self.inspector._external_rpm_is_unavailable = AsyncMock(return_value=True)
        issues = await self.issues()
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED])
        self.inspector._external_rpm_is_unavailable.assert_not_awaited()

    async def test_rhcos_tag_logic_and_mandatory_checks_are_unchanged(self):
        """RHCOS keeps its tag checks, explicit pins and managed RPM policy unchanged."""
        tag = "rhaos-4.18-rhel-9-candidate"
        self.runtime.group_config = Model(
            {
                "vars": {"MAJOR": 4, "MINOR": 18, "RHCOS_EL_MAJOR": 9},
                "check_external_packages": [{"tag": tag, "name": "kernel", "condition": "match"}],
            }
        )
        self.runtime.get_group_config.return_value = Model({"dependencies": []})
        self.runtime.assembly_type = AssemblyTypes.STANDARD
        self.inspector.assembly_rhcos_config = Model({})
        self.inspector.get_external_rpm_build_dicts.return_value = {tag: {"kernel": self.expected}}
        self.inspector._external_rpm_is_unavailable = AsyncMock(side_effect=AssertionError("image-only policy"))
        rhcos = MagicMock()
        rhcos.get_rhel_base_version.return_value = 9
        rhcos.get_package_build_objects.return_value = {"kernel": self.installed}
        self.inspector.brew_session.listTags.return_value = [{"name": tag}]
        issues = await self.inspector.check_rhcos_issues(rhcos)
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY])
        self.inspector.brew_session.listTags.return_value = []
        self.assertEqual(await self.inspector.check_rhcos_issues(rhcos), [])
        self.runtime.get_group_config.return_value = Model({"dependencies": [{"el9": "kernel-3-1"}]})
        issues = await self.inspector.check_rhcos_issues(rhcos)
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY])
        self.runtime.get_group_config.return_value = Model({"dependencies": []})
        self.inspector.get_group_rpm_build_dicts.return_value = {
            "kernel": {"package_name": "kernel", "nvr": "kernel-3-1"}
        }
        issues = await self.inspector.check_rhcos_issues(rhcos)
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED])
        self.inspector._external_rpm_is_unavailable.assert_not_awaited()
        self.loader.assert_not_awaited()

    async def test_konflux_uses_installed_binaries_not_all_source_outputs(self):
        """Konflux checks installed binary identities conservatively across possible arches."""
        self.add_repo(
            "packages",
            [self.rpm(name="kernel-devel")],
            baseurl={
                "x86_64": "https://ocp-artifacts.example.invalid/repo/x86_64/",
                "aarch64": "https://ocp-artifacts.example.invalid/repo/aarch64/",
            },
        )
        build = MagicMock(spec=KonfluxBuildRecordInspector)
        build.get_image_meta.return_value = self.meta
        build.get_all_installed_package_build_dicts.return_value = {"kernel": self.installed}
        build.get_rhel_base_version.return_value = 9
        record = build.get_build_obj.return_value
        record.arches = ["amd64", "arm64"]
        record.installed_rpms = ["kernel-core-1-1"]
        finder = MagicMock()
        finder.get_rpms_in_pkg_build.return_value = [
            {"name": name, "version": "1", "release": "1", "arch": "x86_64"} for name in ("kernel-core", "kernel-devel")
        ]
        self.assertEqual(await self.inspector.check_group_image_consistency(build, finder), [])
        self.runtime.repos["packages"]._repodatas.clear()
        self.repodatas["packages-aarch64"] = Repodata("packages-aarch64", [self.rpm(arch="aarch64")])
        issues = await self.inspector.check_group_image_consistency(build, finder)
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY])
        record.installed_rpms = []
        self.runtime.repos["packages"]._repodatas.clear()
        self.loader.reset_mock()
        issues = await self.inspector.check_group_image_consistency(build, finder)
        self.assertEqual([issue.code for issue in issues], [AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY])
        self.loader.assert_not_awaited()
        record.installed_rpms = ["malformed"]
        with self.assertRaises(ValueError):
            await self.inspector.check_group_image_consistency(build, finder)
