import asyncio
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import click
from artcommonlib.konflux.konflux_build_record import (
    KonfluxBuildRecord,
    KonfluxBundleBuildRecord,
    KonfluxFbcBuildRecord,
)
from artcommonlib.model import Model
from doozerlib import constants
from doozerlib.cli.fbc import FbcImportCli, FbcMergeCli, FbcRebaseAndBuildCli, fbc_merge, fbc_rebase_and_build
from doozerlib.exceptions import DoozerFatalError
from doozerlib.runtime import Runtime
from doozerlib.source_resolver import SourceResolver
from parameterized import parameterized


class TestFbcImportCli(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.runtime = mock.Mock(spec=Runtime)
        self.runtime.group_config.vars = Model({"MAJOR": 4, "MINOR": 17})
        self.runtime.working_dir = "/tmp"
        self.runtime.group = "test-group"
        self.runtime.assembly = "test-assembly"
        self.runtime.upcycle = False
        self.runtime.source_resolver = mock.Mock(spec=SourceResolver)
        self.fbc_import_cli = FbcImportCli(
            runtime=self.runtime,
            index_image="example.com/test/test-index-image:latest",
            push=True,
            fbc_repo="https://example.com/test/fbc.git",
            major_minor=None,
            message="Test commit",
            dest_dir="/tmp/fbc",
            registry_auth="/path/to/auth/file.json",
        )

    @mock.patch("doozerlib.cli.fbc.opm.verify_opm")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcImporter.import_from_index_image")
    async def test_run(self, mock_import_from_index_image: mock.Mock, verify_opm: mock.Mock):
        self.runtime.ordered_image_metas.return_value = [
            mock.MagicMock(
                is_olm_operator=True, distgit_key="foo", **{"get_olm_bundle_short_name.return_value": "foo-bundle"}
            ),
            mock.MagicMock(
                is_olm_operator=True, distgit_key="bar", **{"get_olm_bundle_short_name.return_value": "bar-bundle"}
            ),
        ]
        await self.fbc_import_cli.run()
        mock_import_from_index_image.assert_has_calls(
            [
                mock.call(self.runtime.ordered_image_metas()[0], "example.com/test/test-index-image:latest"),
                mock.call(self.runtime.ordered_image_metas()[1], "example.com/test/test-index-image:latest"),
            ]
        )


class TestFbcRebaseAndBuildCli(unittest.IsolatedAsyncioTestCase):
    @mock.patch("doozerlib.cli.fbc.KonfluxDb")
    def setUp(self, mock_konflux_db_class):
        self.runtime = mock.Mock(spec=Runtime)
        self.runtime.group_config.vars = Model({"MAJOR": 4, "MINOR": 17})
        self.runtime.working_dir = "/tmp"
        self.runtime.group = "test-group"
        self.runtime.assembly = "test-assembly"
        self.runtime.product = "ocp"
        self.runtime.upcycle = False
        self.runtime.source_resolver = mock.Mock(spec=SourceResolver)
        self.runtime.konflux_db = mock.AsyncMock()
        self.runtime.konflux_db.bind = mock.Mock()  # Mock the bind method
        self.runtime.record_logger = mock.Mock()
        # Default to an empty map so get_bundle_build_for() falls back to the default
        # "{name}-bundle" naming for tests that don't care about metadata lookups.
        self.runtime.image_map = {}

        # Mock KonfluxDb class to return mock instances
        self.mock_db_for_bundles = mock.AsyncMock()
        self.mock_db_for_bundles.bind = mock.Mock()
        self.mock_fbc_db = mock.AsyncMock()
        self.mock_fbc_db.bind = mock.Mock()

        # Make KonfluxDb() return our mock instances
        mock_konflux_db_class.side_effect = [self.mock_db_for_bundles, self.mock_fbc_db]

        self.fbc_cli = FbcRebaseAndBuildCli(
            runtime=self.runtime,
            version="1.0.0",
            release="1",
            commit_message="Test commit",
            fbc_repo="https://example.com/test/fbc.git",
            operator_nvrs=(),
            konflux_kubeconfig="/path/to/kubeconfig",
            konflux_context="test-context",
            konflux_namespace="test-namespace",
            image_repo="test-repo",
            skip_checks=False,
            plr_template="test-template",
            dry_run=False,
            force=False,
            output="json",
            reset_to_prod=True,
            major_minor=None,
        )

    def _setup_database_mocks(self, bundle_builds=None, fbc_builds=None):
        """Helper method to setup database mocks consistently across tests"""
        if bundle_builds is None:
            bundle_builds = []
        if fbc_builds is None:
            fbc_builds = []

        async def mock_bundle_search(*args, **kwargs):
            for build in bundle_builds:
                yield build

        async def mock_fbc_search(*args, **kwargs):
            for build in fbc_builds:
                yield build

        self.mock_db_for_bundles.search_builds_by_fields = mock_bundle_search
        self.mock_fbc_db.search_builds_by_fields = mock_fbc_search

    def _create_mock_operator_build(self, name: str, nvr: str) -> KonfluxBuildRecord:
        build = mock.Mock(spec=KonfluxBuildRecord)
        build.name = name
        build.nvr = nvr
        return build

    def _create_mock_bundle_build(self, name: str, nvr: str, operator_nvr: str) -> KonfluxBundleBuildRecord:
        build = mock.Mock(spec=KonfluxBundleBuildRecord)
        build.name = name
        build.nvr = nvr
        build.operator_nvr = operator_nvr
        build.operand_nvrs = []
        build.image_pullspec = f"quay.io/example/bundles:{nvr}"
        return build

    @parameterized.expand(
        [
            ("ocp", "stream", None, "7"),
            ("rhacm2", "stream", None, "3"),
            ("rhacm2", "test-assembly", None, "7"),
            ("rhacm2", "stream", "2", "2"),
            ("rhacm2", "stream", "7", "7"),
        ]
    )
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcImporter")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcBuilder")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcRebaser")
    async def test_run_with_operator_nvrs(
        self, product, assembly, priority, expected, mock_rebaser_class, mock_builder_class, mock_importer_class
    ):
        self.runtime.product = product
        self.runtime.assembly = assembly
        self.fbc_cli.build_priority = priority
        operator_build = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1.p2")
        bundle_build = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0-1.p2", operator_build.nvr
        )

        self.runtime.konflux_db.get_build_records_by_nvrs.return_value = [operator_build]
        self.runtime.images = ["test-operator"]
        self.runtime.image_map = {"test-operator": mock.Mock(is_olm_operator=True, distgit_key="test-operator")}

        self._setup_database_mocks(bundle_builds=[bundle_build], fbc_builds=[])

        mock_rebaser = mock.AsyncMock()
        mock_rebaser.rebase.return_value = "test-fbc-1.0.0-1"
        mock_rebaser_class.return_value = mock_rebaser

        mock_builder = mock.AsyncMock()
        mock_builder.build.return_value = (
            "test-pipelinerun",
            {
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-fbc-1.0.0-1"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:abc123"},
                    ]
                }
            },
        )
        mock_builder_class.return_value = mock_builder

        mock_importer = mock.AsyncMock()
        mock_importer_class.return_value = mock_importer

        self.fbc_cli.operator_nvrs = (operator_build.nvr,)

        await self.fbc_cli.run()

        mock_rebaser.rebase.assert_called_once()
        mock_builder.build.assert_called_once()
        self.assertEqual(mock_builder_class.call_args.kwargs["build_priority"], expected)

    @mock.patch("doozerlib.cli.fbc.KonfluxFbcImporter")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcBuilder")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcRebaser")
    async def test_run_without_operator_nvrs(self, mock_rebaser_class, mock_builder_class, mock_importer_class):
        operator_meta = mock.Mock(is_olm_operator=True, distgit_key="test-operator")
        operator_meta.get_latest_build = mock.AsyncMock(
            return_value=self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1")
        )

        self.runtime.ordered_image_metas.return_value = [operator_meta]
        self.runtime.image_map = {"test-operator": operator_meta}
        bundle_build = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0-1", "test-operator-1.0.0-1"
        )

        self._setup_database_mocks(bundle_builds=[bundle_build], fbc_builds=[])

        mock_rebaser = mock.AsyncMock()
        mock_rebaser.rebase.return_value = "test-fbc-1.0.0-1"
        mock_rebaser_class.return_value = mock_rebaser

        mock_builder = mock.AsyncMock()
        mock_builder.build.return_value = (
            "test-pipelinerun",
            {
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-fbc-1.0.0-1"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:abc123"},
                    ]
                }
            },
        )
        mock_builder_class.return_value = mock_builder

        mock_importer = mock.AsyncMock()
        mock_importer_class.return_value = mock_importer

        self.fbc_cli.build_priority = "2"
        await self.fbc_cli.run()

        mock_rebaser.rebase.assert_called_once()
        mock_builder.build.assert_called_once()
        self.assertEqual(mock_builder_class.call_args.kwargs["build_priority"], "2")

    @mock.patch("doozerlib.cli.fbc.KonfluxFbcBuilder")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcRebaser")
    async def test_run_existing_fbc_build_found_no_force(self, mock_rebaser_class, mock_builder_class):
        operator_build = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1")
        bundle_build = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0-1", "test-operator-1.0.0-1"
        )
        existing_fbc = mock.Mock(
            spec=KonfluxFbcBuildRecord,
            nvr="test-fbc-1.0.0-1",
            image_pullspec="quay.io/test/image@sha256:existing123",
        )

        self.runtime.konflux_db.get_build_records_by_nvrs.return_value = [operator_build]
        self.runtime.images = ["test-operator"]
        self.runtime.image_map = {
            "test-operator": mock.Mock(is_olm_operator=True, distgit_key="test-operator", name="test-operator")
        }

        self._setup_database_mocks(bundle_builds=[bundle_build], fbc_builds=[existing_fbc])

        mock_rebaser = mock.AsyncMock()
        mock_rebaser_class.return_value = mock_rebaser

        mock_builder = mock.AsyncMock()
        mock_builder_class.return_value = mock_builder

        self.fbc_cli.operator_nvrs = ("test-operator-1.0.0-1",)
        self.fbc_cli.force = False

        await self.fbc_cli.run()

        mock_rebaser.rebase.assert_not_called()
        mock_builder.build.assert_not_called()

    @mock.patch("doozerlib.cli.fbc.KonfluxFbcImporter")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcBuilder")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcRebaser")
    async def test_run_existing_fbc_build_found_with_force(
        self, mock_rebaser_class, mock_builder_class, mock_importer_class
    ):
        operator_build = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1")
        bundle_build = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0-1", "test-operator-1.0.0-1"
        )
        existing_fbc = mock.Mock(
            spec=KonfluxFbcBuildRecord,
            nvr="test-fbc-1.0.0-1",
            image_pullspec="quay.io/test/image@sha256:existing123",
        )

        self.runtime.konflux_db.get_build_records_by_nvrs.return_value = [operator_build]
        self.runtime.images = ["test-operator"]
        self.runtime.image_map = {
            "test-operator": mock.Mock(is_olm_operator=True, distgit_key="test-operator", name="test-operator")
        }

        self._setup_database_mocks(bundle_builds=[bundle_build], fbc_builds=[existing_fbc])

        mock_rebaser = mock.AsyncMock()
        mock_rebaser.rebase.return_value = "test-fbc-1.0.0-2"
        mock_rebaser_class.return_value = mock_rebaser

        mock_builder = mock.AsyncMock()
        mock_builder.build.return_value = (
            "test-pipelinerun",
            {
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-fbc-1.0.0-2"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:def456"},
                    ]
                }
            },
        )
        mock_builder_class.return_value = mock_builder

        mock_importer = mock.AsyncMock()
        mock_importer_class.return_value = mock_importer

        self.fbc_cli.operator_nvrs = ("test-operator-1.0.0-1",)
        self.fbc_cli.force = True

        await self.fbc_cli.run()

        mock_rebaser.rebase.assert_called_once()
        mock_builder.build.assert_called_once()

    @mock.patch("doozerlib.cli.fbc.KonfluxFbcImporter")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcBuilder")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcRebaser")
    async def test_run_two_operators_one_bundle_found(
        self, mock_rebaser_class, mock_builder_class, mock_importer_class
    ):
        operator_build1 = self._create_mock_operator_build("test-operator-1", "test-operator-1-1.0.0-1")
        operator_build2 = self._create_mock_operator_build("test-operator-2", "test-operator-2-1.0.0-1")
        bundle_build1 = self._create_mock_bundle_build(
            "test-operator-1-bundle", "test-operator-1-bundle-1.0.0-1", "test-operator-1-1.0.0-1"
        )

        self.runtime.konflux_db.get_build_records_by_nvrs.return_value = [operator_build1, operator_build2]
        self.runtime.images = ["test-operator-1", "test-operator-2"]
        self.runtime.image_map = {
            "test-operator-1": mock.Mock(
                is_olm_operator=True,
                distgit_key="test-operator-1",
                name="test-operator-1",
                **{"get_olm_bundle_short_name.return_value": "test-operator-1-bundle"},
            ),
            "test-operator-2": mock.Mock(
                is_olm_operator=True,
                distgit_key="test-operator-2",
                name="test-operator-2",
                **{"get_olm_bundle_short_name.return_value": "test-operator-2-bundle"},
            ),
        }

        async def mock_bundle_search(*args, **kwargs):
            where = kwargs.get('where', {})
            if where.get('name') == 'test-operator-1-bundle':
                yield bundle_build1

        async def mock_fbc_search(*args, **kwargs):
            if False:
                yield

        self.mock_db_for_bundles.search_builds_by_fields = mock_bundle_search
        self.mock_fbc_db.search_builds_by_fields = mock_fbc_search

        mock_rebaser = mock.AsyncMock()
        mock_rebaser.rebase.return_value = "test-operator-1-fbc-1.0.0-1"
        mock_rebaser_class.return_value = mock_rebaser

        mock_builder = mock.AsyncMock()
        mock_builder.build.return_value = (
            "test-pipelinerun",
            {
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/image:test-operator-1-fbc-1.0.0-1"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:abc123"},
                    ]
                }
            },
        )
        mock_builder_class.return_value = mock_builder

        mock_importer = mock.AsyncMock()
        mock_importer_class.return_value = mock_importer

        self.fbc_cli.operator_nvrs = ("test-operator-1-1.0.0-1", "test-operator-2-1.0.0-1")

        with mock.patch.object(self.fbc_cli._logger, 'warning') as mock_warning:
            await self.fbc_cli.run()

            mock_warning.assert_called_once_with("Bundle build not found for test-operator-2-1.0.0-1. Will skip it.")

        mock_rebaser.rebase.assert_called_once()
        mock_builder.build.assert_called_once()

    async def test_run_no_bundle_builds_found(self):
        operator_build = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1")

        self.runtime.konflux_db.get_build_records_by_nvrs.return_value = [operator_build]
        self.runtime.images = ["test-operator"]
        self.runtime.image_map = {"test-operator": mock.Mock(is_olm_operator=True, distgit_key="test-operator")}

        self._setup_database_mocks(bundle_builds=[], fbc_builds=[])

        self.fbc_cli.operator_nvrs = ("test-operator-1.0.0-1",)

        with self.assertRaises(DoozerFatalError):
            await self.fbc_cli.run()

    @mock.patch("doozerlib.cli.fbc.KonfluxFbcImporter")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcBuilder")
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcRebaser")
    async def test_run_skip_rebase_does_not_require_bundle(
        self, mock_rebaser_class, mock_builder_class, mock_importer_class
    ):
        operator_build = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1")
        self.runtime.konflux_db.get_build_records_by_nvrs.return_value = [operator_build]
        self.runtime.image_map = {"test-operator": mock.Mock(is_olm_operator=True, distgit_key="test-operator")}
        self.fbc_cli.operator_nvrs = (operator_build.nvr,)
        self.fbc_cli.skip_rebase = True

        mock_builder = mock_builder_class.return_value = mock.AsyncMock()
        mock_builder._konflux_client.ensure_git_auth_secret.return_value = "git-auth"

        async def token_refresh_loop(**_):
            await asyncio.Event().wait()

        mock_builder._konflux_client.token_refresh_loop.side_effect = token_refresh_loop

        with (
            mock.patch.object(self.fbc_cli, "get_bundle_builds", new=mock.AsyncMock()) as get_bundle_builds,
            mock.patch.object(
                self.fbc_cli,
                "_rebase_and_build",
                new=mock.AsyncMock(return_value=("test-fbc-1.0.0-2", "quay.io/test/fbc@sha256:abc")),
            ) as build,
        ):
            await self.fbc_cli.run()

        get_bundle_builds.assert_not_called()
        build.assert_awaited_once_with(
            mock_importer_class.return_value,
            mock_rebaser_class.return_value,
            mock_builder,
            self.runtime.image_map["test-operator"],
            None,
            git_auth_secret="git-auth",
        )

    async def test_get_operator_builds_by_nvrs(self):
        operator_build = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1")
        self.runtime.konflux_db.get_build_records_by_nvrs.return_value = [operator_build]
        self.runtime.images = ["test-operator"]
        self.runtime.image_map = {"test-operator": mock.Mock(is_olm_operator=True)}

        result = await self.fbc_cli.get_operator_builds(("test-operator-1.0.0-1",))

        self.assertEqual(len(result), 1)
        self.assertEqual(result["test-operator"], operator_build)

    async def test_get_bundle_build_for_found(self):
        operator_build = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1")
        bundle_build = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0-1", "test-operator-1.0.0-1"
        )

        self._setup_database_mocks(bundle_builds=[bundle_build], fbc_builds=[])

        result = await self.fbc_cli.get_bundle_build_for(operator_build)

        self.assertEqual(result, bundle_build)

    @mock.patch("doozerlib.cli.fbc.KonfluxDb")
    async def test_only_private_fbcs_use_private_repository(self, mock_db):
        from artcommonlib.constants import KONFLUX_DEFAULT_FBC_REPO, KONFLUX_PRIVATE_FBC_REPO

        for private in (False, True):
            with self.subTest(private=private):
                cli = FbcRebaseAndBuildCli(
                    runtime=self.runtime,
                    version="1.0",
                    release="1",
                    commit_message="test",
                    fbc_repo="https://github.com/example/builds",
                    operator_nvrs=(),
                    konflux_kubeconfig=None,
                    konflux_context=None,
                    konflux_namespace="test",
                    image_repo=KONFLUX_DEFAULT_FBC_REPO,
                    skip_checks=False,
                    plr_template="test",
                    dry_run=False,
                    force=False,
                    output="json",
                    reset_to_prod=True,
                    private_fixes=private,
                )
                self.assertEqual(cli.image_repo, KONFLUX_PRIVATE_FBC_REPO if private else KONFLUX_DEFAULT_FBC_REPO)

    async def test_standard_lookup_ignores_private_bundle_for_same_operator(self):
        self.runtime.assembly = "stream"
        operator = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1.p2")
        public = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0.1.p2-1", operator.nvr
        )
        private = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0.1.p3-1", operator.nvr
        )
        public.operand_nvrs = ["test-agent-1.0.0-1.p2"]
        private.operand_nvrs = ["test-agent-1.0.0-2.p3"]
        named = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0.1.p2-2", operator.nvr
        )
        named.operand_nvrs = private.operand_nvrs
        self._setup_database_mocks(bundle_builds=[private, named, public], fbc_builds=[])

        self.assertIs(await self.fbc_cli.get_bundle_build_for(operator), public)

        self._setup_database_mocks(bundle_builds=[private, named], fbc_builds=[])
        with self.assertRaisesRegex(IOError, "Bundle build not found"):
            await self.fbc_cli.get_bundle_build_for(operator)

    async def test_private_exact_lookup_requires_private_inputs(self):
        self.runtime.assembly = "stream"
        operator = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1.p2")
        private = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0.1.p3-1", operator.nvr
        )
        self.fbc_cli.private_fixes = True
        self.fbc_cli.bundle_nvrs = {operator.nvr: private.nvr}
        private.operand_nvrs = ["test-agent-1.0.0-1.p3"]
        self._setup_database_mocks(bundle_builds=[private], fbc_builds=[])

        self.assertIs(await self.fbc_cli.get_bundle_build_for(operator), private)

        private.operand_nvrs = ["test-agent-1.0.0-1.p2"]
        with self.assertRaisesRegex(ValueError, "different build visibility"):
            await self.fbc_cli.get_bundle_build_for(operator)

    async def test_named_assembly_accepts_private_operands_in_shared_bundle_repository(self):
        operator = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1.p2")
        for visibility in ("p2", "p3"):
            with self.subTest(bundle_visibility=visibility):
                bundle = self._create_mock_bundle_build(
                    "test-operator-bundle", f"test-operator-bundle-1.0.0.1.{visibility}-1", operator.nvr
                )
                bundle.operand_nvrs = ["test-agent-1.0.0-2.p3"]
                self._setup_database_mocks(bundle_builds=[bundle])
                self.assertIs(await self.fbc_cli.get_bundle_build_for(operator), bundle)

    async def test_skip_rebase_rejects_private_source_with_bundle_in_art_images(self):
        self.fbc_cli.skip_rebase = True
        builder = mock.AsyncMock()
        with tempfile.TemporaryDirectory() as working_dir:
            self.runtime.working_dir = working_dir
            dockerfile = Path(
                working_dir, constants.WORKING_SUBDIR_KONFLUX_FBC_SOURCES, "test-operator", "catalog.Dockerfile"
            )
            dockerfile.parent.mkdir(parents=True)
            dockerfile.write_text(
                'FROM scratch\n'
                'LABEL com.redhat.art.private-fixes="true"\n'
                'LABEL com.redhat.art.bundle.pullspec="quay.io/example/art-images@sha256:private"\n'
            )
            with self.assertRaisesRegex(ValueError, "Cannot build private fixes source"):
                await self.fbc_cli._rebase_and_build(
                    mock.AsyncMock(), mock.AsyncMock(), builder, mock.Mock(distgit_key="test-operator"), None
                )
        builder.build.assert_not_awaited()

    async def test_get_bundle_build_for_not_found_strict(self):
        operator_build = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1")

        self._setup_database_mocks(bundle_builds=[], fbc_builds=[])

        with self.assertRaises(IOError):
            await self.fbc_cli.get_bundle_build_for(operator_build, strict=True)

    async def test_get_bundle_build_for_not_found_non_strict(self):
        operator_build = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1")

        self._setup_database_mocks(bundle_builds=[], fbc_builds=[])

        result = await self.fbc_cli.get_bundle_build_for(operator_build, strict=False)

        self.assertIsNone(result)

    async def test_get_bundle_build_for_uses_bundle_name_override(self):
        """The lookup should use the operator's overridden bundle short name, not '{name}-bundle'."""
        operator_build = self._create_mock_operator_build("test-operator", "test-operator-1.0.0-1")
        bundle_build = self._create_mock_bundle_build(
            "custom-bundle-name", "custom-bundle-name-1.0.0-1", "test-operator-1.0.0-1"
        )
        self.runtime.image_map = {
            "test-operator": mock.Mock(**{"get_olm_bundle_short_name.return_value": "custom-bundle-name"}),
        }

        seen_where = {}

        async def mock_bundle_search(*args, **kwargs):
            seen_where.update(kwargs.get('where', {}))
            yield bundle_build

        self.mock_db_for_bundles.search_builds_by_fields = mock_bundle_search

        result = await self.fbc_cli.get_bundle_build_for(operator_build)

        self.assertEqual(result, bundle_build)
        self.assertEqual(seen_where.get('name'), 'custom-bundle-name')

    @mock.patch("doozerlib.cli.fbc.KonfluxFbcRebaser.get_fbc_name")
    async def test_check_existing_fbc_build_found(self, mock_get_fbc_name):
        mock_get_fbc_name.return_value = "test-fbc"
        operator_meta = mock.Mock(distgit_key="test-operator")
        bundle_build = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0-1", "test-operator-1.0.0-1"
        )
        existing_fbc = mock.Mock(spec=KonfluxFbcBuildRecord, nvr="test-fbc-1.0.0-1")

        self._setup_database_mocks(bundle_builds=[], fbc_builds=[existing_fbc])

        result = await self.fbc_cli._check_existing_fbc_build(operator_meta, bundle_build)

        self.assertEqual(result, existing_fbc)

    @mock.patch("doozerlib.cli.fbc.KonfluxFbcRebaser.get_fbc_name")
    async def test_check_existing_fbc_build_not_found(self, mock_get_fbc_name):
        mock_get_fbc_name.return_value = "test-fbc"
        operator_meta = mock.Mock(distgit_key="test-operator")
        bundle_build = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0-1", "test-operator-1.0.0-1"
        )

        self._setup_database_mocks(bundle_builds=[], fbc_builds=[])

        result = await self.fbc_cli._check_existing_fbc_build(operator_meta, bundle_build)

        self.assertIsNone(result)

    async def test_check_existing_fbc_build_matches_ocp_target(self):
        operator_meta = mock.Mock(distgit_key="test-operator")
        bundle_build = self._create_mock_bundle_build(
            "test-operator-bundle", "test-operator-bundle-1.0.0-1", "test-operator-1.0.0-1"
        )
        # Newest first, as returned by KonfluxDb; include absent and similar targets.
        builds = [
            KonfluxFbcBuildRecord(name="test-operator-fbc", version="1.0.0", release=release)
            for release in ("6", "5.ocp4.160", "4.ocp4.16", "3.ocp5.0", "2.ocp4.18", "1.ocp4.18")
        ]

        async def search_builds(*, where, array_contains, limit, extra_patterns=None):
            matching_builds = [
                build
                for build in builds
                if all(re.search(pattern, getattr(build, field)) for field, pattern in (extra_patterns or {}).items())
            ]
            for build in matching_builds[:limit]:
                yield build

        self.mock_fbc_db.search_builds_by_fields = mock.Mock(side_effect=search_builds)

        for target, expected in (("4.16", builds[2]), ("4.18", builds[4]), ("5.0", builds[3]), ("4.1", None)):
            with self.subTest(target=target):
                self.fbc_cli.major_minor = target
                result = await self.fbc_cli._check_existing_fbc_build(operator_meta, bundle_build)
                self.assertIs(result, expected)

                query = self.mock_fbc_db.search_builds_by_fields.call_args.kwargs
                self.assertEqual(query["where"]["assembly"], self.runtime.assembly)
                self.assertEqual(query["array_contains"], {"bundle_nvrs": bundle_build.nvr})
                self.assertEqual(query["limit"], 1)


class TestFbcPriorityOptions(unittest.TestCase):
    def test_priority_defaults_and_overrides(self):
        commands = (
            (fbc_merge, []),
            (fbc_rebase_and_build, ["--version=4.18.0", "--release=1", "--message=test"]),
        )
        for command, args in commands:
            default = "7" if command is fbc_merge else None
            for extra_args, expected in (([], default), (["--build-priority=2"], "2"), (["--build-priority=1"], "1")):
                with self.subTest(command=command.name, expected=expected):
                    with command.make_context(command.name, args + extra_args, obj=mock.Mock(local=False)) as context:
                        self.assertEqual(context.params["build_priority"], expected)

    def test_rejects_invalid_priorities(self):
        for command in (fbc_merge, fbc_rebase_and_build):
            for priority in ("0", "11", "auto"):
                with self.subTest(command=command.name, priority=priority):
                    with self.assertRaises(click.BadParameter):
                        command.make_context(command.name, [f"--build-priority={priority}"])


class TestFbcMergePriority(unittest.IsolatedAsyncioTestCase):
    @mock.patch("doozerlib.cli.fbc.KonfluxFbcFragmentMerger")
    async def test_forwards_default_and_release_priorities(self, mock_merger_class):
        runtime = mock.Mock(group="openshift-4.18", working_dir="/tmp")
        runtime.group_config = Model({"vars": {"MAJOR": 4, "MINOR": 18}})
        mock_merger_class.return_value = mock.AsyncMock()
        for options, expected in (({}, "7"), ({"build_priority": "2"}, "2")):
            with self.subTest(priority=expected):
                cli = FbcMergeCli(
                    runtime=runtime,
                    konflux_kubeconfig=None,
                    konflux_context=None,
                    konflux_namespace="ocp-art-tenant",
                    dry_run=False,
                    fragments=("quay.io/example/fbc:test",),
                    dest_dir=None,
                    fbc_repo="https://example.com/fbc.git",
                    fbc_branch=None,
                    registry_auth=None,
                    message="Merge FBC",
                    skip_checks=False,
                    skip_fips_check=False,
                    **options,
                )
                await cli.run()
                self.assertEqual(mock_merger_class.call_args.kwargs["build_priority"], expected)


class TestFbcSkipRebase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        konflux_db_patcher = mock.patch("doozerlib.cli.fbc.KonfluxDb")
        self.addCleanup(konflux_db_patcher.stop)
        mock_konflux_db_class = konflux_db_patcher.start()
        mock_konflux_db = mock.AsyncMock()
        mock_konflux_db.bind = mock.Mock()
        mock_konflux_db_class.return_value = mock_konflux_db

        self.runtime = mock.Mock()
        self.fbc_cli = FbcRebaseAndBuildCli(
            runtime=self.runtime,
            version="1.0.0",
            release="1",
            commit_message="test",
            fbc_repo="https://example.com/fbc.git",
            operator_nvrs=(),
            konflux_kubeconfig=None,
            konflux_context=None,
            konflux_namespace="test-namespace",
            image_repo="quay.io/test/image",
            skip_checks=False,
            plr_template="template",
            dry_run=False,
            force=False,
            output="json",
            reset_to_prod=True,
        )

    @staticmethod
    def _create_mock_bundle_build(name, nvr, operator_nvr):
        return mock.Mock(name=name, nvr=nvr, operator_nvr=operator_nvr)

    async def test_skip_rebase_builds_existing_source_and_reports_its_nvr(self):
        self.fbc_cli.skip_rebase = True
        operator_meta = mock.Mock(distgit_key="test-operator")
        bundle_build = self._create_mock_bundle_build("bundle", "bundle-1-1", "operator-1-1")
        importer = mock.AsyncMock()
        rebaser = mock.AsyncMock()
        builder = mock.AsyncMock()
        builder.build.return_value = (
            "test-pipelinerun",
            {
                "status": {
                    "results": [
                        {"name": "IMAGE_URL", "value": "quay.io/test/staging:test-fbc-1.0.0-previous"},
                        {"name": "IMAGE_DIGEST", "value": "sha256:abc123"},
                    ]
                }
            },
        )
        with tempfile.TemporaryDirectory() as working_dir:
            self.runtime.working_dir = working_dir
            dockerfile = Path(
                working_dir, constants.WORKING_SUBDIR_KONFLUX_FBC_SOURCES, "test-operator", "catalog.Dockerfile"
            )
            dockerfile.parent.mkdir(parents=True)
            dockerfile.write_text('FROM scratch\nLABEL com.redhat.art.nvr="test-fbc-1.0.0-previous"\n')
            with (
                mock.patch.object(self.fbc_cli, "_check_existing_fbc_build", new=mock.AsyncMock()) as check,
                mock.patch.object(
                    self.fbc_cli, "_get_successful_fbc_build_by_nvr", new=mock.AsyncMock(return_value=None)
                ) as check_nvr,
            ):
                result = await self.fbc_cli._rebase_and_build(
                    importer, rebaser, builder, operator_meta, bundle_build, git_auth_secret="git-auth"
                )
            check.assert_not_called()
            check_nvr.assert_awaited_once_with("test-fbc-1.0.0-previous")
        importer.import_from_index_image.assert_not_called()
        rebaser.rebase.assert_not_called()
        builder.ensure_source.assert_awaited_once_with(operator_meta, upcycle=True)
        builder.build.assert_awaited_once_with(operator_meta, operator_nvr=None, git_auth_secret="git-auth")
        self.assertEqual(result, ("test-fbc-1.0.0-previous", "quay.io/test/image@sha256:abc123"))

    async def test_skip_rebase_rejects_published_nvr(self):
        self.fbc_cli.skip_rebase = True
        operator_meta = mock.Mock(distgit_key="test-operator")
        bundle_build = self._create_mock_bundle_build("bundle", "bundle-1-1", "operator-1-1")
        builder = mock.AsyncMock()
        existing_build = mock.Mock(
            spec=KonfluxFbcBuildRecord,
            assembly="previous-assembly",
            image_pullspec="quay.io/test/image@sha256:previous",
        )
        with tempfile.TemporaryDirectory() as working_dir:
            self.runtime.working_dir = working_dir
            dockerfile = Path(
                working_dir, constants.WORKING_SUBDIR_KONFLUX_FBC_SOURCES, "test-operator", "catalog.Dockerfile"
            )
            dockerfile.parent.mkdir(parents=True)
            dockerfile.write_text('FROM scratch\nLABEL com.redhat.art.nvr="test-fbc-1.0.0-previous"\n')
            with mock.patch.object(
                self.fbc_cli, "_get_successful_fbc_build_by_nvr", new=mock.AsyncMock(return_value=existing_build)
            ):
                with self.assertRaisesRegex(ValueError, "Successful FBC NVR test-fbc-1.0.0-previous already exists"):
                    await self.fbc_cli._rebase_and_build(
                        mock.AsyncMock(), mock.AsyncMock(), builder, operator_meta, bundle_build
                    )
        builder.ensure_source.assert_awaited_once_with(operator_meta, upcycle=True)
        builder.build.assert_not_called()

    async def test_default_build_resets_and_rebases(self):
        self.assertFalse(self.fbc_cli.skip_rebase)
        operator_meta = mock.Mock(distgit_key="test-operator")
        bundle_build = self._create_mock_bundle_build("bundle", "bundle-1-1", "operator-1-1")
        importer = mock.AsyncMock()
        rebaser = mock.AsyncMock()
        rebaser.rebase.return_value = "test-fbc-1.0.0-new"
        builder = mock.AsyncMock()
        builder.build.return_value = ("test-pipelinerun", {"status": {"results": []}})
        with mock.patch.object(self.fbc_cli, "_check_existing_fbc_build", new=mock.AsyncMock(return_value=None)):
            result = await self.fbc_cli._rebase_and_build(importer, rebaser, builder, operator_meta, bundle_build)
        importer.import_from_index_image.assert_awaited_once_with(operator_meta, index_image=None, strict=False)
        rebaser.rebase.assert_awaited_once_with(operator_meta, bundle_build, "1.0.0", "1")
        builder.build.assert_awaited_once()
        self.assertEqual(result[0], "test-fbc-1.0.0-new")
