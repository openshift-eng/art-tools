import asyncio
import json
import logging
import unittest
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import ANY, AsyncMock, MagicMock, Mock, call, patch

from artcommonlib.assembly import AssemblyTypes
from artcommonlib.konflux.konflux_build_record import (
    KonfluxBuildOutcome,
    KonfluxBundleBuildRecord,
    KonfluxFbcBuildRecord,
)
from artcommonlib.registry_config import RegistryConfig
from artcommonlib.variants import BuildVariant
from doozerlib.backend.build_repo import BuildRepo
from doozerlib.backend.konflux_client import ECVerificationResult, ImageBuildParams, KonfluxClient
from doozerlib.backend.konflux_fbc import (
    BASE_IMAGE_RHEL8_PULLSPEC_FORMAT,
    BASE_IMAGE_RHEL9_PULLSPEC_FORMAT,
    LIFECYCLE_SCHEMA,
    AssemblyBundleCsvInfo,
    KonfluxFbcBuilder,
    KonfluxFbcBuildError,
    KonfluxFbcFragmentMerger,
    KonfluxFbcImporter,
    KonfluxFbcRebaser,
    _fetch_csv_from_git,
    _generate_fbc_branch_name,
)
from doozerlib.backend.pipelinerun_utils import PipelineRunInfo
from doozerlib.image import ImageMetadata
from doozerlib.opm import OpmRegistryAuth, yaml
from tenacity import wait_none


class TestKonfluxFbcImporter(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.base_dir = Path("/tmp/konflux_fbc")
        self.group = "test-group"
        self.assembly = "test-assembly"
        self.ocp_version = (4, 9)
        self.upcycle = False
        self.push = False
        self.commit_message = "Test commit message"
        self.fbc_repo = "https://example.com/fbc-repo.git"
        self.logger = MagicMock()

        self.importer = KonfluxFbcImporter(
            base_dir=self.base_dir,
            group=self.group,
            assembly=self.assembly,
            ocp_version=self.ocp_version,
            upcycle=self.upcycle,
            push=self.push,
            commit_message=self.commit_message,
            fbc_repo=self.fbc_repo,
            auth=OpmRegistryAuth(path="/path/to/auth.json"),
            logger=self.logger,
        )

    @patch(
        "doozerlib.backend.konflux_fbc.KonfluxFbcImporter._get_package_name",
        new_callable=AsyncMock,
        return_value="test-package",
    )
    @patch(
        "doozerlib.backend.konflux_fbc.KonfluxFbcImporter._get_catalog_blobs_from_index_image",
        new_callable=AsyncMock,
        return_value=[{"schema": "olm.package", "name": "test-package"}],
    )
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcImporter._update_dir")
    @patch("doozerlib.backend.konflux_fbc.BuildRepo", spec=BuildRepo)
    @patch("doozerlib.backend.konflux_fbc.opm")
    async def test_import_from_index_image(
        self, mock_opm, mock_build_repo, mock_update_dir, mock_get_catalog_blobs, mock_get_package_name
    ):
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-distgit-key"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "9"
        index_image = "test-index-image"

        build_repo = mock_build_repo.return_value
        mock_opm.validate = AsyncMock()

        await self.importer.import_from_index_image(metadata, index_image)

        mock_build_repo.assert_called_once_with(
            url=self.fbc_repo,
            branch="art-test-group-ocp-4.9-assembly-test-assembly-fbc-test-distgit-key",
            local_dir=self.base_dir.joinpath(metadata.distgit_key),
            logger=ANY,
            verify_remote=False,
        )
        build_repo.ensure_source.assert_called_once_with(upcycle=self.upcycle, strict=False)
        mock_opm.validate.assert_called_once_with(self.base_dir.joinpath(metadata.distgit_key, "catalog"))
        build_repo.commit.assert_called_once_with(self.commit_message, allow_empty=True)
        build_repo.push.assert_not_called()
        mock_update_dir.assert_awaited_once_with(
            build_repo,
            "test-package",
            [{"schema": "olm.package", "name": "test-package"}],
            ANY,
        )
        mock_get_catalog_blobs.assert_awaited_once_with(
            index_image,
            "test-package",
            migrate_level="none",
            strict=True,
        )
        mock_get_package_name.assert_awaited_once_with(metadata)

    @patch(
        "doozerlib.backend.konflux_fbc.KonfluxFbcImporter._get_package_name",
        new_callable=AsyncMock,
        return_value="test-package",
    )
    @patch(
        "doozerlib.backend.konflux_fbc.KonfluxFbcImporter._get_catalog_blobs_from_index_image",
        new_callable=AsyncMock,
        return_value=[{"schema": "olm.package", "name": "test-package"}],
    )
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcImporter._update_dir")
    @patch("doozerlib.backend.konflux_fbc.BuildRepo", spec=BuildRepo)
    @patch("doozerlib.backend.konflux_fbc.opm")
    async def test_import_from_index_image_with_push(
        self, mock_opm, mock_build_repo, mock_update_dir, mock_get_catalog_blobs, mock_get_package_name
    ):
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-distgit-key"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "9"
        index_image = "test-index-image"

        build_repo = mock_build_repo.return_value

        mock_opm.validate = AsyncMock()

        self.importer.push = True

        await self.importer.import_from_index_image(metadata, index_image)
        build_repo.ensure_source.assert_called_once_with(upcycle=self.upcycle, strict=False)
        mock_opm.validate.assert_called_once_with(self.base_dir.joinpath(metadata.distgit_key, "catalog"))
        build_repo.commit.assert_called_once_with(self.commit_message, allow_empty=True)
        build_repo.push.assert_called_once()
        mock_update_dir.assert_awaited_once_with(
            build_repo,
            "test-package",
            [{"schema": "olm.package", "name": "test-package"}],
            ANY,
        )
        mock_get_catalog_blobs.assert_awaited_once_with(
            index_image,
            "test-package",
            migrate_level="none",
            strict=True,
        )
        mock_get_package_name.assert_awaited_once_with(metadata)

    @patch("shutil.rmtree")
    @patch("pathlib.Path.open")
    @patch("pathlib.Path.mkdir")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcImporter._get_package_name", new_callable=AsyncMock)
    @patch(
        "doozerlib.backend.konflux_fbc.KonfluxFbcImporter._get_catalog_blobs_from_index_image", new_callable=AsyncMock
    )
    @patch("doozerlib.backend.konflux_fbc.opm")
    async def test_update_dir(
        self, mock_opm, mock_get_catalog_blobs, mock_get_package_name, mock_mkdir: MagicMock, mock_open, mock_rmtree
    ):
        """Catalog blobs are written to catalog/<package>/catalog.yaml and Dockerfile is generated."""
        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        logger = MagicMock()

        mock_opm.generate_basic_template = AsyncMock()
        mock_opm.render_catalog_from_template = AsyncMock()
        mock_opm.generate_dockerfile = AsyncMock()

        package_name = "test-package"
        catalog_blobs = [{"schema": "olm.package", "name": "test-package"}]

        mock_org_catalog_file = mock_open.return_value.__enter__.return_value = StringIO()

        await self.importer._update_dir(build_repo, package_name, catalog_blobs, logger)

        self.assertEqual(mock_org_catalog_file.getvalue(), '---\nname: test-package\nschema: olm.package\n')
        mock_mkdir.assert_has_calls(
            [
                call(parents=True, exist_ok=True),
            ]
        )
        mock_opm.generate_dockerfile.assert_called_once()

    @patch("shutil.rmtree")
    @patch("pathlib.Path.open")
    @patch("pathlib.Path.mkdir")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcImporter._get_package_name", new_callable=AsyncMock)
    @patch(
        "doozerlib.backend.konflux_fbc.KonfluxFbcImporter._get_catalog_blobs_from_index_image", new_callable=AsyncMock
    )
    @patch("doozerlib.backend.konflux_fbc.opm")
    async def test_update_dir_filters_lifecycle_blobs(
        self, mock_opm, mock_get_catalog_blobs, mock_get_package_name, mock_mkdir: MagicMock, mock_open, mock_rmtree
    ):
        """Lifecycle schema blobs must be stripped before writing to disk.

        The Konflux pipeline's fbc-inject-lifecycle-oci-ta task injects fresh
        lifecycle data from PLCC. If existing lifecycle blobs from the production
        index are written to catalog.yaml, the injection task fails with
        'lifecycle data already exists'.
        """
        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        logger = MagicMock()

        mock_opm.generate_basic_template = AsyncMock()
        mock_opm.render_catalog_from_template = AsyncMock()
        mock_opm.generate_dockerfile = AsyncMock()

        package_name = "test-package"
        catalog_blobs = [
            {"schema": "olm.package", "name": "test-package"},
            {"schema": "olm.channel", "name": "stable", "package": "test-package"},
            {
                "schema": LIFECYCLE_SCHEMA,
                "package": "test-package",
                "name": "test-lifecycle",
                "entries": [{"name": "test-package.v1.0.0"}],
            },
        ]

        mock_org_catalog_file = mock_open.return_value.__enter__.return_value = StringIO()

        await self.importer._update_dir(build_repo, package_name, catalog_blobs, logger)

        written_content = mock_org_catalog_file.getvalue()
        # The lifecycle blob should NOT appear in the written output
        self.assertNotIn(LIFECYCLE_SCHEMA, written_content)
        # But the regular blobs should be present
        self.assertIn("olm.package", written_content)
        self.assertIn("olm.channel", written_content)
        # Verify logging was called about filtered blobs
        logger.info.assert_any_call(
            "Filtered out %d lifecycle blob(s) with schema %s for package %s",
            1,
            LIFECYCLE_SCHEMA,
            package_name,
        )

    @patch("shutil.rmtree")
    @patch("pathlib.Path.open")
    @patch("pathlib.Path.mkdir")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcImporter._get_package_name", new_callable=AsyncMock)
    @patch(
        "doozerlib.backend.konflux_fbc.KonfluxFbcImporter._get_catalog_blobs_from_index_image", new_callable=AsyncMock
    )
    @patch("doozerlib.backend.konflux_fbc.opm")
    async def test_update_dir_only_lifecycle_blobs_cleans_up(
        self, mock_opm, mock_get_catalog_blobs, mock_get_package_name, mock_mkdir: MagicMock, mock_open, mock_rmtree
    ):
        """When all blobs are lifecycle schema entries, the catalog dir should be removed."""
        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        logger = MagicMock()

        mock_opm.generate_basic_template = AsyncMock()
        mock_opm.render_catalog_from_template = AsyncMock()
        mock_opm.generate_dockerfile = AsyncMock()

        package_name = "test-package"
        catalog_blobs = [
            {
                "schema": LIFECYCLE_SCHEMA,
                "package": "test-package",
                "name": "test-lifecycle",
            },
        ]

        await self.importer._update_dir(build_repo, package_name, catalog_blobs, logger)

        # Since all blobs were lifecycle entries, the filtered list is empty.
        # This is treated as if catalog_blobs were None — should clean up the dir.
        # The catalog should NOT be written (no open for writing).
        mock_rmtree.assert_not_called()  # rmtree only called if catalog_dir.exists()

    @patch("doozerlib.backend.konflux_fbc.opm.render")
    async def test_render_index_image(self, mock_render):
        """Rendering an index image delegates to opm.render with the correct arguments."""
        actual = await self.importer._render_index_image("test-index-image-pullspec")
        self.assertEqual(actual, mock_render.return_value)
        mock_render.assert_called_once_with(
            "test-index-image-pullspec",
            migrate_level="none",
            auth=OpmRegistryAuth(path='/path/to/auth.json'),
            strict=True,
        )

    def test_filter_catalog_blobs(self):
        catalog_blobs = [
            {"schema": "olm.package", "name": "test-package"},
            {"schema": "olm.channel", "name": "test-channel", "package": "test-package"},
            {"schema": "olm.package", "name": "test-package2"},
            {"schema": "olm.channel", "name": "test-channel2", "package": "test-package2"},
            {"schema": "olm.package", "name": "test-package3"},
            {"schema": "olm.channel", "name": "test-channel3", "package": "test-package3"},
            {"schema": "olm.package", "name": "test-package4"},
            {"schema": "olm.channel", "name": "test-channel4", "package": "test-package4"},
        ]
        actual = self.importer._filter_catalog_blobs(catalog_blobs, {"test-package2", "test-package3"})
        self.assertEqual(actual.keys(), {"test-package2", "test-package3"})
        self.assertListEqual(
            actual["test-package2"],
            [
                {"schema": "olm.package", "name": "test-package2"},
                {"schema": "olm.channel", "name": "test-channel2", "package": "test-package2"},
            ],
        )
        self.assertListEqual(
            actual["test-package3"],
            [
                {"schema": "olm.package", "name": "test-package3"},
                {"schema": "olm.channel", "name": "test-channel3", "package": "test-package3"},
            ],
        )

    def test_filter_catalog_blobs_unknown_schema_with_package_field(self):
        """Unknown schemas that carry a 'package' field should be included, not raise."""
        lifecycle_blob = {
            "schema": "io.openshift.operators.lifecycles.v1alpha1",
            "package": "test-package2",
            "name": "test-lifecycle",
        }
        name_only_blob = {
            "schema": "some.unknown.schema.v1",
            "name": "test-package2",
        }
        catalog_blobs = [
            {"schema": "olm.package", "name": "test-package2"},
            {"schema": "olm.channel", "name": "test-channel2", "package": "test-package2"},
            lifecycle_blob,
            name_only_blob,
            {"schema": "olm.package", "name": "test-package3"},
        ]
        actual = self.importer._filter_catalog_blobs(catalog_blobs, {"test-package2"})
        self.assertEqual(actual.keys(), {"test-package2"})
        self.assertIn(lifecycle_blob, actual["test-package2"])
        self.assertIn(name_only_blob, actual["test-package2"])

    def test_filter_catalog_blobs_unknown_schema_without_package_field(self):
        """Unknown schemas with no 'package' or 'name' field should be silently skipped."""
        catalog_blobs = [
            {"schema": "olm.package", "name": "test-package"},
            {"schema": "some.unknown.schema.v1"},
        ]
        # Should not raise; the unknown blob is skipped
        actual = self.importer._filter_catalog_blobs(catalog_blobs, {"test-package"})
        self.assertEqual(actual.keys(), {"test-package"})

    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcImporter._render_index_image", new_callable=AsyncMock)
    async def test_get_catalog_blobs_from_index_image(self, mock_render_index_image):
        index_image = "test-index-image"
        mock_render_index_image.return_value = [
            {"schema": "olm.package", "name": "test-package"},
            {"schema": "olm.channel", "name": "test-channel", "package": "test-package"},
            {"schema": "olm.package", "name": "test-package2"},
            {"schema": "olm.channel", "name": "test-channel2", "package": "test-package2"},
            {"schema": "olm.package", "name": "test-package3"},
            {"schema": "olm.channel", "name": "test-channel3", "package": "test-package3"},
            {"schema": "olm.package", "name": "test-package4"},
        ]
        actual = await self.importer._get_catalog_blobs_from_index_image(index_image, "test-package")
        self.assertEqual(
            actual,
            [
                {"schema": "olm.package", "name": "test-package"},
                {"schema": "olm.channel", "name": "test-channel", "package": "test-package"},
            ],
        )
        mock_render_index_image.assert_called_once_with(index_image, migrate_level="none", strict=True)

    @patch("pathlib.Path.open")
    @patch("pathlib.Path.glob")
    async def test_get_package_name(self, mock_glob, mock_open):
        metadata = MagicMock(spec=ImageMetadata)
        runtime = metadata.runtime = MagicMock()
        metadata.distgit_key = "test-distgit-key"
        metadata.config = {
            "update-csv": {
                "manifests-dir": "test-manifests-dir",
            },
        }
        source_resolver = runtime.source_resolver
        source_resolver.get_source_dir.return_value = Path("/tmp/source-dir")
        mock_glob.return_value = iter([Path("/tmp/source-dir/test-manifests-dir/test-package-name.package.yaml")])
        mock_open.return_value.__enter__.return_value = StringIO("packageName: test-package-name")
        actual = await self.importer._get_package_name(metadata)
        self.assertEqual(actual, "test-package-name")
        source_resolver.resolve_source.assert_called_once_with(metadata)


class TestMidStreamInsertion(unittest.TestCase):
    def test_preserves_unrelated_edges_and_external_tail(self):
        """A mid-stream insert changes only its successor and the new entry."""
        entries = [
            {'name': 'operator.v1.0.2', 'replaces': 'operator.v1.0.1', 'skipRange': '>=1.0.0 <1.0.2'},
            {'name': 'operator.v1.1.0', 'replaces': 'operator.v1.0.2', 'skips': ['operator.v1.0.0']},
            {'name': 'operator.v1.1.2', 'replaces': 'operator.v1.1.0', 'skipRange': '>=1.1.0 <1.1.2'},
        ]
        new_entry = {'name': 'operator.v1.0.3'}

        KonfluxFbcRebaser._insert_mid_stream_entry(entries, new_entry)

        self.assertEqual(
            [entry['name'] for entry in entries],
            ['operator.v1.0.2', 'operator.v1.0.3', 'operator.v1.1.0', 'operator.v1.1.2'],
        )
        self.assertEqual(entries[0]['replaces'], 'operator.v1.0.1')
        self.assertEqual(new_entry['replaces'], 'operator.v1.0.2')
        self.assertEqual(entries[2]['replaces'], 'operator.v1.0.3')
        self.assertEqual(entries[2]['skips'], ['operator.v1.0.0'])
        self.assertEqual(
            entries[3], {'name': 'operator.v1.1.2', 'replaces': 'operator.v1.1.0', 'skipRange': '>=1.1.0 <1.1.2'}
        )

    def test_new_tail_inherits_external_bridge(self):
        """Inserting below the oldest entry transfers its external bridge."""
        entries = [
            {'name': 'operator.v1.0.2', 'replaces': 'operator.v1.0.0'},
            {'name': 'operator.v1.1.0', 'replaces': 'operator.v1.0.2'},
        ]
        new_entry = {'name': 'operator.v1.0.1'}

        KonfluxFbcRebaser._insert_mid_stream_entry(entries, new_entry)

        self.assertEqual(new_entry['replaces'], 'operator.v1.0.0')
        self.assertEqual(entries[1]['replaces'], 'operator.v1.0.1')
        self.assertEqual(entries[2]['replaces'], 'operator.v1.0.2')

    def test_rejects_non_linear_graph_without_mutating_it(self):
        """A damaged or branched graph is not silently rebuilt."""
        entries = [
            {'name': 'operator.v1.0.2'},
            {'name': 'operator.v1.1.0', 'replaces': 'operator.v1.0.1'},
            {'name': 'operator.v1.1.2', 'replaces': 'operator.v1.1.0'},
        ]
        original = [entry.copy() for entry in entries]

        with self.assertRaisesRegex(IOError, 'non-linear replaces graph'):
            KonfluxFbcRebaser._insert_mid_stream_entry(entries, {'name': 'operator.v1.0.3'})

        self.assertEqual(entries, original)

    def test_rejects_bundle_already_skipped(self):
        """Do not insert a bundle that an existing edge intentionally skips."""
        entries = [
            {'name': 'operator.v1.0.2'},
            {'name': 'operator.v1.1.0', 'replaces': 'operator.v1.0.2', 'skips': ['operator.v1.0.3']},
        ]

        with self.assertRaisesRegex(IOError, 'already skipped'):
            KonfluxFbcRebaser._insert_mid_stream_entry(entries, {'name': 'operator.v1.0.3'})


class TestKonfluxFbcRebaser(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.base_dir = Path("/tmp/konflux_fbc_rebaser")
        self.group = "test-group"
        self.assembly = "test-assembly"
        self.version = "1.0.0"
        self.release = "1"
        self.commit_message = "Test rebase commit message"
        self.push = False
        self.fbc_repo = "https://example.com/fbc-repo.git"
        self.upcycle = False
        self.logger = MagicMock()

        self.rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group=self.group,
            assembly=self.assembly,
            version=self.version,
            release=self.release,
            commit_message=self.commit_message,
            push=self.push,
            fbc_repo=self.fbc_repo,
            upcycle=self.upcycle,
        )

    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._rebase_dir")
    @patch("doozerlib.backend.konflux_fbc.BuildRepo", spec=BuildRepo)
    @patch("doozerlib.backend.konflux_fbc.opm")
    async def test_rebase(self, mock_opm, mock_build_repo, mock_rebase_dir):
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-distgit-key"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "9"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "9"
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="foo-bundle-1.0.0-1",
            operator_nvr="foo-operator-1.0.0-1",
            operand_nvrs=["foo-operand-1.0.0-1"],
        )
        version = "1.0.0"
        release = "1"

        build_repo = mock_build_repo.return_value
        build_repo.local_dir = self.base_dir.joinpath(metadata.distgit_key)
        mock_opm.validate = AsyncMock()
        # Non-OpenShift group: release gets OCP version suffix
        expected_release = "1.ocp4.9"
        mock_rebase_dir.return_value = f"test-distgit-key-fbc-1.0.0-{expected_release}"

        actual = await self.rebaser.rebase(metadata, bundle_build, version, release)
        self.assertEqual(actual, f"test-distgit-key-fbc-1.0.0-{expected_release}")

        mock_build_repo.assert_called_once_with(
            url=self.fbc_repo,
            branch="art-test-group-ocp-4.9-assembly-test-assembly-fbc-test-distgit-key",
            local_dir=self.base_dir.joinpath(metadata.distgit_key),
            logger=ANY,
            verify_remote=False,
        )
        build_repo.ensure_source.assert_called_once_with(upcycle=self.upcycle, strict=False)
        mock_rebase_dir.assert_called_once_with(metadata, build_repo, bundle_build, version, expected_release, ANY)
        mock_opm.validate.assert_called_once_with(self.base_dir.joinpath(metadata.distgit_key, "catalog"))
        build_repo.commit.assert_called_once_with(ANY, allow_empty=True)
        build_repo.push.assert_not_called()

    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._rebase_dir")
    @patch("doozerlib.backend.konflux_fbc.BuildRepo", spec=BuildRepo)
    @patch("doozerlib.backend.konflux_fbc.opm")
    async def test_rebase_with_push(self, mock_opm, mock_build_repo, mock_rebase_dir):
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-distgit-key"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "9"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "9"
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="foo-bundle-1.0.0-1",
            operator_nvr="foo-operator-1.0.0-1",
            operand_nvrs=["foo-operand-1.0.0-1"],
        )
        version = "1.0.0"
        release = "1"

        build_repo = mock_build_repo.return_value
        build_repo.local_dir = self.base_dir.joinpath(metadata.distgit_key)
        mock_opm.validate = AsyncMock()
        # Non-OpenShift group: release gets OCP version suffix
        expected_release = "1.ocp4.9"
        mock_rebase_dir.return_value = f"test-distgit-key-fbc-1.0.0-{expected_release}"
        self.rebaser.push = True

        actual = await self.rebaser.rebase(metadata, bundle_build, version, release)
        self.assertEqual(actual, f"test-distgit-key-fbc-1.0.0-{expected_release}")

        mock_build_repo.assert_called_once_with(
            url=self.fbc_repo,
            branch="art-test-group-ocp-4.9-assembly-test-assembly-fbc-test-distgit-key",
            local_dir=self.base_dir.joinpath(metadata.distgit_key),
            logger=ANY,
            verify_remote=False,
        )
        build_repo.ensure_source.assert_called_once_with(upcycle=self.upcycle, strict=False)
        mock_rebase_dir.assert_called_once_with(metadata, build_repo, bundle_build, version, expected_release, ANY)
        mock_opm.validate.assert_called_once_with(self.base_dir.joinpath(metadata.distgit_key, "catalog"))
        build_repo.commit.assert_called_once_with(ANY, allow_empty=True)
        build_repo.push.assert_called_once()

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle: AsyncMock,
        mock_path_unlink: Mock,
        mock_generate_dockerfile: AsyncMock,
    ):
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-distgit-key"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "9"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.get_olm_bundle_delivery_repo_name = MagicMock(return_value="openshift4/foo-bundle")
        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_digest = f"sha256:{'a' * 64}"
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="foo-bundle-1.0.0-1",
            image_pullspec=f"dev.example.com/foo-bundle@{bundle_digest}",
            image_tag="deadbeef",
            source_repo="https://example.com/foo-operator.git",
            commitish="beefdead",
            operator_nvr="foo-operator-1.0.0-1",
            operand_nvrs=[],
        )
        version = "1.0.0"
        release = "1"
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "test-image-name",
                        "operators.operatorframework.io.bundle.channels.v1": "test-channel",
                        "operators.operatorframework.io.bundle.channel.default.v1": "test-default-channel",
                        "operators.operatorframework.io.bundle.package.v1": "test-package",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }
        mock_fetch_olm_bundle_blob.return_value = (
            "test-bundle-name.1.2.3",
            "test-package",
            {
                "schema": "olm.bundle",
                "name": "test-bundle-name.1.2.3",
                "package": "test-package",
                "properties": [
                    {
                        "type": "olm.csv.metadata",
                        "value": {
                            "annotations": {
                                "olm.skipRange": ">=4.8.0 <4.17.0",
                            },
                        },
                    }
                ],
                "relatedImages": [
                    {"name": "", "image": "example.com/test-bundle@1"},
                    {"name": "test-operator", "image": "example.com/test-operator@2"},
                ],
            },
        )
        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "test-package", "defaultChannel": "test-default-channel"},
            {
                "schema": "olm.channel",
                "name": "test-default-channel",
                "package": "test-package",
                "entries": [{"name": "test-bundle-name.1.0.0"}],
            },
            {
                "schema": "olm.channel",
                "name": "test-channel",
                "package": "test-package",
                "entries": [
                    {"name": "test-bundle-name.1.0.0", "skipRange": ">=4.8.0 <4.17.0"},
                    {"name": "test-bundle-name.1.0.1", "skipRange": ">=4.8.0 <4.17.0"},
                    {
                        "name": "test-bundle-name.1.1.0",
                        "skipRange": ">=4.8.0 <4.17.0",
                        "skips": ["test-bundle-name.0.0.9", "test-bundle-name.1.0.0", "test-bundle-name.1.0.1"],
                    },
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "test-bundle-name.1.0.0",
                "package": "test-package",
                "properties": [],
                "relatedImages": [
                    {"name": "", "image": "example.com/openshift/test-bundle@1"},
                    {"name": "test-operator", "image": "example.com/test-operator@2"},
                ],
            },
        ]
        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]
        mock_get_referenced_images.return_value = [
            MagicMock(image_pullspec="example.com/art-images@2"),
        ]

        mock_load_csv_from_bundle.return_value = {
            "metadata": {
                "name": "test-bundle-name",
                "annotations": {
                    "olm.skipRange": ">=4.8.0 <4.17.0",
                },
            }
        }

        actual = await self.rebaser._rebase_dir(metadata, build_repo, bundle_build, version, release, logger)
        self.assertEqual(actual, "test-distgit-key-fbc-1.0.0-1")

        mock_fetch_olm_bundle_image_info.assert_called_once_with(bundle_build)
        mock_fetch_olm_bundle_blob.assert_called_once_with(bundle_build, migrate_level="none")
        # Replace deprecated assertDictContainsSubset with explicit checks
        expected_envs = {
            "__doozer_group": "test-group",
            "__doozer_key": "test-distgit-key",
            "__doozer_version": "1.0.0",
            "__doozer_release": "1",
            "__doozer_bundle_nvrs": "foo-bundle-1.0.0-1",
        }
        for k, v in expected_envs.items():
            self.assertIn(k, mock_dfp.envs)
            self.assertEqual(mock_dfp.envs[k], v)

        expected_labels = {
            "io.openshift.build.source-location": "https://example.com/foo-operator.git",
            "io.openshift.build.commit.id": "beefdead",
            "com.redhat.art.bundle.pullspec": f"registry.redhat.io/openshift4/foo-bundle@{bundle_digest}",
        }
        for k, v in expected_labels.items():
            self.assertIn(k, mock_dfp.labels)
            self.assertEqual(mock_dfp.labels[k], v)

        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = self.rebaser._catagorize_catalog_blobs(result_catalog_blobs)
        self.assertEqual(result_catalog_blobs.keys(), {"test-package"})
        self.assertEqual(
            result_catalog_blobs['test-package']['olm.channel']['test-default-channel']['entries'],
            [{'name': 'test-bundle-name.1.0.0'}],
        )
        # Skips-only LP channel: accumulate skips onto new head, do NOT invent replaces
        self.assertEqual(
            result_catalog_blobs["test-package"]["olm.channel"]["test-channel"]["entries"],
            [
                {"name": "test-bundle-name.1.0.0", "skipRange": ">=4.8.0 <4.17.0"},
                {"name": "test-bundle-name.1.0.1", "skipRange": ">=4.8.0 <4.17.0"},
                {"name": "test-bundle-name.1.1.0", "skipRange": ">=4.8.0 <4.17.0"},
                {
                    "name": "test-bundle-name.1.2.3",
                    "skipRange": ">=4.8.0 <4.17.0",
                    "skips": [
                        "test-bundle-name.0.0.9",
                        "test-bundle-name.1.0.0",
                        "test-bundle-name.1.0.1",
                        "test-bundle-name.1.1.0",
                    ],
                },
            ],
        )
        self.assertEqual(
            result_catalog_blobs["test-package"]["olm.bundle"].keys(),
            {"test-bundle-name.1.0.0", "test-bundle-name.1.2.3"},
        )
        bundle_blob = result_catalog_blobs["test-package"]["olm.bundle"]["test-bundle-name.1.2.3"]
        delivery_pullspec = f"registry.redhat.io/openshift4/foo-bundle@{bundle_digest}"
        self.assertEqual(bundle_blob["image"], delivery_pullspec)
        self.assertEqual(mock_dfp.labels["com.redhat.art.bundle.pullspec"], delivery_pullspec)
        self.assertEqual(mock_dfp.labels["com.redhat.art.private-fixes"], "false")
        self.assertEqual(bundle_blob["relatedImages"][0]["image"], delivery_pullspec)

        images_mirror_set_file.seek(0)
        images_mirror_set = yaml.load(images_mirror_set_file)
        self.assertEqual(len(images_mirror_set["spec"]["imageDigestMirrors"]), 2)

        mock_load_csv_from_bundle.assert_awaited_once_with(bundle_build, "manifests/")
        mock_path_unlink.assert_called_once_with()
        mock_generate_dockerfile.assert_awaited_once_with(
            build_repo.local_dir,
            'catalog',
            base_image='registry.redhat.io/openshift1/ose-operator-registry:v1.1',
            builder_image='registry.redhat.io/openshift1/ose-operator-registry:v1.1',
        )

        with self.subTest("rebase with another bundle"):
            bundle_build.nvr = "foo-bundle-1.0.0-2"
            bundle_build.image_pullspec = f"dev.example.com/foo-bundle@sha256:{'b' * 64}"
            result_catalog_file.seek(0)
            rebuilt_catalog_file = StringIO()
            mock_open.return_value.__enter__.side_effect = [
                result_catalog_file,
                rebuilt_catalog_file,
                StringIO(),
            ]
            mock_get_referenced_images.return_value = []

            await self.rebaser._rebase_dir(metadata, build_repo, bundle_build, version, release, logger)

            self.assertEqual(
                mock_dfp.labels["com.redhat.art.bundle.pullspec"],
                f"registry.redhat.io/openshift4/foo-bundle@sha256:{'b' * 64}",
            )
            self.assertEqual(mock_dfp.envs["__doozer_bundle_nvrs"], bundle_build.nvr)

        with self.subTest("private FBC uses a bundle from art-images"):
            self.rebaser.private_fixes = True
            bundle_build.image_pullspec = "quay.io/redhat-user-workloads/ocp-art-tenant/art-images@sha256:" + "c" * 64
            rebuilt_catalog_file.seek(0)
            mock_open.return_value.__enter__.side_effect = [rebuilt_catalog_file, StringIO(), StringIO()]

            await self.rebaser._rebase_dir(metadata, build_repo, bundle_build, version, release, logger)

            self.assertEqual(mock_dfp.labels["com.redhat.art.private-fixes"], "true")
            self.assertEqual(mock_dfp.labels["com.redhat.art.bundle.pullspec"], bundle_build.image_pullspec)

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir_preserves_replaces_on_rebuild(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle: AsyncMock,
        mock_path_unlink: Mock,
        mock_generate_dockerfile: AsyncMock,
    ):
        """Regression test: rebuilding an existing bundle must not lose the 'replaces' field.

        When a bundle (e.g. v8.1.3) already exists in the channel with 'replaces: v8.1.2'
        and the same bundle is rebased again (force-rebuild), the 'replaces' field must be
        preserved. Previously entry.clear() nuked the field, leaving two channel heads.
        """
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-distgit-key"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "9"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.get_olm_bundle_delivery_repo_name = MagicMock(return_value="openshift4/foo-bundle")
        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="foo-bundle-1.0.0-1",
            image_pullspec="dev.example.com/foo-bundle@sha256:abc123",
            image_tag="deadbeef",
            source_repo="https://example.com/foo-operator.git",
            commitish="beefdead",
            operator_nvr="foo-operator-1.0.0-1",
            operand_nvrs=[],
        )
        version = "1.0.0"
        release = "1"
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "test-image-name",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-v8.1",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-v8.1",
                        "operators.operatorframework.io.bundle.package.v1": "mta-operator",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }
        # The current build is v8.1.3 — same bundle that's already in the catalog
        mock_fetch_olm_bundle_blob.return_value = (
            "mta-operator.v8.1.3",
            "mta-operator",
            {
                "schema": "olm.bundle",
                "name": "mta-operator.v8.1.3",
                "package": "mta-operator",
                "image": "dev.example.com/foo-bundle@sha256:abc123",
                "relatedImages": [{"name": "", "image": "dev.example.com/foo-bundle@sha256:abc123"}],
            },
        )
        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        # Existing catalog already has v8.1.2 and v8.1.3, with v8.1.3 replacing v8.1.2.
        # This is the state after a first successful rebase. A force-rebuild reuses this state.
        existing_catalog_blobs = [
            {"schema": "olm.package", "name": "mta-operator", "defaultChannel": "stable-v8.1"},
            {
                "schema": "olm.channel",
                "name": "stable-v8.1",
                "package": "mta-operator",
                "entries": [
                    {"name": "mta-operator.v8.1.2"},
                    {"name": "mta-operator.v8.1.3", "replaces": "mta-operator.v8.1.2"},
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "mta-operator.v8.1.2",
                "package": "mta-operator",
                "relatedImages": [],
            },
            {
                "schema": "olm.bundle",
                "name": "mta-operator.v8.1.3",
                "package": "mta-operator",
                "relatedImages": [],
            },
        ]
        existing_catalog_file = StringIO()
        yaml.dump_all(existing_catalog_blobs, existing_catalog_file)
        existing_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [
            existing_catalog_file,
            result_catalog_file,
            images_mirror_set_file,
        ]
        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {"metadata": {"name": "mta-operator", "annotations": {}}}

        await self.rebaser._rebase_dir(metadata, build_repo, bundle_build, version, release, logger)

        result_catalog_file.seek(0)
        result_blobs = self.rebaser._catagorize_catalog_blobs(list(yaml.load_all(result_catalog_file)))
        channel_entries = result_blobs["mta-operator"]["olm.channel"]["stable-v8.1"]["entries"]

        # v8.1.3 must still have replaces: v8.1.2 — not cleared by entry.clear()
        v813 = next(e for e in channel_entries if e["name"] == "mta-operator.v8.1.3")
        self.assertEqual(v813.get("replaces"), "mta-operator.v8.1.2", "replaces field must be preserved on rebuild")

        # Confirm opm would not see dual heads: v8.1.2 must be superseded by v8.1.3
        superseded = {e.get("replaces") for e in channel_entries if e.get("replaces")}
        superseded |= {s for e in channel_entries for s in e.get("skips", [])}
        self.assertIn("mta-operator.v8.1.2", superseded, "v8.1.2 must be superseded so there is only one channel head")

    def test_generate_image_digest_mirror_set(self):
        olm_bundle_blobs = [
            {
                "relatedImages": [
                    {
                        "name": "pf-status-relay-rhel9-operator",
                        "image": "registry.redhat.io/openshift4/pf-status-relay-rhel9-operator@sha256:9930cd2f6519e619da1811f04e4d3a73c29f519142064a1562e0759e251bf319",
                    },
                    {
                        "name": "pf-status-relay-rhel9",
                        "image": "registry.redhat.io/openshift4/pf-status-relay-rhel9@sha256:bd8dddf22ed4d977127d8c1e89b868ecb4a34645ac09d376cedbcaa03176a846",
                    },
                    {
                        "name": "ose-kube-rbac-proxy-rhel9",
                        "image": "registry.redhat.io/openshift4/ose-kube-rbac-proxy-rhel9@sha256:683e74056df40f38004b2145b8a037dd43b56376061915f37ccb50b5ed19b404",
                    },
                    {
                        "name": "",
                        "image": "registry.redhat.io/openshift4/pf-status-relay-operator-bundle@sha256:d62745a5780f4224d49fad22be910e426cf3bfc3150b0e4cdc00fa69a6983a9b",
                    },
                ],
            },
        ]
        ref_pullspecs = [
            "build.example.com/art-images@sha256:9930cd2f6519e619da1811f04e4d3a73c29f519142064a1562e0759e251bf319",
            "build.example.com/art-images@sha256:bd8dddf22ed4d977127d8c1e89b868ecb4a34645ac09d376cedbcaa03176a846",
            "build.example.com/art-images@sha256:683e74056df40f38004b2145b8a037dd43b56376061915f37ccb50b5ed19b404",
            "build.example.com/art-images@sha256:d62745a5780f4224d49fad22be910e426cf3bfc3150b0e4cdc00fa69a6983a9b",
        ]
        result = self.rebaser._generate_image_digest_mirror_set(olm_bundle_blobs, ref_pullspecs)
        self.assertEqual(len(result["spec"]["imageDigestMirrors"]), 4)

    @patch("doozerlib.util.oc_image_info_for_arch_async", new_callable=AsyncMock)
    async def test_fetch_olm_bundle_image_info(self, mock_oc_image_info):
        bundle_build = MagicMock(spec=KonfluxBundleBuildRecord)
        bundle_build.image_pullspec = "test-image-pullspec"
        mock_oc_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "test-image-name",
                        "operators.operatorframework.io.bundle.channels.v1": "test-channel",
                        "operators.operatorframework.io.bundle.channel.default.v1": "test-default-channel",
                        "operators.operatorframework.io.bundle.package.v1": "test-package",
                    },
                },
            },
        }
        actual = await self.rebaser._fetch_olm_bundle_image_info(bundle_build)
        labels = actual["config"]["config"]["Labels"]
        self.assertEqual(labels.get("name"), "test-image-name")
        self.assertEqual(labels.get("operators.operatorframework.io.bundle.channels.v1"), "test-channel")
        self.assertEqual(labels.get("operators.operatorframework.io.bundle.channel.default.v1"), "test-default-channel")
        self.assertEqual(labels.get("operators.operatorframework.io.bundle.package.v1"), "test-package")

    @patch("doozerlib.opm.render", new_callable=AsyncMock)
    async def test_fetch_olm_bundle_blob(self, mock_render):
        bundle_build = MagicMock(spec=KonfluxBundleBuildRecord)
        bundle_build.image_pullspec = "test-image-pullspec"
        mock_render.return_value = [
            {
                "schema": "olm.bundle",
                "name": "test-bundle-name",
                "package": "test-package",
                "properties": [{"type": "olm.csv.metadata", "value": {"annotations": {}}}],
            }
        ]
        actual = await self.rebaser._fetch_olm_bundle_blob(bundle_build, migrate_level="none")
        self.assertEqual(
            actual,
            (
                "test-bundle-name",
                "test-package",
                {
                    "schema": "olm.bundle",
                    "name": "test-bundle-name",
                    "package": "test-package",
                    "properties": [{"type": "olm.csv.metadata", "value": {"annotations": {}}}],
                },
            ),
        )
        mock_render.assert_called_once_with("test-image-pullspec", migrate_level="none", auth=ANY)

    def test_categorize_catalog_blobs(self):
        deprecation_blob = {
            "schema": "olm.deprecations",
            "package": "test-package",
            "entries": [
                {"reference": {"schema": "olm.bundle", "name": "test-bundle.v1.0.0"}, "message": "deprecated"},
            ],
        }
        catalog_blobs = [
            {"schema": "olm.package", "name": "test-package"},
            {"schema": "olm.channel", "name": "test-channel", "package": "test-package"},
            {"schema": "olm.bundle", "name": "test-bundle", "package": "test-package"},
            deprecation_blob,
            {"schema": "olm.package", "name": "test-package2"},
            {"schema": "olm.channel", "name": "test-channel2", "package": "test-package2"},
            {"schema": "olm.bundle", "name": "test-bundle2", "package": "test-package2"},
        ]
        actual = self.rebaser._catagorize_catalog_blobs(catalog_blobs)
        self.assertEqual(actual.keys(), {"test-package", "test-package2"})
        self.assertEqual(
            actual["test-package"].keys(), {"olm.package", "olm.channel", "olm.bundle", "olm.deprecations"}
        )
        self.assertEqual(
            actual["test-package"]["olm.package"]["test-package"], {"schema": "olm.package", "name": "test-package"}
        )
        self.assertEqual(
            actual["test-package"]["olm.channel"]["test-channel"],
            {"schema": "olm.channel", "name": "test-channel", "package": "test-package"},
        )
        self.assertEqual(
            actual["test-package"]["olm.bundle"]["test-bundle"],
            {"schema": "olm.bundle", "name": "test-bundle", "package": "test-package"},
        )
        self.assertEqual(actual["test-package"]["olm.deprecations"]["test-package"], deprecation_blob)
        self.assertEqual(actual["test-package2"].keys(), {"olm.package", "olm.channel", "olm.bundle"})
        self.assertEqual(
            actual["test-package2"]["olm.package"]["test-package2"], {"schema": "olm.package", "name": "test-package2"}
        )
        self.assertEqual(
            actual["test-package2"]["olm.channel"]["test-channel2"],
            {"schema": "olm.channel", "name": "test-channel2", "package": "test-package2"},
        )
        self.assertEqual(
            actual["test-package2"]["olm.bundle"]["test-bundle2"],
            {"schema": "olm.bundle", "name": "test-bundle2", "package": "test-package2"},
        )

    def test_categorize_catalog_blobs_unknown_schema_with_package_field(self):
        """Unknown schemas that carry a 'package' field should be included, not raise."""
        lifecycle_blob = {
            "schema": "io.openshift.operators.lifecycles.v1alpha1",
            "package": "test-package",
            "name": "test-lifecycle",
        }
        package_only_blob = {
            "schema": "io.openshift.operators.lifecycles.v1alpha1",
            "package": "test-package",
        }
        catalog_blobs = [
            {"schema": "olm.package", "name": "test-package"},
            {"schema": "olm.channel", "name": "test-channel", "package": "test-package"},
            lifecycle_blob,
            package_only_blob,
        ]
        actual = self.rebaser._catagorize_catalog_blobs(catalog_blobs)
        self.assertIn("test-package", actual)
        self.assertIn("io.openshift.operators.lifecycles.v1alpha1", actual["test-package"])
        self.assertEqual(
            actual["test-package"]["io.openshift.operators.lifecycles.v1alpha1"]["test-lifecycle"],
            lifecycle_blob,
        )
        # package-only blob falls back to schema:package as its key
        self.assertEqual(
            actual["test-package"]["io.openshift.operators.lifecycles.v1alpha1"][
                "io.openshift.operators.lifecycles.v1alpha1:test-package"
            ],
            package_only_blob,
        )

    def test_categorize_catalog_blobs_unknown_schema_without_package_field(self):
        """Unknown schemas with no 'package' or 'name' field should be silently skipped."""
        catalog_blobs = [
            {"schema": "olm.package", "name": "test-package"},
            {"schema": "some.unknown.schema.v1"},
        ]
        # Should not raise; the unknown blob is skipped
        actual = self.rebaser._catagorize_catalog_blobs(catalog_blobs)
        self.assertEqual(actual.keys(), {"test-package"})
        self.assertNotIn("some.unknown.schema.v1", actual.get("test-package", {}))

    def test_extract_version_from_bundle_name(self):
        """Test version extraction from bundle names with 'v' prefix"""
        from semver import VersionInfo

        # Test standard format with v prefix
        version = self.rebaser._extract_version_from_bundle_name("oadp-operator.v1.3.9")
        self.assertEqual(version, VersionInfo(1, 3, 9))

        # Test another version
        version = self.rebaser._extract_version_from_bundle_name("oadp-operator.v1.4.4")
        self.assertEqual(version, VersionInfo(1, 4, 4))

        # Test without v prefix (backward compatibility for tests)
        version = self.rebaser._extract_version_from_bundle_name("test-bundle-name.v2.1.0")
        self.assertEqual(version, VersionInfo(2, 1, 0))

        # Operator names beginning with v must not be mistaken for the version marker.
        version = self.rebaser._extract_version_from_bundle_name("vault-operator.v1.1.2")
        self.assertEqual(version, VersionInfo(1, 1, 2))

        # Test invalid format - should raise ValueError
        with self.assertRaises(ValueError) as cm:
            self.rebaser._extract_version_from_bundle_name("invalid-name")
        self.assertIn("Cannot parse semantic version", str(cm.exception))

        # Test malformed version - should raise ValueError
        with self.assertRaises(ValueError) as cm:
            self.rebaser._extract_version_from_bundle_name("operator.vX.Y.Z")
        self.assertIn("Cannot parse semantic version", str(cm.exception))

    def test_rebuild_replaces_chain(self):
        """Test rebuilding replaces chain based on sorted entry order"""
        # Test with three entries in sorted order
        entries = [
            {"name": "operator.v1.0.0", "replaces": "old-operator"},
            {"name": "operator.v1.1.0"},
            {"name": "operator.v1.2.0", "replaces": "operator.v1.0.0"},
        ]

        self.rebaser._rebuild_replaces_chain(entries)

        # First entry should have no replaces
        self.assertNotIn('replaces', entries[0])

        # Second entry should replace first
        self.assertEqual(entries[1]['replaces'], 'operator.v1.0.0')

        # Third entry should replace second
        self.assertEqual(entries[2]['replaces'], 'operator.v1.1.0')

    def test_rebuild_replaces_chain_single_entry(self):
        """Test rebuilding replaces chain with single entry"""
        entries = [{"name": "operator.v1.0.0", "replaces": "old-operator"}]

        self.rebaser._rebuild_replaces_chain(entries)

        # Single entry should have no replaces
        self.assertNotIn('replaces', entries[0])

    def test_rebuild_replaces_chain_empty(self):
        """Test rebuilding replaces chain with empty list"""
        entries = []

        # Should not raise an error
        self.rebaser._rebuild_replaces_chain(entries)

        self.assertEqual(len(entries), 0)

    def test_resolve_default_channel_multiple_versioned(self):
        """Highest semver channel wins among same-prefix versioned channels"""
        channels = ["stable-6.2", "stable-6.3", "stable-6.4"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-6.3"),
            "stable-6.4",
        )

    def test_resolve_default_channel_single_versioned(self):
        """Single versioned channel returns itself"""
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(["release-1.8"], "release-1.8"),
            "release-1.8",
        )

    def test_resolve_default_channel_non_versioned(self):
        """Non-versioned channel names are returned unchanged"""
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(["stable", "candidate"], "stable"),
            "stable",
        )

    def test_resolve_default_channel_with_v_prefix(self):
        """Channels using v-prefixed versions (stable-v8.0) are resolved correctly"""
        channels = ["stable-v8.0", "stable-v8.1"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-v8.0"),
            "stable-v8.1",
        )

    def test_resolve_default_channel_ignores_different_prefix(self):
        """Only channels sharing the same prefix are compared"""
        channels = ["stable-6.3", "stable-6.4", "candidate-4.18"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-6.3"),
            "stable-6.4",
        )

    def test_resolve_default_channel_default_already_highest(self):
        """When the bundle label's channel is already the highest, it is returned"""
        channels = ["stable-6.2", "stable-6.3", "stable-6.4"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-6.4"),
            "stable-6.4",
        )

    def test_resolve_default_channel_major_only(self):
        """Channels with only a major version component are handled"""
        channels = ["release-5", "release-6"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "release-5"),
            "release-6",
        )

    def test_resolve_default_channel_empty_list(self):
        """Empty channel list returns original default unchanged"""
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel([], "stable-6.3"),
            "stable-6.3",
        )

    def test_resolve_default_channel_all_invalid_versions(self):
        """When all versions are invalid, returns original default"""
        channels = ["stable-invalid", "stable-bad", "stable-xyz"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-6.3"),
            "stable-6.3",
        )

    def test_resolve_default_channel_default_not_in_list(self):
        """Default channel not in list still finds highest version"""
        channels = ["stable-6.4", "stable-6.5"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-6.3"),
            "stable-6.5",
        )

    def test_resolve_default_channel_mixed_valid_invalid(self):
        """Mixed valid and invalid versions skips invalid ones"""
        channels = ["stable-6.2", "stable-invalid", "stable-6.4", "stable-bad"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-6.3"),
            "stable-6.4",
        )

    def test_resolve_default_channel_four_part_version(self):
        """Versions with 4+ parts use first 3 for comparison"""
        channels = ["stable-1.2.3.4", "stable-1.2.4"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-1.2.3"),
            "stable-1.2.4",
        )

    def test_resolve_default_channel_duplicates(self):
        """Duplicate channel names don't break comparison"""
        channels = ["stable-6.3", "stable-6.3", "stable-6.2"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-6.2"),
            "stable-6.3",
        )

    def test_resolve_default_channel_no_matching_prefix(self):
        """No channels with matching prefix returns original default"""
        channels = ["candidate-4.18", "preview-4.19"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-6.3"),
            "stable-6.3",
        )

    def test_resolve_default_channel_different_component_counts(self):
        """Version normalization handles different component counts"""
        channels = ["stable-6", "stable-6.3.1"]
        self.assertEqual(
            KonfluxFbcRebaser._resolve_default_channel(channels, "stable-6.3"),
            "stable-6.3.1",
        )

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_with_insert_missing_entry(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle,
        mock_path_unlink,
        mock_generate_dockerfile,
    ):
        """Test that insert_missing_entry flag causes version-ordered sorting"""
        # Create rebaser with insert_missing_entry=True
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group=self.group,
            assembly=self.assembly,
            version="1.3.9",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
            insert_missing_entry=True,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-operator"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "14"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["test-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "test-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir

        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="test-operator-bundle-1.3.9-1",
            operator_nvr="test-operator-1.3.9-1",
            operand_nvrs=[],
            image_pullspec="example.com/test-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/test-operator.git",
            commitish="abc123def",
        )

        version = "1.3.9"
        release = "1"
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "test-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable",
                        "operators.operatorframework.io.bundle.package.v1": "test-package",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "test-operator.v1.3.9",
            "test-package",
            {
                "schema": "olm.bundle",
                "name": "test-operator.v1.3.9",
                "package": "test-package",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/test-bundle@sha256:abc"}],
            },
        )

        # Set up catalog with entries in wrong order: [v1.0.0, v1.4.4]
        # After adding v1.3.9, they should be sorted to [v1.0.0, v1.3.9, v1.4.4]
        org_catalog_blobs = [
            {"schema": "olm.package", "name": "test-package", "defaultChannel": "stable"},
            {
                "schema": "olm.channel",
                "name": "stable",
                "package": "test-package",
                "entries": [
                    {"name": "test-operator.v1.0.0"},
                    {"name": "test-operator.v1.4.4"},
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "test-operator.v1.0.0",
                "package": "test-package",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {"name": "test-operator", "annotations": {}},
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        # Run the rebase
        await rebaser._rebase_dir(metadata, build_repo, bundle_build, version, release, logger)

        # Verify the entries are sorted by version
        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(result_catalog_blobs)

        entries = result_catalog_blobs["test-package"]["olm.channel"]["stable"]["entries"]
        entry_names = [e["name"] for e in entries]

        # Verify correct sorted order: v1.0.0 < v1.3.9 < v1.4.4
        self.assertEqual(entry_names, ["test-operator.v1.0.0", "test-operator.v1.3.9", "test-operator.v1.4.4"])

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_with_insert_missing_entry_replaces_chain(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle,
        mock_path_unlink,
        mock_generate_dockerfile,
    ):
        """Test that insert_missing_entry rebuilds replaces chain for non-OpenShift groups"""
        # Create rebaser with non-OpenShift group and insert_missing_entry=True
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="oadp-1.3",  # Non-OpenShift group that uses replaces
            assembly=self.assembly,
            version="1.3.8",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
            insert_missing_entry=True,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "oadp-operator"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "1"
        metadata.runtime.group_config.vars.MINOR = "3"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["oadp-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "oadp-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir

        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="oadp-operator-bundle-1.3.8-1",
            operator_nvr="oadp-operator-1.3.8-1",
            operand_nvrs=[],
            image_pullspec="example.com/oadp-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/oadp-operator.git",
            commitish="abc123def",
        )

        version = "1.3.8"
        release = "1"
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "oadp-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable",
                        "operators.operatorframework.io.bundle.package.v1": "oadp-package",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "oadp-operator.v1.3.8",
            "oadp-package",
            {
                "schema": "olm.bundle",
                "name": "oadp-operator.v1.3.8",
                "package": "oadp-package",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/oadp-bundle@sha256:abc"}],
            },
        )

        # Set up catalog with entries: [v1.3.7, v1.3.9 (replaces v1.3.7)]
        # After adding v1.3.8 and sorting, should become:
        # [v1.3.7 (no replaces), v1.3.8 (replaces v1.3.7), v1.3.9 (replaces v1.3.8)]
        org_catalog_blobs = [
            {"schema": "olm.package", "name": "oadp-package", "defaultChannel": "stable"},
            {
                "schema": "olm.channel",
                "name": "stable",
                "package": "oadp-package",
                "entries": [
                    {"name": "oadp-operator.v1.3.7"},
                    {"name": "oadp-operator.v1.3.9", "replaces": "oadp-operator.v1.3.7"},
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "oadp-operator.v1.3.7",
                "package": "oadp-package",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {"name": "oadp-operator", "annotations": {}},
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        # Run the rebase
        await rebaser._rebase_dir(metadata, build_repo, bundle_build, version, release, logger)

        # Verify the entries are sorted by version with correct replaces chain
        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(result_catalog_blobs)

        entries = result_catalog_blobs["oadp-package"]["olm.channel"]["stable"]["entries"]

        # Verify correct sorted order: v1.3.7 < v1.3.8 < v1.3.9
        self.assertEqual(len(entries), 3)

        # v1.3.7 should be first with no replaces
        self.assertEqual(entries[0]['name'], 'oadp-operator.v1.3.7')
        self.assertNotIn('replaces', entries[0])

        # v1.3.8 should be second and replace v1.3.7
        self.assertEqual(entries[1]['name'], 'oadp-operator.v1.3.8')
        self.assertEqual(entries[1]['replaces'], 'oadp-operator.v1.3.7')

        # v1.3.9 should be third and replace v1.3.8
        self.assertEqual(entries[2]['name'], 'oadp-operator.v1.3.9')
        self.assertEqual(entries[2]['replaces'], 'oadp-operator.v1.3.8')

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_mid_stream_rewires_replaces_chain(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle,
        mock_path_unlink,
        mock_generate_dockerfile,
    ):
        """LP mid-stream insert with FBC_ENABLE_MID_STREAM_REWIRE rebuilds replaces chain.

        A bundle in both stable-v1 and stable-v1.0 rewires only the shared channel.
        The shared channel's external tail edge remains connected.
        """
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="zero-trust-1.0",
            assembly=self.assembly,
            version="1.0.3",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "zero-trust-workload-identity-manager"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "21"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.group_config.vars.FBC_ENABLE_MID_STREAM_REWIRE = True
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["zt-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "zt-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir

        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="zt-operator-bundle-1.0.3-1",
            operator_nvr="zt-operator-1.0.3-1",
            operand_nvrs=[],
            image_pullspec="example.com/zt-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/zt-operator.git",
            commitish="abc123def",
        )

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "zt-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-v1,stable-v1.0",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-v1",
                        "operators.operatorframework.io.bundle.package.v1": "openshift-zt",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }
        mock_fetch_olm_bundle_blob.return_value = (
            "zero-trust-workload-identity-manager.v1.0.3",
            "openshift-zt",
            {
                "schema": "olm.bundle",
                "name": "zero-trust-workload-identity-manager.v1.0.3",
                "package": "openshift-zt",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/zt-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "openshift-zt", "defaultChannel": "stable-v1"},
            {
                "schema": "olm.channel",
                "name": "stable-v1",
                "package": "openshift-zt",
                "entries": [
                    {
                        "name": "zero-trust-workload-identity-manager.v1.0.2",
                        "replaces": "zero-trust-workload-identity-manager.v1.0.1",
                    },
                    {
                        "name": "zero-trust-workload-identity-manager.v1.1.0",
                        "replaces": "zero-trust-workload-identity-manager.v1.0.2",
                    },
                    {
                        "name": "zero-trust-workload-identity-manager.v1.1.2",
                        "replaces": "zero-trust-workload-identity-manager.v1.1.0",
                    },
                ],
            },
            {
                "schema": "olm.channel",
                "name": "stable-v1.0",
                "package": "openshift-zt",
                "entries": [{"name": "zero-trust-workload-identity-manager.v1.0.2"}],
            },
            {
                "schema": "olm.bundle",
                "name": "zero-trust-workload-identity-manager.v1.0.2",
                "package": "openshift-zt",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]
        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {"name": "zero-trust-workload-identity-manager", "annotations": {}},
            "spec": {"icon": []},
        }
        MockDockerfileParser.return_value.envs = {}
        MockDockerfileParser.return_value.labels = {}
        mock_generate_dockerfile.return_value = None

        logger = MagicMock()
        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "1.0.3", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(list(yaml.load_all(result_catalog_file)))
        entries = result_catalog_blobs["openshift-zt"]["olm.channel"]["stable-v1"]["entries"]

        self.assertEqual(
            [e["name"] for e in entries],
            [
                "zero-trust-workload-identity-manager.v1.0.2",
                "zero-trust-workload-identity-manager.v1.0.3",
                "zero-trust-workload-identity-manager.v1.1.0",
                "zero-trust-workload-identity-manager.v1.1.2",
            ],
        )
        self.assertEqual(entries[0]["replaces"], "zero-trust-workload-identity-manager.v1.0.1")
        self.assertEqual(entries[1]["replaces"], "zero-trust-workload-identity-manager.v1.0.2")
        self.assertEqual(entries[2]["replaces"], "zero-trust-workload-identity-manager.v1.0.3")
        self.assertEqual(entries[3]["replaces"], "zero-trust-workload-identity-manager.v1.1.0")
        stream_entries = result_catalog_blobs["openshift-zt"]["olm.channel"]["stable-v1.0"]["entries"]
        self.assertEqual(
            stream_entries,
            [
                {"name": "zero-trust-workload-identity-manager.v1.0.2"},
                {
                    "name": "zero-trust-workload-identity-manager.v1.0.3",
                    "replaces": "zero-trust-workload-identity-manager.v1.0.2",
                    "skips": ["zero-trust-workload-identity-manager.v1.0.2"],
                },
            ],
        )
        logger.info.assert_any_call(
            "Mid-stream insert for %s in channel %s (new version older than head %s); updating adjacent replaces edges",
            "zero-trust-workload-identity-manager.v1.0.3",
            "stable-v1",
            "zero-trust-workload-identity-manager.v1.1.2",
        )

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_mid_stream_unparseable_entry_fails_closed(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle,
        mock_path_unlink,
        mock_generate_dockerfile,
    ):
        """With mid-stream enabled, unparseable channel entry fails closed (no downgrade edge)."""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="zero-trust-1.0",
            assembly=self.assembly,
            version="1.0.3",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "zero-trust-workload-identity-manager"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "21"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.group_config.vars.FBC_ENABLE_MID_STREAM_REWIRE = True
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["zt-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "zt-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir

        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="zt-operator-bundle-1.0.3-1",
            operator_nvr="zt-operator-1.0.3-1",
            operand_nvrs=[],
            image_pullspec="example.com/zt-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/zt-operator.git",
            commitish="abc123def",
        )

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "zt-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-v1",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-v1",
                        "operators.operatorframework.io.bundle.package.v1": "openshift-zt",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }
        mock_fetch_olm_bundle_blob.return_value = (
            "zero-trust-workload-identity-manager.v1.0.3",
            "openshift-zt",
            {
                "schema": "olm.bundle",
                "name": "zero-trust-workload-identity-manager.v1.0.3",
                "package": "openshift-zt",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/zt-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "openshift-zt", "defaultChannel": "stable-v1"},
            {
                "schema": "olm.channel",
                "name": "stable-v1",
                "package": "openshift-zt",
                "entries": [
                    {"name": "zero-trust-workload-identity-manager.v1.0.2"},
                    {
                        # Unparseable legacy name — would crash sort if mid-stream proceeded
                        "name": "zero-trust-workload-identity-manager-legacy",
                        "replaces": "zero-trust-workload-identity-manager.v1.0.2",
                    },
                    {
                        "name": "zero-trust-workload-identity-manager.v1.1.2",
                        "replaces": "zero-trust-workload-identity-manager-legacy",
                    },
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "zero-trust-workload-identity-manager.v1.0.2",
                "package": "openshift-zt",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]
        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {"name": "zero-trust-workload-identity-manager", "annotations": {}},
            "spec": {"icon": []},
        }
        MockDockerfileParser.return_value.envs = {}
        MockDockerfileParser.return_value.labels = {}
        mock_generate_dockerfile.return_value = None

        logger = MagicMock()
        with self.assertRaises(IOError) as cm:
            await rebaser._rebase_dir(metadata, build_repo, bundle_build, "1.0.3", "1", logger)

        self.assertIn("cannot mid-stream insert", str(cm.exception))
        self.assertIn("Refusing replaces:HEAD", str(cm.exception))

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_mid_stream_without_flag_fails_closed(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle,
        mock_path_unlink,
        mock_generate_dockerfile,
    ):
        """Without FBC_ENABLE_MID_STREAM_REWIRE, mid-stream adds fail closed (no downgrade edge)."""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="zero-trust-1.0",
            assembly=self.assembly,
            version="1.0.3",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "zero-trust-workload-identity-manager"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "21"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.group_config.vars.FBC_ENABLE_MID_STREAM_REWIRE = "false"
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["zt-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "zt-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir

        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="zt-operator-bundle-1.0.3-1",
            operator_nvr="zt-operator-1.0.3-1",
            operand_nvrs=[],
            image_pullspec="example.com/zt-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/zt-operator.git",
            commitish="abc123def",
        )

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "zt-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-v1",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-v1",
                        "operators.operatorframework.io.bundle.package.v1": "openshift-zt",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }
        mock_fetch_olm_bundle_blob.return_value = (
            "zero-trust-workload-identity-manager.v1.0.3",
            "openshift-zt",
            {
                "schema": "olm.bundle",
                "name": "zero-trust-workload-identity-manager.v1.0.3",
                "package": "openshift-zt",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/zt-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "openshift-zt", "defaultChannel": "stable-v1"},
            {
                "schema": "olm.channel",
                "name": "stable-v1",
                "package": "openshift-zt",
                "entries": [
                    {"name": "zero-trust-workload-identity-manager.v1.0.2"},
                    {
                        "name": "zero-trust-workload-identity-manager.v1.1.0",
                        "replaces": "zero-trust-workload-identity-manager.v1.0.2",
                    },
                    {
                        "name": "zero-trust-workload-identity-manager.v1.1.2",
                        "replaces": "zero-trust-workload-identity-manager.v1.1.0",
                    },
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "zero-trust-workload-identity-manager.v1.0.2",
                "package": "openshift-zt",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]
        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {"name": "zero-trust-workload-identity-manager", "annotations": {}},
            "spec": {"icon": []},
        }
        MockDockerfileParser.return_value.envs = {}
        MockDockerfileParser.return_value.labels = {}
        mock_generate_dockerfile.return_value = None

        logger = MagicMock()
        with self.assertRaises(IOError) as cm:
            await rebaser._rebase_dir(metadata, build_repo, bundle_build, "1.0.3", "1", logger)

        self.assertIn("invalid downgrade edge", str(cm.exception))
        self.assertIn("FBC_ENABLE_MID_STREAM_REWIRE", str(cm.exception))
        self.assertIn("--insert-missing-entry", str(cm.exception))

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_tip_of_channel_keeps_replaces_head(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle,
        mock_path_unlink,
        mock_generate_dockerfile,
    ):
        """LP tip-of-channel add still uses replaces: HEAD (no mid-stream rewire)."""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="zero-trust-1.1",
            assembly=self.assembly,
            version="1.1.3",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "zero-trust-workload-identity-manager"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "21"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.group_config.vars.FBC_ENABLE_MID_STREAM_REWIRE = True
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["zt-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "zt-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir

        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="zt-operator-bundle-1.1.3-1",
            operator_nvr="zt-operator-1.1.3-1",
            operand_nvrs=[],
            image_pullspec="example.com/zt-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/zt-operator.git",
            commitish="abc123def",
        )

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "zt-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-v1",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-v1",
                        "operators.operatorframework.io.bundle.package.v1": "openshift-zt",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }
        mock_fetch_olm_bundle_blob.return_value = (
            "zero-trust-workload-identity-manager.v1.1.3",
            "openshift-zt",
            {
                "schema": "olm.bundle",
                "name": "zero-trust-workload-identity-manager.v1.1.3",
                "package": "openshift-zt",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/zt-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "openshift-zt", "defaultChannel": "stable-v1"},
            {
                "schema": "olm.channel",
                "name": "stable-v1",
                "package": "openshift-zt",
                "entries": [
                    {"name": "zero-trust-workload-identity-manager.v1.0.2"},
                    {
                        "name": "zero-trust-workload-identity-manager.v1.1.0",
                        "replaces": "zero-trust-workload-identity-manager.v1.0.2",
                    },
                    {
                        "name": "zero-trust-workload-identity-manager.v1.1.2",
                        "replaces": "zero-trust-workload-identity-manager.v1.1.0",
                    },
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "zero-trust-workload-identity-manager.v1.0.2",
                "package": "openshift-zt",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]
        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {"name": "zero-trust-workload-identity-manager", "annotations": {}},
            "spec": {"icon": []},
        }
        MockDockerfileParser.return_value.envs = {}
        MockDockerfileParser.return_value.labels = {}
        mock_generate_dockerfile.return_value = None

        logger = MagicMock()
        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "1.1.3", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(list(yaml.load_all(result_catalog_file)))
        entries = result_catalog_blobs["openshift-zt"]["olm.channel"]["stable-v1"]["entries"]
        by_name = {e["name"]: e for e in entries}

        # Tip append: new entry replaces head; older edges unchanged (not rewired)
        self.assertEqual(
            by_name["zero-trust-workload-identity-manager.v1.1.3"]["replaces"],
            "zero-trust-workload-identity-manager.v1.1.2",
        )
        self.assertEqual(
            by_name["zero-trust-workload-identity-manager.v1.1.0"]["replaces"],
            "zero-trust-workload-identity-manager.v1.0.2",
        )
        self.assertEqual(
            by_name["zero-trust-workload-identity-manager.v1.1.2"]["replaces"],
            "zero-trust-workload-identity-manager.v1.1.0",
        )
        mid_stream_logs = [c for c in logger.info.call_args_list if c.args and "Mid-stream insert" in str(c.args[0])]
        self.assertEqual(mid_stream_logs, [])

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_openshift_group_skips_mid_stream_replaces_rewire(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle,
        mock_path_unlink,
        mock_generate_dockerfile,
    ):
        """OpenShift groups must not get LP replaces:HEAD or mid-stream rewire logic."""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="openshift-4.21",
            assembly=self.assembly,
            version="4.21.0",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "cluster-logging-operator"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "21"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["clo-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "clo-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir

        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="clo-bundle-4.21.0-1",
            operator_nvr="clo-4.21.0-1",
            operand_nvrs=[],
            image_pullspec="example.com/clo-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/clo.git",
            commitish="abc123def",
        )

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "clo",
                        "operators.operatorframework.io.bundle.channels.v1": "stable",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable",
                        "operators.operatorframework.io.bundle.package.v1": "cluster-logging",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }
        # Semver older than an existing entry — would trigger mid-stream rewire for LP
        mock_fetch_olm_bundle_blob.return_value = (
            "cluster-logging.v4.21.0-202601010000",
            "cluster-logging",
            {
                "schema": "olm.bundle",
                "name": "cluster-logging.v4.21.0-202601010000",
                "package": "cluster-logging",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/clo-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "cluster-logging", "defaultChannel": "stable"},
            {
                "schema": "olm.channel",
                "name": "stable",
                "package": "cluster-logging",
                "entries": [
                    {
                        "name": "cluster-logging.v4.21.0-202602010000",
                        "skipRange": ">=4.3.0 <4.21.0-202602010000",
                    },
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "cluster-logging.v4.21.0-202602010000",
                "package": "cluster-logging",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]
        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {
                "name": "cluster-logging",
                "annotations": {"olm.skipRange": ">=4.3.0 <4.21.0-202601010000"},
            },
            "spec": {"icon": []},
        }
        MockDockerfileParser.return_value.envs = {}
        MockDockerfileParser.return_value.labels = {}
        mock_generate_dockerfile.return_value = None

        logger = MagicMock()
        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "4.21.0", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(list(yaml.load_all(result_catalog_file)))
        entries = result_catalog_blobs["cluster-logging"]["olm.channel"]["stable"]["entries"]
        new_entry = next(e for e in entries if e["name"] == "cluster-logging.v4.21.0-202601010000")

        self.assertNotIn("replaces", new_entry)
        mid_stream_logs = [c for c in logger.info.call_args_list if c.args and "Mid-stream insert" in str(c.args[0])]
        self.assertEqual(mid_stream_logs, [])

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir_resolves_highest_default_channel(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle,
        mock_path_unlink,
        mock_generate_dockerfile,
    ):
        """For non-openshift groups, defaultChannel resolves to the highest versioned channel"""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="logging-6.3",
            assembly=self.assembly,
            version="6.3.4",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "cluster-logging-operator"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "6"
        metadata.runtime.group_config.vars.MINOR = "3"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["logging-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "logging-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="cluster-logging-operator-bundle-6.3.4-1",
            operator_nvr="cluster-logging-operator-6.3.4-1",
            operand_nvrs=[],
            image_pullspec="example.com/logging-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/cluster-logging-operator.git",
            commitish="abc123def",
        )
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "cluster-logging-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-6.3",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-6.3",
                        "operators.operatorframework.io.bundle.package.v1": "cluster-logging",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "cluster-logging.v6.3.4",
            "cluster-logging",
            {
                "schema": "olm.bundle",
                "name": "cluster-logging.v6.3.4",
                "package": "cluster-logging",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/logging-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "cluster-logging", "defaultChannel": "stable-6.3"},
            {
                "schema": "olm.channel",
                "name": "stable-6.2",
                "package": "cluster-logging",
                "entries": [{"name": "cluster-logging.v6.2.9"}],
            },
            {
                "schema": "olm.channel",
                "name": "stable-6.3",
                "package": "cluster-logging",
                "entries": [{"name": "cluster-logging.v6.3.3"}],
            },
            {
                "schema": "olm.channel",
                "name": "stable-6.4",
                "package": "cluster-logging",
                "entries": [{"name": "cluster-logging.v6.4.3"}],
            },
            {
                "schema": "olm.bundle",
                "name": "cluster-logging.v6.2.9",
                "package": "cluster-logging",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {"name": "cluster-logging-operator", "annotations": {}},
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "6.3.4", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(result_catalog_blobs)

        package_blob = result_catalog_blobs["cluster-logging"]["olm.package"]["cluster-logging"]
        self.assertEqual(package_blob["defaultChannel"], "stable-6.4")

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir_openshift_group_no_resolution(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle,
        mock_path_unlink,
        mock_generate_dockerfile,
    ):
        """For openshift groups, defaultChannel is NOT resolved (remains as-is)"""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="openshift-4.17",
            assembly=self.assembly,
            version="4.17.4",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-operator"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "17"
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["test-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "test-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="test-operator-bundle-4.17.4-1",
            operator_nvr="test-operator-4.17.4-1",
            operand_nvrs=[],
            image_pullspec="example.com/test-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/test-operator.git",
            commitish="abc123def",
        )
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "test-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-6.3",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-6.3",
                        "operators.operatorframework.io.bundle.package.v1": "test-package",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "test-package.v4.17.4",
            "test-package",
            {
                "schema": "olm.bundle",
                "name": "test-package.v4.17.4",
                "package": "test-package",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/test-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "test-package", "defaultChannel": "stable-6.3"},
            {
                "schema": "olm.channel",
                "name": "stable-6.2",
                "package": "test-package",
                "entries": [{"name": "test-package.v6.2.9"}],
            },
            {
                "schema": "olm.channel",
                "name": "stable-6.3",
                "package": "test-package",
                "entries": [{"name": "test-package.v6.3.3"}],
            },
            {
                "schema": "olm.channel",
                "name": "stable-6.4",
                "package": "test-package",
                "entries": [{"name": "test-package.v6.4.3"}],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {"name": "test-operator", "annotations": {}},
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "4.17.4", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(result_catalog_blobs)

        package_blob = result_catalog_blobs["test-package"]["olm.package"]["test-package"]
        self.assertEqual(package_blob["defaultChannel"], "stable-6.3")

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir_logs_default_channel_change(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle,
        mock_path_unlink,
        mock_generate_dockerfile,
    ):
        """Logging occurs when defaultChannel is set"""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="logging-6.3",
            assembly=self.assembly,
            version="6.3.4",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "cluster-logging-operator"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "6"
        metadata.runtime.group_config.vars.MINOR = "3"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["logging-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "logging-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="cluster-logging-operator-bundle-6.3.4-1",
            operator_nvr="cluster-logging-operator-6.3.4-1",
            operand_nvrs=[],
            image_pullspec="example.com/logging-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/cluster-logging-operator.git",
            commitish="abc123def",
        )
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "cluster-logging-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-6.3",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-6.3",
                        "operators.operatorframework.io.bundle.package.v1": "cluster-logging",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "cluster-logging.v6.3.4",
            "cluster-logging",
            {
                "schema": "olm.bundle",
                "name": "cluster-logging.v6.3.4",
                "package": "cluster-logging",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/logging-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "cluster-logging", "defaultChannel": "stable-6.3"},
            {
                "schema": "olm.channel",
                "name": "stable-6.2",
                "package": "cluster-logging",
                "entries": [{"name": "cluster-logging.v6.2.9"}],
            },
            {
                "schema": "olm.channel",
                "name": "stable-6.3",
                "package": "cluster-logging",
                "entries": [{"name": "cluster-logging.v6.3.3"}],
            },
            {
                "schema": "olm.channel",
                "name": "stable-6.4",
                "package": "cluster-logging",
                "entries": [{"name": "cluster-logging.v6.4.3"}],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {"name": "cluster-logging-operator", "annotations": {}},
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "6.3.4", "1", logger)

        logger.info.assert_any_call("Setting default channel to %s", "stable-6.4")

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir_no_skips_when_disabled(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle: AsyncMock,
        mock_path_unlink: Mock,
        mock_generate_dockerfile: AsyncMock,
    ):
        """When FBC_DISABLE_CHANNEL_SKIPS is True for a non-openshift group, skips are not written."""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="logging-6.5",
            assembly=self.assembly,
            version="6.5.1",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "cluster-logging-operator"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "6"
        metadata.runtime.group_config.vars.MINOR = "5"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = True
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["logging-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "logging-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="cluster-logging-operator-bundle-6.5.1-1",
            operator_nvr="cluster-logging-operator-6.5.1-1",
            operand_nvrs=[],
            image_pullspec="example.com/logging-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/cluster-logging-operator.git",
            commitish="abc123def",
        )
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "cluster-logging-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-6.5",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-6.5",
                        "operators.operatorframework.io.bundle.package.v1": "cluster-logging",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "cluster-logging.v6.5.1",
            "cluster-logging",
            {
                "schema": "olm.bundle",
                "name": "cluster-logging.v6.5.1",
                "package": "cluster-logging",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/logging-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "cluster-logging", "defaultChannel": "stable-6.5"},
            {
                "schema": "olm.channel",
                "name": "stable-6.5",
                "package": "cluster-logging",
                "entries": [
                    {"name": "cluster-logging.v6.5.0", "skipRange": ">=6.3.0-0 <6.5.0"},
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "cluster-logging.v6.5.0",
                "package": "cluster-logging",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {
                "name": "cluster-logging-operator",
                "annotations": {"olm.skipRange": ">=6.3.0-0 <6.5.1"},
            },
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "6.5.1", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(result_catalog_blobs)

        entries = result_catalog_blobs["cluster-logging"]["olm.channel"]["stable-6.5"]["entries"]

        for entry in entries:
            self.assertNotIn("skips", entry, f"Entry {entry['name']} should not have 'skips' when disabled")

        new_entry = next(e for e in entries if e["name"] == "cluster-logging.v6.5.1")
        self.assertEqual(new_entry["skipRange"], ">=6.3.0-0 <6.5.1")
        self.assertIn("replaces", new_entry)
        self.assertEqual(new_entry["replaces"], "cluster-logging.v6.5.0")

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir_writes_skips_for_openshift_when_disabled(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle: AsyncMock,
        mock_path_unlink: Mock,
        mock_generate_dockerfile: AsyncMock,
    ):
        """OpenShift groups still write skips even when FBC_DISABLE_CHANNEL_SKIPS is True."""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="openshift-6.5",
            assembly=self.assembly,
            version="6.5.1",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "cluster-logging-operator"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "6"
        metadata.runtime.group_config.vars.MINOR = "5"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = True
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["logging-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "logging-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="cluster-logging-operator-bundle-6.5.1-1",
            operator_nvr="cluster-logging-operator-6.5.1-1",
            operand_nvrs=[],
            image_pullspec="example.com/logging-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/cluster-logging-operator.git",
            commitish="abc123def",
        )
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "cluster-logging-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-6.5",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-6.5",
                        "operators.operatorframework.io.bundle.package.v1": "cluster-logging",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "cluster-logging.v6.5.1",
            "cluster-logging",
            {
                "schema": "olm.bundle",
                "name": "cluster-logging.v6.5.1",
                "package": "cluster-logging",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/logging-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "cluster-logging", "defaultChannel": "stable-6.5"},
            {
                "schema": "olm.channel",
                "name": "stable-6.5",
                "package": "cluster-logging",
                "entries": [
                    {"name": "cluster-logging.v6.5.0", "skipRange": ">=6.3.0-0 <6.5.0"},
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "cluster-logging.v6.5.0",
                "package": "cluster-logging",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {
                "name": "cluster-logging-operator",
                "annotations": {"olm.skipRange": ">=6.3.0-0 <6.5.1"},
            },
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "6.5.1", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(result_catalog_blobs)

        entries = result_catalog_blobs["cluster-logging"]["olm.channel"]["stable-6.5"]["entries"]

        new_entry = next(e for e in entries if e["name"] == "cluster-logging.v6.5.1")
        self.assertIn("skips", new_entry, "OpenShift groups must still write skips even when flag is True")
        self.assertEqual(new_entry["skipRange"], ">=6.3.0-0 <6.5.1")

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir_replaces_graph_preserves_entries(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle: AsyncMock,
        mock_path_unlink: Mock,
        mock_generate_dockerfile: AsyncMock,
    ):
        """Replaces-based graphs (like ACM) are preserved — no skip migration, correct head."""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="acm-2.16",
            assembly=self.assembly,
            version="2.16.3",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "multiclusterhub-operator"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "2"
        metadata.runtime.group_config.vars.MINOR = "16"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["acm-hub-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "acm-hub-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="multiclusterhub-operator-bundle-2.16.3-1",
            operator_nvr="multiclusterhub-operator-2.16.3-1",
            operand_nvrs=[],
            image_pullspec="example.com/acm-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/multiclusterhub-operator.git",
            commitish="abc123def",
        )
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "multiclusterhub-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "release-2.16",
                        "operators.operatorframework.io.bundle.channel.default.v1": "release-2.16",
                        "operators.operatorframework.io.bundle.package.v1": "advanced-cluster-management",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "advanced-cluster-management.v2.16.3",
            "advanced-cluster-management",
            {
                "schema": "olm.bundle",
                "name": "advanced-cluster-management.v2.16.3",
                "package": "advanced-cluster-management",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/acm-bundle@sha256:abc"}],
            },
        )

        # ACM-style replaces-based graph matching the real production index.
        # Existing entries have deliberate replaces/skips that must be preserved.
        org_catalog_blobs = [
            {"schema": "olm.package", "name": "advanced-cluster-management", "defaultChannel": "release-2.16"},
            {
                "schema": "olm.channel",
                "name": "release-2.16",
                "package": "advanced-cluster-management",
                "entries": [
                    {
                        "name": "advanced-cluster-management.v2.16.0",
                        "skipRange": ">=2.15.0 <2.16.0",
                    },
                    {
                        "name": "advanced-cluster-management.v2.16.1",
                        "replaces": "advanced-cluster-management.v2.16.0",
                        "skipRange": ">=2.15.0 <2.16.1",
                    },
                    {
                        "name": "advanced-cluster-management.v2.16.2",
                        "replaces": "advanced-cluster-management.v2.16.0",
                        "skips": ["advanced-cluster-management.v2.16.1"],
                        "skipRange": ">=2.15.0 <2.16.2",
                    },
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "advanced-cluster-management.v2.16.0",
                "package": "advanced-cluster-management",
                "properties": [],
                "relatedImages": [],
            },
            {
                "schema": "olm.bundle",
                "name": "advanced-cluster-management.v2.16.1",
                "package": "advanced-cluster-management",
                "properties": [],
                "relatedImages": [],
            },
            {
                "schema": "olm.bundle",
                "name": "advanced-cluster-management.v2.16.2",
                "package": "advanced-cluster-management",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {
                "name": "multiclusterhub-operator",
                "annotations": {"olm.skipRange": ">=2.15.0 <2.16.3"},
            },
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "2.16.3", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(result_catalog_blobs)

        entries = result_catalog_blobs["advanced-cluster-management"]["olm.channel"]["release-2.16"]["entries"]

        # Existing entries must be preserved exactly as they were
        v2_16_0 = next(e for e in entries if e["name"] == "advanced-cluster-management.v2.16.0")
        self.assertNotIn("replaces", v2_16_0)
        self.assertNotIn("skips", v2_16_0)

        v2_16_1 = next(e for e in entries if e["name"] == "advanced-cluster-management.v2.16.1")
        self.assertEqual(v2_16_1["replaces"], "advanced-cluster-management.v2.16.0")
        self.assertNotIn("skips", v2_16_1)

        v2_16_2 = next(e for e in entries if e["name"] == "advanced-cluster-management.v2.16.2")
        self.assertEqual(v2_16_2["replaces"], "advanced-cluster-management.v2.16.0")
        self.assertEqual(v2_16_2["skips"], ["advanced-cluster-management.v2.16.1"])

        # New entry replaces the true head (v2.16.2) and has no accumulated skips
        new_entry = next(e for e in entries if e["name"] == "advanced-cluster-management.v2.16.3")
        self.assertEqual(new_entry["replaces"], "advanced-cluster-management.v2.16.2")
        self.assertEqual(new_entry["skipRange"], ">=2.15.0 <2.16.3")
        self.assertNotIn("skips", new_entry)

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir_branching_skips_no_replaces(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle: AsyncMock,
        mock_path_unlink: Mock,
        mock_generate_dockerfile: AsyncMock,
    ):
        """Branching skips without replaces still accumulate skips onto new head (backward compat)."""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="acm-2.16",
            assembly=self.assembly,
            version="2.16.3",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "multiclusterhub-operator"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "2"
        metadata.runtime.group_config.vars.MINOR = "16"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["acm-hub-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "acm-hub-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="multiclusterhub-operator-bundle-2.16.3-1",
            operator_nvr="multiclusterhub-operator-2.16.3-1",
            operand_nvrs=[],
            image_pullspec="example.com/acm-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/multiclusterhub-operator.git",
            commitish="abc123def",
        )
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "multiclusterhub-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "release-2.16",
                        "operators.operatorframework.io.bundle.channel.default.v1": "release-2.16",
                        "operators.operatorframework.io.bundle.package.v1": "advanced-cluster-management",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "advanced-cluster-management.v2.16.3",
            "advanced-cluster-management",
            {
                "schema": "olm.bundle",
                "name": "advanced-cluster-management.v2.16.3",
                "package": "advanced-cluster-management",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/acm-bundle@sha256:abc"}],
            },
        )

        # Branching graph WITHOUT replaces — skip migration should still collect
        # skips from all entries and accumulate them onto the new head.
        org_catalog_blobs = [
            {"schema": "olm.package", "name": "advanced-cluster-management", "defaultChannel": "release-2.16"},
            {
                "schema": "olm.channel",
                "name": "release-2.16",
                "package": "advanced-cluster-management",
                "entries": [
                    {"name": "advanced-cluster-management.v2.14.5", "skipRange": ">=2.12.0 <2.14.5"},
                    {
                        "name": "advanced-cluster-management.v2.15.3",
                        "skipRange": ">=2.12.0 <2.15.3",
                        "skips": ["advanced-cluster-management.v2.14.5"],
                    },
                    {
                        "name": "advanced-cluster-management.v2.16.0",
                        "skipRange": ">=2.12.0 <2.16.0",
                        "skips": ["advanced-cluster-management.v2.15.3"],
                    },
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "advanced-cluster-management.v2.14.5",
                "package": "advanced-cluster-management",
                "properties": [],
                "relatedImages": [],
            },
            {
                "schema": "olm.bundle",
                "name": "advanced-cluster-management.v2.15.3",
                "package": "advanced-cluster-management",
                "properties": [],
                "relatedImages": [],
            },
            {
                "schema": "olm.bundle",
                "name": "advanced-cluster-management.v2.16.0",
                "package": "advanced-cluster-management",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {
                "name": "multiclusterhub-operator",
                "annotations": {"olm.skipRange": ">=2.12.0 <2.16.3"},
            },
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "2.16.3", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(result_catalog_blobs)

        entries = result_catalog_blobs["advanced-cluster-management"]["olm.channel"]["release-2.16"]["entries"]

        new_entry = next(e for e in entries if e["name"] == "advanced-cluster-management.v2.16.3")
        self.assertIn("skips", new_entry)
        self.assertEqual(
            sorted(new_entry["skips"]),
            sorted(
                [
                    "advanced-cluster-management.v2.14.5",
                    "advanced-cluster-management.v2.15.3",
                    "advanced-cluster-management.v2.16.0",
                ]
            ),
        )

        # Previous entries must have their skips removed (migrated to the new head)
        for entry in entries:
            if entry["name"] != "advanced-cluster-management.v2.16.3":
                self.assertNotIn(
                    "skips",
                    entry,
                    f"Entry {entry['name']} should not retain skips after migration",
                )

        # Skips-only channel: do not invent a bogus replaces edge
        self.assertNotIn("replaces", new_entry)

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir_lp_skips_only_no_replaces(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle: AsyncMock,
        mock_path_unlink: Mock,
        mock_generate_dockerfile: AsyncMock,
    ):
        """A skips-only LP channel remains skips-only even with mid-stream rewire enabled."""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="kueue-1.4",
            assembly=self.assembly,
            version="1.4.4",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "kueue-operator"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "1"
        metadata.runtime.group_config.vars.MINOR = "4"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.group_config.vars.FBC_ENABLE_MID_STREAM_REWIRE = True
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["kueue-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "kueue-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="kueue-operator-bundle-1.4.4-1",
            operator_nvr="kueue-operator-1.4.4-1",
            operand_nvrs=[],
            image_pullspec="example.com/kueue-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/kueue-operator.git",
            commitish="abc123def",
        )
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "kueue-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-v1.4",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-v1.4",
                        "operators.operatorframework.io.bundle.package.v1": "kueue-operator",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "kueue-operator.v1.4.4",
            "kueue-operator",
            {
                "schema": "olm.bundle",
                "name": "kueue-operator.v1.4.4",
                "package": "kueue-operator",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/kueue-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "kueue-operator", "defaultChannel": "stable-v1.4"},
            {
                "schema": "olm.channel",
                "name": "stable-v1.4",
                "package": "kueue-operator",
                "entries": [
                    {"name": "kueue-operator.v1.4.0"},
                    {"name": "kueue-operator.v1.4.1"},
                    {"name": "kueue-operator.v1.4.2"},
                    {
                        "name": "kueue-operator.v1.4.3",
                        "skips": [
                            "kueue-operator.v1.4.0",
                            "kueue-operator.v1.4.1",
                            "kueue-operator.v1.4.2",
                        ],
                    },
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "kueue-operator.v1.4.3",
                "package": "kueue-operator",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {
                "name": "kueue-operator",
                "annotations": {},
            },
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "1.4.4", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(result_catalog_blobs)

        entries = result_catalog_blobs["kueue-operator"]["olm.channel"]["stable-v1.4"]["entries"]
        new_entry = next(e for e in entries if e["name"] == "kueue-operator.v1.4.4")

        self.assertEqual(
            sorted(new_entry["skips"]),
            sorted(
                [
                    "kueue-operator.v1.4.0",
                    "kueue-operator.v1.4.1",
                    "kueue-operator.v1.4.2",
                    "kueue-operator.v1.4.3",
                ]
            ),
        )
        self.assertNotIn("replaces", new_entry)
        for entry in entries:
            if entry["name"] != "kueue-operator.v1.4.4":
                self.assertNotIn("skips", entry)

    @patch("doozerlib.opm.generate_dockerfile")
    @patch("pathlib.Path.unlink")
    @patch("doozerlib.backend.konflux_fbc.load_csv_from_bundle")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_referenced_images")
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("pathlib.Path.mkdir")
    @patch("pathlib.Path.is_file", return_value=True)
    @patch("pathlib.Path.open")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_image_info", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._fetch_olm_bundle_blob", new_callable=AsyncMock)
    async def test_rebase_dir_lp_cold_start_invents_replaces(
        self,
        mock_fetch_olm_bundle_blob,
        mock_fetch_olm_bundle_image_info,
        mock_open,
        mock_is_file,
        mock_mkdir,
        MockDockerfileParser,
        mock_get_referenced_images,
        mock_load_csv_from_bundle: AsyncMock,
        mock_path_unlink: Mock,
        mock_generate_dockerfile: AsyncMock,
    ):
        """LP cold-start (single entry, no skips, no FBC_DISABLE) still invents replaces (BC)."""
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group="oadp-1.5",
            assembly=self.assembly,
            version="1.5.1",
            release="1",
            commit_message="test",
            push=False,
            fbc_repo="https://example.com/fbc.git",
            upcycle=False,
        )

        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "oadp-operator"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "1"
        metadata.runtime.group_config.vars.MINOR = "5"
        metadata.runtime.group_config.vars.FBC_DISABLE_CHANNEL_SKIPS = False
        metadata.runtime.konflux_db = MagicMock()
        metadata.config = MagicMock()
        metadata.config.delivery = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["oadp-repo"]
        metadata.get_olm_bundle_delivery_repo_name.return_value = "oadp-repo"

        build_repo = MagicMock()
        build_repo.local_dir = self.base_dir
        bundle_build = MagicMock(
            spec=KonfluxBundleBuildRecord,
            nvr="oadp-operator-bundle-1.5.1-1",
            operator_nvr="oadp-operator-1.5.1-1",
            operand_nvrs=[],
            image_pullspec="example.com/oadp-bundle@sha256:abc",
            image_tag="abc123",
            source_repo="https://example.com/oadp-operator.git",
            commitish="abc123def",
        )
        logger = MagicMock()

        mock_fetch_olm_bundle_image_info.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "name": "oadp-operator",
                        "operators.operatorframework.io.bundle.channels.v1": "stable-1.5",
                        "operators.operatorframework.io.bundle.channel.default.v1": "stable-1.5",
                        "operators.operatorframework.io.bundle.package.v1": "redhat-oadp-operator",
                        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
                    },
                },
            },
        }

        mock_fetch_olm_bundle_blob.return_value = (
            "oadp-operator.v1.5.1",
            "redhat-oadp-operator",
            {
                "schema": "olm.bundle",
                "name": "oadp-operator.v1.5.1",
                "package": "redhat-oadp-operator",
                "properties": [],
                "relatedImages": [{"name": "", "image": "example.com/oadp-bundle@sha256:abc"}],
            },
        )

        org_catalog_blobs = [
            {"schema": "olm.package", "name": "redhat-oadp-operator", "defaultChannel": "stable-1.5"},
            {
                "schema": "olm.channel",
                "name": "stable-1.5",
                "package": "redhat-oadp-operator",
                "entries": [
                    {"name": "oadp-operator.v1.5.0", "skipRange": ">=1.4.0 <1.5.0"},
                ],
            },
            {
                "schema": "olm.bundle",
                "name": "oadp-operator.v1.5.0",
                "package": "redhat-oadp-operator",
                "properties": [],
                "relatedImages": [],
            },
        ]

        org_catalog_file = StringIO()
        yaml.dump_all(org_catalog_blobs, org_catalog_file)
        org_catalog_file.seek(0)
        result_catalog_file = StringIO()
        images_mirror_set_file = StringIO()
        mock_open.return_value.__enter__.side_effect = [org_catalog_file, result_catalog_file, images_mirror_set_file]

        mock_get_referenced_images.return_value = []
        mock_load_csv_from_bundle.return_value = {
            "metadata": {
                "name": "oadp-operator",
                "annotations": {"olm.skipRange": ">=1.4.0 <1.5.1"},
            },
            "spec": {"icon": []},
        }

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {}
        mock_dfp.labels = {}

        mock_generate_dockerfile.return_value = None

        await rebaser._rebase_dir(metadata, build_repo, bundle_build, "1.5.1", "1", logger)

        result_catalog_file.seek(0)
        result_catalog_blobs = list(yaml.load_all(result_catalog_file))
        result_catalog_blobs = rebaser._catagorize_catalog_blobs(result_catalog_blobs)

        entries = result_catalog_blobs["redhat-oadp-operator"]["olm.channel"]["stable-1.5"]["entries"]
        new_entry = next(e for e in entries if e["name"] == "oadp-operator.v1.5.1")

        self.assertEqual(new_entry["replaces"], "oadp-operator.v1.5.0")
        self.assertEqual(new_entry["skips"], ["oadp-operator.v1.5.0"])


class TestFetchCsvFromGit(unittest.IsolatedAsyncioTestCase):
    """Test the _fetch_csv_from_git helper function."""

    @patch("doozerlib.backend.konflux_fbc.shutil.rmtree")
    @patch("doozerlib.backend.konflux_fbc.artlib_util.ensure_github_https_url")
    @patch("artcommonlib.git_helper.run_git_async", new_callable=AsyncMock)
    async def test_fetch_csv_from_git_success(self, mock_run_git, mock_convert_url, mock_rmtree):
        """Test successful CSV extraction from git."""
        with (
            patch("pathlib.Path.exists") as mock_exists,
            patch("pathlib.Path.rglob") as mock_rglob,
            patch(
                "builtins.open",
                unittest.mock.mock_open(
                    read_data="metadata:\n  name: test-csv\n  annotations:\n    olm.skipRange: '>=4.8.0 <4.17.0'"
                ),
            ),
        ):
            mock_exists.side_effect = [
                False,
                True,
                True,
            ]  # repo_dir doesn't exist, manifests exists, repo exists for cleanup
            mock_convert_url.return_value = "https://github.com/openshift-priv/test-operator"

            mock_csv_file = MagicMock()
            mock_csv_file.name = "test.clusterserviceversion.yaml"
            mock_csv_file.open = unittest.mock.mock_open(read_data="metadata:\n  name: test-csv")
            mock_rglob.return_value = [mock_csv_file]

            logger = MagicMock()
            work_dir = Path("/tmp/test")

            mock_run_git.return_value = None

            await _fetch_csv_from_git(
                git_url="https://github.com/openshift-priv/test-operator",
                revision="abc123",
                work_dir=work_dir,
                logger=logger,
            )

            mock_convert_url.assert_called_once_with("https://github.com/openshift-priv/test-operator")

    @patch("doozerlib.backend.konflux_fbc.shutil.rmtree")
    @patch("doozerlib.backend.konflux_fbc.artlib_util.ensure_github_https_url")
    @patch("artcommonlib.git_helper.run_git_async", new_callable=AsyncMock)
    async def test_fetch_csv_from_git_no_manifests_dir(self, mock_run_git, mock_convert_url, mock_rmtree):
        """Test when manifests directory doesn't exist."""
        with patch("pathlib.Path.exists") as mock_exists:
            mock_exists.side_effect = [False, False, True]
            mock_convert_url.return_value = "https://github.com/openshift-priv/test-operator"

            logger = MagicMock()
            work_dir = Path("/tmp/test")

            result = await _fetch_csv_from_git(
                git_url="https://github.com/openshift-priv/test-operator",
                revision="abc123",
                work_dir=work_dir,
                logger=logger,
            )

            # Should return None when manifests dir doesn't exist
            self.assertIsNone(result)


class TestKonfluxFbcRebaserAssemblyMethods(unittest.IsolatedAsyncioTestCase):
    """Test the assembly-related methods in KonfluxFbcRebaser."""

    def setUp(self):
        self.base_dir = Path("/tmp/konflux_fbc_rebaser")
        self.group = "openshift-4.20"
        self.assembly = "stream"
        self.version = "1.0.0"
        self.release = "1"
        self.commit_message = "Test rebase commit message"
        self.push = False
        self.fbc_repo = "https://example.com/fbc-repo.git"
        self.upcycle = False

        self.rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group=self.group,
            assembly=self.assembly,
            version=self.version,
            release=self.release,
            commit_message=self.commit_message,
            push=self.push,
            fbc_repo=self.fbc_repo,
            upcycle=self.upcycle,
        )

    @patch("doozerlib.backend.konflux_fbc.assembly_config_struct")
    @patch("doozerlib.backend.konflux_fbc.assembly_type")
    def test_find_future_release_assembly_found(self, mock_assembly_type, mock_assembly_config_struct):
        """Test finding a future release assembly."""
        mock_assembly_type.return_value = AssemblyTypes.STANDARD
        releases_config = MagicMock()
        releases_config.releases.keys.return_value = ["4.20.10", "4.20.11", "4.20.12"]

        mock_assembly_config_struct.side_effect = lambda rc, name, key, default: {
            "4.20.10": {"release_date": "2024-01-01"},
            "4.20.11": {"release_date": "2099-12-31"},
            "4.20.12": {"release_date": "2099-12-31"},
        }.get(name, default)

        with patch("doozerlib.backend.konflux_fbc.artlib_util.is_future_release_date") as mock_is_future:
            mock_is_future.side_effect = lambda d: d == "2099-12-31"
            result = self.rebaser._find_future_release_assembly(releases_config)

        self.assertEqual(result, "4.20.11")

    @patch("doozerlib.backend.konflux_fbc.assembly_config_struct")
    @patch("doozerlib.backend.konflux_fbc.assembly_type")
    def test_find_future_release_assembly_not_found(self, mock_assembly_type, mock_assembly_config_struct):
        """Test when no future release assembly exists."""
        mock_assembly_type.return_value = AssemblyTypes.STANDARD
        releases_config = MagicMock()
        releases_config.releases.keys.return_value = ["4.20.10", "4.20.11"]

        mock_assembly_config_struct.side_effect = lambda rc, name, key, default: {
            "4.20.10": {"release_date": "2024-01-01"},
            "4.20.11": {"release_date": "2024-06-01"},
        }.get(name, default)

        with patch("doozerlib.backend.konflux_fbc.artlib_util.is_future_release_date") as mock_is_future:
            mock_is_future.return_value = False
            result = self.rebaser._find_future_release_assembly(releases_config)

        self.assertIsNone(result)

    def test_find_future_release_assembly_empty_releases(self):
        """Test when releases config is empty."""
        releases_config = MagicMock()
        releases_config.releases.keys.return_value = []

        result = self.rebaser._find_future_release_assembly(releases_config)
        self.assertIsNone(result)

    @patch("doozerlib.backend.konflux_fbc.assembly_config_struct")
    @patch("doozerlib.backend.konflux_fbc.assembly_type")
    def test_find_future_release_assembly_skips_non_standard(self, mock_assembly_type, mock_assembly_config_struct):
        """Test that non-standard assemblies are skipped."""
        mock_assembly_type.side_effect = lambda rc, name: {
            "artXYZ": AssemblyTypes.CUSTOM,
            "4.20.11": AssemblyTypes.STANDARD,
        }.get(name, AssemblyTypes.STREAM)
        releases_config = MagicMock()
        releases_config.releases.keys.return_value = ["artXYZ", "4.20.11"]

        mock_assembly_config_struct.side_effect = lambda rc, name, key, default: {
            "artXYZ": {"release_date": "2099-12-31"},
            "4.20.11": {"release_date": "2099-12-31"},
        }.get(name, default)

        with patch("doozerlib.backend.konflux_fbc.artlib_util.is_future_release_date") as mock_is_future:
            mock_is_future.return_value = True
            result = self.rebaser._find_future_release_assembly(releases_config)

        self.assertEqual(result, "4.20.11")

    def test_get_shipment_url_for_assembly_found(self):
        """Test getting shipment URL for an assembly."""
        releases_config = MagicMock()
        releases_config.releases.get.return_value = {
            "assembly": {
                "group": {
                    "shipment": {
                        "url": "https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data/-/merge_requests/337"
                    }
                }
            }
        }

        result = self.rebaser._get_shipment_url_for_assembly(releases_config, "4.20.13")
        self.assertEqual(
            result, "https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data/-/merge_requests/337"
        )

    def test_get_shipment_url_for_assembly_not_found(self):
        """Test when shipment URL doesn't exist."""
        releases_config = MagicMock()
        releases_config.releases.get.return_value = {"assembly": {"group": {}}}

        result = self.rebaser._get_shipment_url_for_assembly(releases_config, "4.20.13")
        self.assertIsNone(result)

    def test_get_shipment_url_for_assembly_missing_assembly(self):
        """Test when assembly doesn't exist in releases."""
        releases_config = MagicMock()
        releases_config.releases.get.return_value = {}

        result = self.rebaser._get_shipment_url_for_assembly(releases_config, "nonexistent")
        self.assertIsNone(result)

    def test_find_component_in_shipment_found(self):
        """Test finding a component in shipment snapshot."""
        shipment = MagicMock()

        component1 = MagicMock()
        component1.name = "other-operator-bundle"
        component2 = MagicMock()
        component2.name = "nfd-operator-bundle"

        shipment.shipment.snapshot.spec.components = [component1, component2]

        result = self.rebaser._find_component_in_shipment(shipment, "nfd-operator")
        self.assertEqual(result, component2)

    def test_find_component_in_shipment_by_operator_name(self):
        """Test finding a component by exact operator name (no -bundle suffix)."""
        shipment = MagicMock()

        component1 = MagicMock()
        component1.name = "other-operator-bundle"
        component2 = MagicMock()
        component2.name = "cluster-nfd-operator"

        shipment.shipment.snapshot.spec.components = [component1, component2]

        result = self.rebaser._find_component_in_shipment(shipment, "cluster-nfd-operator")
        self.assertEqual(result, component2)

    def test_find_component_in_shipment_prefers_bundle_suffix(self):
        """Test that -bundle suffix match is preferred over bare operator name."""
        shipment = MagicMock()

        bare_component = MagicMock()
        bare_component.name = "nfd-operator"
        bundle_component = MagicMock()
        bundle_component.name = "nfd-operator-bundle"

        shipment.shipment.snapshot.spec.components = [bare_component, bundle_component]

        result = self.rebaser._find_component_in_shipment(shipment, "nfd-operator")
        self.assertEqual(result, bundle_component)

    def test_find_component_in_shipment_not_found(self):
        """Test when component is not found in shipment."""
        shipment = MagicMock()

        component1 = MagicMock()
        component1.name = "other-operator-bundle"

        shipment.shipment.snapshot.spec.components = [component1]

        result = self.rebaser._find_component_in_shipment(shipment, "nfd-operator")
        self.assertIsNone(result)

    def test_find_component_in_shipment_empty(self):
        """Test when shipment snapshot is None."""
        shipment = MagicMock()
        shipment.shipment.snapshot = None

        result = self.rebaser._find_component_in_shipment(shipment, "nfd-operator")
        self.assertIsNone(result)

    def test_find_component_in_shipment_uses_bundle_name_override(self):
        """A bundle_name_override should be tried before the default '{name}-bundle' pattern."""
        shipment = MagicMock()

        default_component = MagicMock()
        default_component.name = "nfd-operator-bundle"
        overridden_component = MagicMock()
        overridden_component.name = "custom-bundle-name"

        shipment.shipment.snapshot.spec.components = [default_component, overridden_component]

        result = self.rebaser._find_component_in_shipment(
            shipment, "nfd-operator", bundle_name_override="custom-bundle-name"
        )
        self.assertEqual(result, overridden_component)

    def test_find_component_in_shipment_falls_back_when_override_not_found(self):
        """If the overridden bundle name isn't in the shipment, fall back to the default pattern."""
        shipment = MagicMock()

        default_component = MagicMock()
        default_component.name = "nfd-operator-bundle"

        shipment.shipment.snapshot.spec.components = [default_component]

        result = self.rebaser._find_component_in_shipment(
            shipment, "nfd-operator", bundle_name_override="custom-bundle-name"
        )
        self.assertEqual(result, default_component)

    @patch("doozerlib.backend.konflux_fbc._fetch_csv_from_git", new_callable=AsyncMock)
    async def test_extract_csv_info_from_bundle_success(self, mock_fetch_csv):
        """Test extracting CSV info from a bundle component."""
        bundle_component = MagicMock()
        bundle_component.name = "nfd-operator-bundle"
        bundle_component.source.git.url = "https://github.com/openshift-priv/nfd-operator"
        bundle_component.source.git.revision = "abc123"

        mock_fetch_csv.return_value = {
            "metadata": {
                "name": "nfd.4.20.0-202601280915",
                "annotations": {"olm.skipRange": ">=4.8.0 <4.20.0"},
            }
        }

        result = await self.rebaser._extract_csv_info_from_bundle(bundle_component)

        self.assertIsNotNone(result)
        self.assertEqual(result[0], "nfd.4.20.0-202601280915")
        self.assertEqual(result[1], ">=4.8.0 <4.20.0")

    @patch("doozerlib.backend.konflux_fbc._fetch_csv_from_git", new_callable=AsyncMock)
    async def test_extract_csv_info_from_bundle_no_skip_range(self, mock_fetch_csv):
        """Test extracting CSV info when skipRange is not present."""
        bundle_component = MagicMock()
        bundle_component.name = "nfd-operator-bundle"
        bundle_component.source.git.url = "https://github.com/openshift-priv/nfd-operator"
        bundle_component.source.git.revision = "abc123"

        mock_fetch_csv.return_value = {
            "metadata": {
                "name": "nfd.4.20.0-202601280915",
                "annotations": {},
            }
        }

        result = await self.rebaser._extract_csv_info_from_bundle(bundle_component)

        self.assertIsNotNone(result)
        self.assertEqual(result[0], "nfd.4.20.0-202601280915")
        self.assertIsNone(result[1])

    @patch("doozerlib.backend.konflux_fbc._fetch_csv_from_git", new_callable=AsyncMock)
    async def test_extract_csv_info_from_bundle_fetch_failed(self, mock_fetch_csv):
        """Test when fetching CSV from git fails."""
        bundle_component = MagicMock()
        bundle_component.name = "nfd-operator-bundle"
        bundle_component.source.git.url = "https://github.com/openshift-priv/nfd-operator"
        bundle_component.source.git.revision = "abc123"

        mock_fetch_csv.return_value = None

        result = await self.rebaser._extract_csv_info_from_bundle(bundle_component)
        self.assertIsNone(result)

    @patch("doozerlib.backend.konflux_fbc.opm.render", new_callable=AsyncMock)
    async def test_get_bundle_blob_from_fbc_success(self, mock_render):
        """Test getting bundle blob from FBC image."""
        fbc_component = MagicMock()
        fbc_component.containerImage = "quay.io/openshift-release-dev/ocp-v4.0-art-dev@sha256:abc123"

        mock_render.return_value = [
            {"schema": "olm.package", "name": "nfd"},
            {"schema": "olm.channel", "name": "stable", "package": "nfd"},
            {"schema": "olm.bundle", "name": "nfd.4.20.0-202601280915", "package": "nfd"},
            {"schema": "olm.bundle", "name": "nfd.4.19.0", "package": "nfd"},
        ]

        result = await self.rebaser._get_bundle_blob_from_fbc(fbc_component, "nfd.4.20.0-202601280915")

        self.assertIsNotNone(result)
        self.assertEqual(result["schema"], "olm.bundle")
        self.assertEqual(result["name"], "nfd.4.20.0-202601280915")

    @patch("doozerlib.backend.konflux_fbc.opm.render", new_callable=AsyncMock)
    async def test_get_bundle_blob_from_fbc_not_found(self, mock_render):
        """Test when bundle blob is not found in FBC image."""
        fbc_component = MagicMock()
        fbc_component.containerImage = "quay.io/openshift-release-dev/ocp-v4.0-art-dev@sha256:abc123"

        mock_render.return_value = [
            {"schema": "olm.package", "name": "nfd"},
            {"schema": "olm.bundle", "name": "nfd.4.19.0", "package": "nfd"},
        ]

        result = await self.rebaser._get_bundle_blob_from_fbc(fbc_component, "nfd.4.20.0-nonexistent")
        self.assertIsNone(result)

    @patch("doozerlib.backend.konflux_fbc.opm.render", new_callable=AsyncMock)
    async def test_get_bundle_blob_from_fbc_empty_blobs(self, mock_render):
        """Test when FBC image returns no blobs."""
        fbc_component = MagicMock()
        fbc_component.containerImage = "quay.io/openshift-release-dev/ocp-v4.0-art-dev@sha256:abc123"

        mock_render.return_value = []

        result = await self.rebaser._get_bundle_blob_from_fbc(fbc_component, "nfd.4.20.0")
        self.assertIsNone(result)

    @patch("doozerlib.backend.konflux_fbc.get_shipment_config_from_mr")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_bundle_blob_from_fbc", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._extract_csv_info_from_bundle", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._find_component_in_shipment")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_shipment_url_for_assembly")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._find_future_release_assembly")
    async def test_get_assembly_bundle_csv_info_stream_assembly(
        self,
        mock_find_future,
        mock_get_shipment_url,
        mock_find_component,
        mock_extract_csv,
        mock_get_bundle_blob,
        mock_get_shipment_config,
    ):
        """Test getting assembly bundle CSV info for stream assembly."""
        metadata = MagicMock()
        metadata.distgit_key = "nfd-operator"
        metadata.runtime.get_releases_config.return_value = MagicMock()

        # Setup mocks
        mock_find_future.return_value = "4.20.13"
        mock_get_shipment_url.return_value = "https://gitlab.example.com/mr/123"

        bundle_component = MagicMock()
        bundle_component.name = "nfd-operator-bundle"
        fbc_component = MagicMock()
        fbc_component.containerImage = "quay.io/test@sha256:abc"

        mock_find_component.side_effect = [bundle_component, fbc_component]
        mock_extract_csv.return_value = ("nfd.4.20.0-202601280915", ">=4.8.0 <4.20.0")
        mock_get_bundle_blob.return_value = {"schema": "olm.bundle", "name": "nfd.4.20.0-202601280915"}

        result = await self.rebaser._get_assembly_bundle_csv_info(metadata)

        self.assertIsNotNone(result)
        self.assertIsInstance(result, AssemblyBundleCsvInfo)
        self.assertEqual(result.csv_name, "nfd.4.20.0-202601280915")
        self.assertEqual(result.skip_range, ">=4.8.0 <4.20.0")
        self.assertIsNotNone(result.bundle_blob)

    @patch("doozerlib.backend.konflux_fbc.get_shipment_config_from_mr")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_bundle_blob_from_fbc", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._extract_csv_info_from_bundle", new_callable=AsyncMock)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._find_component_in_shipment")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_shipment_url_for_assembly")
    async def test_get_assembly_bundle_csv_info_named_assembly(
        self,
        mock_get_shipment_url,
        mock_find_component,
        mock_extract_csv,
        mock_get_bundle_blob,
        mock_get_shipment_config,
    ):
        """Test getting assembly bundle CSV info for named assembly."""
        # Create rebaser with named assembly
        rebaser = KonfluxFbcRebaser(
            base_dir=self.base_dir,
            group=self.group,
            assembly="4.20.13",  # Named assembly
            version=self.version,
            release=self.release,
            commit_message=self.commit_message,
            push=self.push,
            fbc_repo=self.fbc_repo,
            upcycle=self.upcycle,
        )

        metadata = MagicMock()
        metadata.distgit_key = "nfd-operator"
        metadata.runtime.get_releases_config.return_value = MagicMock()

        mock_get_shipment_url.return_value = "https://gitlab.example.com/mr/123"

        bundle_component = MagicMock()
        fbc_component = MagicMock()
        fbc_component.containerImage = "quay.io/test@sha256:abc"

        mock_find_component.side_effect = [bundle_component, fbc_component]
        mock_extract_csv.return_value = ("nfd.4.20.13", None)
        mock_get_bundle_blob.return_value = {"schema": "olm.bundle", "name": "nfd.4.20.13"}

        result = await rebaser._get_assembly_bundle_csv_info(metadata)

        self.assertIsNotNone(result)
        self.assertEqual(result.csv_name, "nfd.4.20.13")
        self.assertIsNone(result.skip_range)

    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._find_future_release_assembly")
    async def test_get_assembly_bundle_csv_info_no_future_release(self, mock_find_future):
        """Test when no future release is found for stream assembly."""
        metadata = MagicMock()
        metadata.distgit_key = "nfd-operator"
        metadata.runtime.get_releases_config.return_value = MagicMock()

        mock_find_future.return_value = None

        result = await self.rebaser._get_assembly_bundle_csv_info(metadata)
        self.assertIsNone(result)

    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._get_shipment_url_for_assembly")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcRebaser._find_future_release_assembly")
    async def test_get_assembly_bundle_csv_info_no_shipment_url(self, mock_find_future, mock_get_shipment_url):
        """Test when shipment URL is not found."""
        metadata = MagicMock()
        metadata.distgit_key = "nfd-operator"
        metadata.runtime.get_releases_config.return_value = MagicMock()

        mock_find_future.return_value = "4.20.13"
        mock_get_shipment_url.return_value = None

        result = await self.rebaser._get_assembly_bundle_csv_info(metadata)
        self.assertIsNone(result)


class TestKonfluxFbcBuilder(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.base_dir = Path("/tmp/konflux_fbc_builder")
        self.group = "test-group"
        self.assembly = "test-assembly"
        self.product = "test-product"
        self.db = MagicMock()
        self.fbc_repo = "https://example.com/fbc-repo.git"
        self.konflux_namespace = "test-namespace"
        self.konflux_kubeconfig = "/path/to/kube/config"
        self.konflux_context = None
        self.image_repo = "quay.io/test-repo"
        self.skip_checks = False
        self.pipelinerun_template_url = "https://example.com/template.yaml"
        self.dry_run = False
        self.record_logger = MagicMock()
        self.logger = logging.getLogger("test-logger")

        with patch("doozerlib.backend.konflux_fbc.KonfluxClient", spec=KonfluxClient) as MockKonfluxClient:
            self.kube_client = MockKonfluxClient.from_kubeconfig.return_value = AsyncMock(spec=KonfluxClient)
            self.builder = KonfluxFbcBuilder(
                base_dir=self.base_dir,
                group=self.group,
                assembly=self.assembly,
                product=self.product,
                db=self.db,
                fbc_repo=self.fbc_repo,
                konflux_namespace=self.konflux_namespace,
                konflux_kubeconfig=self.konflux_kubeconfig,
                konflux_context=self.konflux_context,
                image_repo=self.image_repo,
                skip_checks=self.skip_checks,
                pipelinerun_template_url=self.pipelinerun_template_url,
                dry_run=self.dry_run,
                record_logger=self.record_logger,
                logger=self.logger,
            )

    @patch("doozerlib.backend.konflux_fbc.BuildRepo", spec=BuildRepo)
    async def test_ensure_source_refreshes_expected_branch(self, mock_build_repo):
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-operator"
        metadata.get_olm_bundle_short_name.return_value = "test-operator-bundle"
        metadata.runtime = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = 4
        metadata.runtime.group_config.vars.MINOR = 18

        build_repo = await self.builder.ensure_source(metadata, upcycle=True)

        self.assertIs(build_repo, mock_build_repo.return_value)
        mock_build_repo.assert_called_once_with(
            url=self.fbc_repo,
            branch="art-test-group-ocp-4.18-assembly-test-assembly-fbc-test-operator",
            local_dir=self.base_dir / "test-operator",
            logger=ANY,
            verify_remote=False,
        )
        build_repo.ensure_source.assert_awaited_once_with(upcycle=True, strict=True)

    @patch("doozerlib.backend.konflux_fbc.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_get_build_arches_uses_target_group(self, mock_read_group):
        metadata = MagicMock(spec=ImageMetadata)
        metadata.runtime = MagicMock()
        metadata.runtime.data_path = "https://example.com/ocp-build-data"
        metadata.get_arches.return_value = list(KonfluxClient.SUPPORTED_ARCHES.keys())
        mock_read_group.return_value = (0, "- x86_64\n", "")

        for minor in (12, 13):
            with self.subTest(minor=minor):
                self.builder.major_minor_override = (4, minor)
                arches = await self.builder._get_build_arches(metadata, self.logger)
                self.assertEqual(arches, ["x86_64"])
                mock_read_group.assert_awaited_once_with(
                    [
                        'doozer',
                        '--data-path=https://example.com/ocp-build-data',
                        f'--group=openshift-4.{minor}',
                        'config:read-group',
                        'konflux.arches',
                        '--yaml',
                    ]
                )
                mock_read_group.reset_mock()
        metadata.get_arches.assert_not_called()

    @patch("doozerlib.backend.konflux_fbc.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_get_build_arches_rejects_failed_or_invalid_target_lookup(self, mock_read_group):
        metadata = MagicMock(spec=ImageMetadata)
        metadata.runtime = MagicMock()
        metadata.runtime.data_path = "https://example.com/ocp-build-data"
        self.builder.major_minor_override = (4, 13)

        mock_read_group.side_effect = ChildProcessError("config lookup failed")
        with self.assertRaisesRegex(RuntimeError, "Failed to read konflux.arches from group openshift-4.13"):
            await self.builder._get_build_arches(metadata, self.logger)

        mock_read_group.side_effect = None
        for output in ("", "x86_64\n", "- x86_64\n- 42\n"):
            with self.subTest(output=output):
                mock_read_group.return_value = (0, output, "")
                with self.assertRaisesRegex(ValueError, "Invalid konflux.arches from group openshift-4.13"):
                    await self.builder._get_build_arches(metadata, self.logger)
        metadata.get_arches.assert_not_called()

    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("doozerlib.backend.konflux_fbc.KonfluxClient.resource_url")
    async def test_update_konflux_db_stores_build_variant(self, mock_resource_url, mock_dockerfile_parser):
        metadata = MagicMock()
        metadata.distgit_key = "test-fbc"
        metadata.runtime.group = "test-group"
        metadata.runtime.assembly = "test-assembly"
        metadata.runtime.variant = BuildVariant.COO

        build_repo = MagicMock()
        build_repo.https_url = "https://example.com/fbc.git"
        build_repo.commit_hash = "test-commit"
        build_repo.local_dir = Path("/path/to/local/dir")

        mock_dockerfile = MagicMock()
        mock_dockerfile.labels = {
            "com.redhat.art.name": "test-fbc",
            "com.redhat.art.nvr": "test-fbc-1.0-1",
            "io.openshift.build.source-location": "https://example.com/source.git",
            "io.openshift.build.commit.id": "source-commit",
        }
        mock_dockerfile.envs = {
            "__doozer_version": "1.0",
            "__doozer_release": "1",
            "__doozer_bundle_nvrs": "bundle-1.0-1",
        }
        mock_dockerfile_parser.return_value = mock_dockerfile
        mock_resource_url.return_value = "https://example.com/pipelinerun"
        pipelinerun = PipelineRunInfo(
            {
                "metadata": {
                    "name": "test-pipelinerun",
                    "labels": {"appstudio.openshift.io/component": "test-component"},
                },
                "status": {
                    "startTime": "2023-10-01T12:00:00Z",
                    "completionTime": "2023-10-01T12:30:00Z",
                },
            },
            {},
        )
        self.db.record_cls = KonfluxFbcBuildRecord

        await self.builder._update_konflux_db(
            metadata,
            build_repo,
            pipelinerun,
            KonfluxBuildOutcome.FAILURE,
            ["x86_64"],
        )

        build_record = self.db.add_build.call_args[0][0]
        self.assertEqual(build_record.build_variant, BuildVariant.COO)
        self.assertEqual(build_record.build_priority, 7)

    async def test_start_build(self):
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "foo"
        metadata.runtime = MagicMock()
        metadata.runtime.assembly = "test"
        build_repo = MagicMock(
            spec=BuildRepo, https_url="https://example.com/foo.git", branch="test-branch", commit_hash="deadbeef"
        )
        kube_client = self.kube_client
        kube_client.resource_url.return_value = "https://example.com/pipelinerun/test-pipeline-run-name"
        # Simulate component not existing yet so ensure_component is called
        kube_client.get_component.return_value = None
        pplr = kube_client.start_pipeline_run_for_image_build.return_value = MagicMock(
            **{"metadata.name": "test-pipeline-run-name"},
        )

        result = await self.builder._start_build(
            metadata,
            build_repo,
            output_image="test-image-pullspec",
            arches=["x86_64", "s390x"],
            logger=self.logger,
        )
        kube_client.ensure_application.assert_awaited_once_with(name="fbc-test-group", display_name="fbc-test-group")
        kube_client.get_component.assert_awaited_once_with("fbc-test-group-foo", strict=False)
        kube_client.ensure_component.assert_awaited_once_with(
            name="fbc-test-group-foo",
            application="fbc-test-group",
            component_name="fbc-test-group-foo",
            image_repo="test-image-pullspec",
            source_url=build_repo.https_url,
            revision=build_repo.branch,
        )
        kube_client.start_pipeline_run_for_image_build.assert_awaited_once_with(
            generate_name='fbc-test-group-foo-',
            namespace='test-namespace',
            application_name='fbc-test-group',
            component_name='fbc-test-group-foo',
            git_url='https://example.com/foo.git',
            commit_sha="deadbeef",
            target_branch='test-branch',
            output_image='test-image-pullspec',
            building_arches=['x86_64', 's390x'],
            pipelinerun_template_url='https://example.com/template.yaml',
            build_params=ImageBuildParams(
                skip_tasks=("apply-tags",),
                hermetic=True,
                dockerfile='catalog.Dockerfile',
                fetch_tags=False,
                skip_checks=False,
                skip_fips_check=False,
                build_priority='7',
            ),
        )
        self.assertEqual(result, (pplr, "https://example.com/pipelinerun/test-pipeline-run-name"))

    async def test_start_build_2(self):
        self.builder.build_priority = "2"
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "foo"
        metadata.runtime = MagicMock()
        metadata.runtime.assembly = "stream"
        metadata.runtime.group = "openshift-4.20"
        metadata.config = MagicMock()
        metadata.config.delivery.delivery_repo_names = ["openshift4/sample-operator-1", "openshift4/sample-operator-2"]
        build_repo = MagicMock(
            spec=BuildRepo, https_url="https://example.com/foo.git", branch="test-branch", commit_hash="deadbeef"
        )
        kube_client = self.kube_client
        kube_client.resource_url.return_value = "https://example.com/pipelinerun/test-pipeline-run-name"
        # Simulate component not existing yet so ensure_component is called
        kube_client.get_component.return_value = None
        pplr = kube_client.start_pipeline_run_for_image_build.return_value = MagicMock(
            **{"metadata.name": "test-pipeline-run-name"},
        )

        result = await self.builder._start_build(
            metadata,
            build_repo,
            output_image="test-image-pullspec",
            arches=["x86_64", "s390x"],
            logger=self.logger,
        )
        kube_client.ensure_application.assert_awaited_once_with(name="fbc-test-group", display_name="fbc-test-group")
        kube_client.get_component.assert_awaited_once_with("fbc-test-group-foo", strict=False)
        kube_client.ensure_component.assert_awaited_once_with(
            name="fbc-test-group-foo",
            application="fbc-test-group",
            component_name="fbc-test-group-foo",
            image_repo="test-image-pullspec",
            source_url=build_repo.https_url,
            revision=build_repo.branch,
        )
        kube_client.start_pipeline_run_for_image_build.assert_awaited_once_with(
            generate_name='fbc-test-group-foo-',
            namespace='test-namespace',
            application_name='fbc-test-group',
            component_name='fbc-test-group-foo',
            git_url='https://example.com/foo.git',
            commit_sha="deadbeef",
            target_branch='test-branch',
            output_image='test-image-pullspec',
            building_arches=['x86_64', 's390x'],
            pipelinerun_template_url='https://example.com/template.yaml',
            build_params=ImageBuildParams(
                skip_tasks=("apply-tags",),
                skip_checks=False,
                hermetic=True,
                fetch_tags=False,
                dockerfile='catalog.Dockerfile',
                build_priority='2',
            ),
        )
        self.assertEqual(result, (pplr, "https://example.com/pipelinerun/test-pipeline-run-name"))

    @patch("pathlib.Path.exists", return_value=False)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcBuilder._update_konflux_db")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcBuilder._start_build")
    @patch("doozerlib.backend.konflux_fbc.BuildRepo", spec=BuildRepo)
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    async def test_build(
        self, MockDockerfileParser, MockBuildRepo, mock_start_build, mock_update_konflux_db: AsyncMock, mock_exists
    ):
        mock_konflux_client = self.kube_client
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-distgit-key"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "9"
        metadata.get_konflux_build_attempts.return_value = 3
        all_arches = metadata.get_arches.return_value = list(KonfluxClient.SUPPORTED_ARCHES.keys())
        build_repo = MockBuildRepo.return_value
        build_repo.local_dir = self.base_dir.joinpath(metadata.distgit_key)
        mock_konflux_client.start_pipeline_run_for_image_build = AsyncMock()
        mock_konflux_client.resource_url = MagicMock(return_value="https://example.com/pipeline")
        mock_pipelinerun_info = MagicMock()
        mock_pipelinerun_info.name = "test-pipelinerun-name"
        mock_pipelinerun_info.to_dict.return_value = {"metadata": {"name": "test-pipelinerun-name"}}
        mock_start_build.return_value = (
            mock_pipelinerun_info,
            "https://example.com/pipeline",
        )
        mock_pipelinerun = {
            "metadata": {"name": "test-pipelinerun-name"},
            "status": {
                "conditions": [{"type": "Succeeded", "status": "True"}],
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/staging:fbc"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:abc123"},
                ],
            },
        }
        mock_konflux_client.wait_for_pipelinerun.return_value = PipelineRunInfo(mock_pipelinerun, {})

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {
            "__doozer_version": "1.0.0",
            "__doozer_release": "1",
            "__doozer_bundle_nvrs": "foo-bundle-1.0.0-1",
        }
        mock_dfp.labels = {
            'com.redhat.art.name': 'test-distgit-key-fbc',
            'com.redhat.art.nvr': 'test-distgit-key-fbc-1.0.0-1',
        }

        with patch.object(self.builder, "_promote_image", new_callable=AsyncMock):
            await self.builder.build(metadata)
        MockBuildRepo.assert_called_once_with(
            url=self.fbc_repo,
            branch="art-test-group-ocp-4.9-assembly-test-assembly-fbc-test-distgit-key",
            local_dir=self.base_dir.joinpath(metadata.distgit_key),
            logger=ANY,
            verify_remote=False,
        )
        build_repo.ensure_source.assert_called_once_with(strict=True)
        MockDockerfileParser.assert_called_once_with(
            str(self.base_dir.joinpath(metadata.distgit_key, "catalog.Dockerfile"))
        )
        mock_update_konflux_db.assert_has_awaits(
            [
                call(
                    metadata,
                    build_repo,
                    mock_start_build.return_value[0],
                    KonfluxBuildOutcome.PENDING,
                    all_arches,
                    logger=ANY,
                ),
                call(
                    metadata,
                    build_repo,
                    mock_konflux_client.wait_for_pipelinerun.return_value,
                    KonfluxBuildOutcome.SUCCESS,
                    all_arches,
                    logger=ANY,
                    ec_pipeline_url='',
                    published_pullspec=f'{self.builder.image_repo}@sha256:abc123',
                ),
            ]
        )
        mock_konflux_client.wait_for_pipelinerun.assert_called_once_with(
            "test-pipelinerun-name", namespace="test-namespace"
        )
        self.builder._record_logger.add_record.assert_called_once_with(
            "build_fbc_konflux",
            status=0,
            name='test-distgit-key-fbc',
            message='Success',
            task_id='test-pipelinerun-name',
            task_url='https://example.com/pipeline',
            fbc_nvr='test-distgit-key-fbc-1.0.0-1',
            bundle_nvrs='foo-bundle-1.0.0-1',
        )
        MockBuildRepo.from_local_dir.assert_not_called()

    @patch("doozerlib.backend.konflux_fbc.exectools.cmd_gather_async", new_callable=AsyncMock)
    @patch("pathlib.Path.exists", return_value=True)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcBuilder._update_konflux_db")
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcBuilder._start_build")
    @patch("doozerlib.backend.konflux_fbc.BuildRepo", spec=BuildRepo)
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    async def test_build_with_existing_repo(
        self,
        MockDockerfileParser,
        MockBuildRepo,
        mock_start_build,
        mock_update_konflux_db: AsyncMock,
        mock_exists,
        mock_read_group,
    ):
        mock_konflux_client = self.kube_client
        self.builder.major_minor_override = (4, 13)
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-distgit-key"
        # Mock the runtime and group_config structure
        metadata.runtime = MagicMock()
        metadata.runtime.data_path = "https://example.com/ocp-build-data"
        metadata.runtime.group_config = MagicMock()
        metadata.runtime.group_config.vars = MagicMock()
        metadata.runtime.group_config.vars.MAJOR = "4"
        metadata.runtime.group_config.vars.MINOR = "9"
        metadata.get_konflux_build_attempts.return_value = 3
        metadata.get_arches.return_value = list(KonfluxClient.SUPPORTED_ARCHES.keys())
        all_arches = ["x86_64"]
        mock_read_group.return_value = (0, "- x86_64\n", "")
        build_repo = MockBuildRepo.from_local_dir.return_value
        build_repo.local_dir = self.base_dir.joinpath(metadata.distgit_key)
        mock_konflux_client.start_pipeline_run_for_image_build = AsyncMock()
        mock_konflux_client.resource_url = MagicMock(return_value="https://example.com/pipeline")
        mock_pipelinerun_info = MagicMock()
        mock_pipelinerun_info.name = "test-pipelinerun-name"
        mock_pipelinerun_info.to_dict.return_value = {"metadata": {"name": "test-pipelinerun-name"}}
        mock_start_build.return_value = (
            mock_pipelinerun_info,
            "https://example.com/pipeline",
        )
        mock_pipelinerun = {
            "metadata": {"name": "test-pipelinerun-name"},
            "status": {
                "conditions": [{"type": "Succeeded", "status": "True"}],
                "results": [
                    {"name": "IMAGE_URL", "value": "quay.io/test/staging:fbc"},
                    {"name": "IMAGE_DIGEST", "value": "sha256:abc123"},
                ],
            },
        }
        mock_konflux_client.wait_for_pipelinerun.return_value = PipelineRunInfo(mock_pipelinerun, {})

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {
            "__doozer_version": "1.0.0",
            "__doozer_release": "1",
            "__doozer_bundle_nvrs": "foo-bundle-1.0.0-1",
        }
        mock_dfp.labels = {
            'com.redhat.art.name': 'test-distgit-key-fbc',
            'com.redhat.art.nvr': 'test-distgit-key-fbc-1.0.0-1',
        }

        with patch.object(self.builder, "_promote_image", new_callable=AsyncMock):
            await self.builder.build(metadata)
        mock_read_group.assert_awaited_once_with(
            [
                'doozer',
                '--data-path=https://example.com/ocp-build-data',
                '--group=openshift-4.13',
                'config:read-group',
                'konflux.arches',
                '--yaml',
            ]
        )
        metadata.get_arches.assert_not_called()
        MockBuildRepo.assert_not_called()
        MockDockerfileParser.assert_called_once_with(
            str(self.base_dir.joinpath(metadata.distgit_key, "catalog.Dockerfile"))
        )
        mock_update_konflux_db.assert_has_awaits(
            [
                call(
                    metadata,
                    build_repo,
                    mock_start_build.return_value[0],
                    KonfluxBuildOutcome.PENDING,
                    all_arches,
                    logger=ANY,
                ),
                call(
                    metadata,
                    build_repo,
                    mock_konflux_client.wait_for_pipelinerun.return_value,
                    KonfluxBuildOutcome.SUCCESS,
                    all_arches,
                    logger=ANY,
                    ec_pipeline_url='',
                    published_pullspec=f'{self.builder.image_repo}@sha256:abc123',
                ),
            ]
        )
        mock_konflux_client.wait_for_pipelinerun.assert_called_once_with(
            "test-pipelinerun-name", namespace="test-namespace"
        )
        self.builder._record_logger.add_record.assert_called_once_with(
            "build_fbc_konflux",
            status=0,
            name='test-distgit-key-fbc',
            message='Success',
            task_id='test-pipelinerun-name',
            task_url='https://example.com/pipeline',
            fbc_nvr='test-distgit-key-fbc-1.0.0-1',
            bundle_nvrs='foo-bundle-1.0.0-1',
        )
        MockBuildRepo.from_local_dir.assert_awaited_once_with(self.base_dir.joinpath(metadata.distgit_key), ANY)

    @patch("pathlib.Path.exists", return_value=True)
    @patch("doozerlib.backend.konflux_fbc.KonfluxFbcBuilder._start_build")
    @patch("doozerlib.backend.konflux_fbc.BuildRepo", spec=BuildRepo)
    @patch("doozerlib.backend.konflux_fbc.DockerfileParser")
    @patch("doozerlib.backend.konflux_fbc.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_build_stops_before_pipelinerun_when_target_arch_lookup_fails(
        self, mock_read_group, MockDockerfileParser, MockBuildRepo, mock_start_build, mock_exists
    ):
        self.builder.major_minor_override = (4, 13)
        metadata = MagicMock(spec=ImageMetadata)
        metadata.distgit_key = "test-distgit-key"
        metadata.runtime = MagicMock()
        metadata.runtime.data_path = "https://example.com/ocp-build-data"
        metadata.get_konflux_build_attempts.return_value = 3

        mock_dfp = MockDockerfileParser.return_value
        mock_dfp.envs = {"__doozer_version": "1.0.0", "__doozer_release": "1"}
        mock_dfp.labels = {
            'com.redhat.art.name': 'test-distgit-key-fbc',
            'com.redhat.art.nvr': 'test-distgit-key-fbc-1.0.0-1',
        }
        mock_read_group.side_effect = ChildProcessError("config lookup failed")

        with self.assertRaisesRegex(RuntimeError, "Failed to read konflux.arches from group openshift-4.13"):
            await self.builder.build(metadata)

        MockBuildRepo.from_local_dir.assert_awaited_once()
        mock_start_build.assert_not_awaited()
        metadata.get_arches.assert_not_called()
        self.builder._record_logger.add_record.assert_called_once()
        self.assertEqual(self.builder._record_logger.add_record.call_args.kwargs['status'], -1)
        self.assertIn(
            "Failed to read konflux.arches from group openshift-4.13",
            self.builder._record_logger.add_record.call_args.kwargs['message'],
        )

    def test_extract_git_commits_from_nvrs(self):
        """Test extraction of git commits from bundle NVRs"""
        # Test single NVR with git commit
        bundle_nvrs = "cluster-nfd-operator-metadata-container-v4.12.0.202509242028.p2.gd5498aa.assembly.stream.el8-1"
        result = self.builder._extract_git_commits_from_nvrs(bundle_nvrs)
        self.assertEqual(result, ["gd5498aa"])

        # Test multiple NVRs with different git commits
        bundle_nvrs = "operator1-v4.12.0.202509242028.p2.gd5498aa.assembly.stream.el8-1,operator2-v4.12.0.202509242028.p2.gf1234b.assembly.stream.el8-1"
        result = self.builder._extract_git_commits_from_nvrs(bundle_nvrs)
        self.assertEqual(result, ["gd5498aa", "gf1234b"])

        # Test multiple NVRs with duplicate git commits (should deduplicate)
        bundle_nvrs = "operator1-v4.12.0.202509242028.p2.gd5498aa.assembly.stream.el8-1,operator2-v4.12.0.202509242028.p2.gd5498aa.assembly.stream.el8-1"
        result = self.builder._extract_git_commits_from_nvrs(bundle_nvrs)
        self.assertEqual(result, ["gd5498aa"])

        # Test NVR without git commit
        bundle_nvrs = "operator-without-commit-v4.12.0.202509242028.p2.assembly.stream.el8-1"
        result = self.builder._extract_git_commits_from_nvrs(bundle_nvrs)
        self.assertEqual(result, [])

        # Test empty string
        result = self.builder._extract_git_commits_from_nvrs("")
        self.assertEqual(result, [])

        # Test None
        result = self.builder._extract_git_commits_from_nvrs(None)
        self.assertEqual(result, [])

        # Test mixed case - some with commits, some without
        bundle_nvrs = "operator1-v4.12.0.202509242028.p2.gd5498aa.assembly.stream.el8-1,operator2-without-commit-v4.12.0.202509242028.p2.assembly.stream.el8-1,operator3-v4.12.0.202509242028.p2.gf1234b.assembly.stream.el8-1"
        result = self.builder._extract_git_commits_from_nvrs(bundle_nvrs)
        self.assertEqual(result, ["gd5498aa", "gf1234b"])

        # Test with spaces around commas
        bundle_nvrs = "operator1-v4.12.0.202509242028.p2.gd5498aa.assembly.stream.el8-1, operator2-v4.12.0.202509242028.p2.gf1234b.assembly.stream.el8-1"
        result = self.builder._extract_git_commits_from_nvrs(bundle_nvrs)
        self.assertEqual(result, ["gd5498aa", "gf1234b"])

    def test_promotion_tags_include_bundle_commits_and_operator_nvr(self):
        self.builder.major_minor_override = (4, 12)
        metadata = MagicMock()
        metadata.runtime.assembly = "stream"
        metadata.runtime.group = "oadp-1.5"
        metadata.config.delivery.delivery_repo_names = ["openshift4/oadp-operator"]
        tags = self.builder._get_additional_tags(
            metadata,
            operator_nvr="oadp-operator-1-1",
            bundle_nvrs="bundle-v1.gd5498aa.assembly.stream-1,bundle-v1.gf1234b.assembly.stream-1",
        )
        self.assertEqual(
            tags,
            [
                "test-group__v4.12__oadp-operator",
                "test-group__v4.12__oadp-operator__gd5498aa",
                "test-group__v4.12__oadp-operator__gf1234b",
                "v4.12__operator_nvr__oadp-operator-1-1",
            ],
        )
        self.assertEqual(
            self.builder._get_additional_tags(metadata),
            ["test-group__v4.12__oadp-operator"],
        )

    def test_ocp_promotion_tags_deduplicate_operator_nvr(self):
        metadata = MagicMock()
        metadata.runtime.assembly = "stream"
        metadata.runtime.group = "openshift-4.15"
        metadata.config.delivery.delivery_repo_names = ["openshift4/operator", "openshift4/operator-bundle"]
        self.assertEqual(
            self.builder._get_additional_tags(metadata, operator_nvr="operator-1-1"),
            [
                "ocp__4.15__operator",
                "operator_nvr__operator-1-1",
                "ocp__4.15__operator-bundle",
            ],
        )


class TestKonfluxFbcBuildConforma(unittest.IsolatedAsyncioTestCase):
    async def test_stores_its_logs_with_final_record_for_success_and_failure(self):
        captured = PipelineRunInfo({'metadata': {'name': 'fbc-ec-run'}}, {})
        for failed in (False, True):
            with self.subTest(failed=failed):
                self.client.verify_enterprise_contract.return_value = ECVerificationResult(
                    'https://example.com/ec', failed, pipeline_runs=[captured]
                )
                with patch('doozerlib.backend.konflux_fbc.record_its_taskruns', new_callable=AsyncMock) as store:
                    if failed:
                        with self.assertRaises(KonfluxFbcBuildError):
                            await self.builder.build(self.metadata)
                    else:
                        await self.builder.build(self.metadata)
                final_record = self.db.add_build.call_args.args[0]
                self.assertEqual(store.await_args.args[:2], ([captured], final_record))
                self.assertEqual(
                    final_record.outcome, KonfluxBuildOutcome.ITS_ERROR if failed else KonfluxBuildOutcome.SUCCESS
                )

    async def test_private_fbc_verifies_with_its_private_application_and_component(self):
        from artcommonlib.constants import KONFLUX_PRIVATE_FBC_REPO

        self.builder.image_repo = KONFLUX_PRIVATE_FBC_REPO
        await self.builder.build(self.metadata)
        verification = self.client.verify_enterprise_contract.await_args.kwargs
        self.assertEqual(verification['application_name'], 'private-fbc-acm-2-17')
        self.assertEqual(verification['component_name'], 'private-fbc-acm-2-17-test-operator')
        self.assertEqual(
            self.builder._start_build.await_args.kwargs['output_image'],
            f'{KONFLUX_PRIVATE_FBC_REPO}:test-operator-fbc-2.17-1',
        )

    def setUp(self):
        self.client = AsyncMock(spec=KonfluxClient)
        self.enterContext(
            patch('doozerlib.backend.konflux_fbc.KonfluxClient.from_kubeconfig', return_value=self.client)
        )
        self.db = MagicMock(record_cls=KonfluxFbcBuildRecord)
        self.record_logger = MagicMock()
        self.builder = KonfluxFbcBuilder(
            base_dir=Path('/tmp/fbc-conforma'),
            group='acm-2.17',
            assembly='stream',
            product='rhacm2',
            db=self.db,
            fbc_repo='https://example.com/fbc.git',
            konflux_namespace='art-acm-tenant',
            record_logger=self.record_logger,
        )
        self.metadata = MagicMock(spec=ImageMetadata)
        self.metadata.distgit_key = 'test-operator'
        self.metadata.build_status = False
        self.metadata.runtime = MagicMock(group='acm-2.17', assembly='stream', variant=BuildVariant.ACM)
        self.metadata.get_konflux_build_attempts.return_value = 3
        self.metadata.get_arches.return_value = ['x86_64']
        self.metadata.config = MagicMock()
        self.metadata.config.delivery.delivery_repo_names = ['acm/operator']
        self.repo = MagicMock(
            spec=BuildRepo,
            https_url='https://example.com/fbc.git',
            commit_hash='a' * 40,
            local_dir=Path('/tmp/fbc-conforma/test-operator'),
        )
        self.enterContext(patch('pathlib.Path.exists', return_value=True))
        self.enterContext(
            patch('doozerlib.backend.konflux_fbc.BuildRepo.from_local_dir', new=AsyncMock(return_value=self.repo))
        )
        dockerfile = self.enterContext(patch('doozerlib.backend.konflux_fbc.DockerfileParser')).return_value
        dockerfile.envs = {
            '__doozer_version': '2.17',
            '__doozer_release': '1',
            '__doozer_bundle_nvrs': 'test-bundle-2.17-1',
        }
        dockerfile.labels = {
            'com.redhat.art.name': 'test-operator-fbc',
            'com.redhat.art.nvr': 'test-operator-fbc-2.17-1',
        }
        self.data = {
            'metadata': {
                'name': 'test-fbc-build',
                'namespace': 'art-acm-tenant',
                'labels': {
                    'appstudio.openshift.io/application': 'fbc-acm-2-17',
                    'appstudio.openshift.io/component': 'fbc-acm-2-17-test-operator',
                },
            },
            'status': {
                'conditions': [{'type': 'Succeeded', 'status': 'True'}],
                'startTime': '2026-12-02T12:00:00Z',
                'completionTime': '2026-12-02T12:10:00Z',
                'results': [
                    {'name': 'IMAGE_URL', 'value': 'registry.example.com:5000/fbc:2.17-1'},
                    {'name': 'IMAGE_DIGEST', 'value': 'sha256:abc123'},
                ],
            },
        }
        self.plr = PipelineRunInfo(self.data, {})
        self.builder._start_build = AsyncMock(return_value=(self.plr, 'https://example.com/build'))
        self.promote = self.enterContext(patch.object(self.builder, '_promote_image', new_callable=AsyncMock))
        self.client.wait_for_pipelinerun.return_value = self.plr
        self.client.verify_enterprise_contract.return_value = ECVerificationResult('https://example.com/ec', False)
        self.report = MagicMock()
        for method in ('set_status', 'configure_checks', 'observe', 'failed', 'finish_checks'):
            setattr(self.report, method, AsyncMock())
        self.report.check_callback.return_value = AsyncMock()
        reporter = self.enterContext(patch('doozerlib.backend.konflux_fbc.get_reporter')).return_value
        reporter.component.return_value = self.report

    async def test_build_verifies_with_configured_fbc_policy_for_test_and_stream(self):
        async def verify_after_build(**kwargs):
            self.assertEqual(self.db.add_build.call_args.args[0].outcome, KonfluxBuildOutcome.PENDING)
            self.assertFalse(self.metadata.build_status)
            self.promote.assert_not_awaited()
            return ECVerificationResult('https://example.com/ec', False)

        self.client.verify_enterprise_contract.side_effect = verify_after_build
        for assembly in ('test', 'stream'):
            for product, group, namespace, suffix in (
                ('ocp', 'openshift-4.22', 'ocp-art-tenant', 'fbc-ocp-art-stage'),
                ('rhacm2', 'acm-2.17', 'art-acm-tenant', 'fbc-art-acm-stage'),
                ('oadp', 'oadp-1.5', 'art-oadp-tenant', 'fbc-art-oadp-stage'),
                ('mta', 'mta-8.3', 'art-mta-tenant', 'fbc-art-mta-stage'),
            ):
                with self.subTest(assembly=assembly, product=product):
                    self.builder.assembly = assembly
                    self.builder.product = product
                    self.builder.group = group
                    self.builder.konflux_namespace = namespace
                    self.metadata.build_status = False
                    self.client.verify_enterprise_contract.reset_mock()
                    self.promote.reset_mock()
                    self.db.add_build.reset_mock()
                    await self.builder.build(self.metadata)

                    application_name = f'fbc-{group}'.replace('.', '-')
                    component_name = f'{application_name}-test-operator'
                    if component_name.startswith('fbc-openshift-'):
                        component_name = component_name.replace('fbc-openshift-', 'fbc-ose-', 1)
                    self.client.verify_enterprise_contract.assert_awaited_once_with(
                        namespace=namespace,
                        application_name=application_name,
                        component_name=component_name,
                        image_pullspec='registry.example.com:5000/fbc@sha256:abc123',
                        source_url=self.repo.https_url,
                        commit_sha=self.repo.commit_hash,
                        ec_policy=f'rhtap-releng-tenant/{suffix}',
                        logger=ANY,
                        on_check_update=self.report.check_callback.return_value,
                    )
                    records = [args.args[0] for args in self.db.add_build.call_args_list]
                    self.assertEqual(
                        [record.outcome for record in records],
                        [
                            KonfluxBuildOutcome.PENDING,
                            KonfluxBuildOutcome.SUCCESS,
                        ],
                    )
                    self.assertEqual(records[-1].ec_pipeline_url, 'https://example.com/ec')
                    self.assertEqual(records[-1].image_pullspec, f'{self.builder.image_repo}@sha256:abc123')
                    self.assertEqual(records[-1].image_tag, 'test-operator-fbc-2.17-1')
                    self.assertEqual(self.record_logger.add_record.call_args.kwargs['status'], 0)
        self.report.check_callback.assert_any_call('conforma')
        self.report.check_callback.assert_any_call('release')
        self.report.configure_checks.assert_awaited_with(
            [
                {'kind': 'conforma', 'name': 'Conforma', 'blocking': True},
                {'kind': 'release', 'name': 'Publish FBC', 'blocking': True},
            ]
        )

    async def test_success_promotes_only_after_conforma_and_before_success_record(self):
        from artcommonlib.constants import KONFLUX_DEFAULT_FBC_REPO, KONFLUX_DEFAULT_IMAGE_REPO

        self.builder.group = self.metadata.runtime.group = 'openshift-4.22'
        self.builder.product = 'ocp'

        async def promote(source, tags):
            self.client.verify_enterprise_contract.assert_awaited_once()
            self.assertEqual(self.db.add_build.call_args.args[0].outcome, KonfluxBuildOutcome.PENDING)
            self.assertFalse(self.metadata.build_status)
            self.assertEqual(source, 'registry.example.com:5000/fbc@sha256:abc123')
            self.assertEqual(
                tags,
                [
                    'test-operator-fbc-2.17-1',
                    'ocp__4.22__operator',
                    'operator_nvr__operator-2.17-1',
                ],
            )

        self.promote.side_effect = promote
        await self.builder.build(self.metadata, operator_nvr='operator-2.17-1')
        self.assertEqual(
            self.builder._start_build.await_args.kwargs['output_image'],
            f'{KONFLUX_DEFAULT_IMAGE_REPO}:test-operator-fbc-2.17-1',
        )
        self.promote.assert_awaited_once()
        self.assertTrue(self.metadata.build_status)
        self.assertEqual(
            self.db.add_build.call_args.args[0].image_pullspec, f'{KONFLUX_DEFAULT_FBC_REPO}@sha256:abc123'
        )
        self.assertEqual(self.data['status']['results'][0]['value'], 'registry.example.com:5000/fbc:2.17-1')

    async def test_promotion_failure_is_recorded_without_rebuilding(self):
        self.promote.side_effect = ChildProcessError('registry denied the copy')
        with self.assertRaisesRegex(KonfluxFbcBuildError, 'release_error.*registry denied the copy'):
            await self.builder.build(self.metadata)
        self.builder._start_build.assert_awaited_once()
        self.assertFalse(self.metadata.build_status)
        record = self.db.add_build.call_args.args[0]
        self.assertEqual(record.outcome, KonfluxBuildOutcome.RELEASE_ERROR)
        self.assertEqual(record.image_pullspec, 'registry.example.com:5000/fbc@sha256:abc123')
        self.assertEqual(self.record_logger.add_record.call_args.kwargs['status'], -1)

    async def test_verification_exception_never_promotes(self):
        self.client.verify_enterprise_contract.side_effect = RuntimeError('verification unavailable')
        with self.assertRaisesRegex(RuntimeError, 'verification unavailable'):
            await self.builder.build(self.metadata)
        self.promote.assert_not_awaited()
        self.assertFalse(self.metadata.build_status)

    async def test_private_build_does_not_publish_nvr_before_verification(self):
        from artcommonlib.constants import KONFLUX_PRIVATE_FBC_REPO

        self.builder.image_repo = KONFLUX_PRIVATE_FBC_REPO
        self.client.verify_enterprise_contract.return_value = ECVerificationResult('https://example.com/ec', True)
        with self.assertRaises(KonfluxFbcBuildError):
            await self.builder.build(self.metadata)
        output = self.builder._start_build.await_args.kwargs['output_image']
        self.assertTrue(output.startswith(f'{KONFLUX_PRIVATE_FBC_REPO}:unverified-'))
        self.assertNotIn('test-operator-fbc-2.17-1', output)
        self.promote.assert_not_awaited()

    async def test_conforma_failure_preserves_image_and_does_not_rebuild(self):
        for url in ('https://example.com/ec', ''):
            with self.subTest(url=url):
                self.client.verify_enterprise_contract.reset_mock()
                self.client.verify_enterprise_contract.return_value = ECVerificationResult(url, True)
                self.builder._start_build.reset_mock()
                with self.assertRaisesRegex(KonfluxFbcBuildError, 'its_error'):
                    await self.builder.build(self.metadata)

                self.builder._start_build.assert_awaited_once()
                self.client.verify_enterprise_contract.assert_awaited_once()
                record = self.db.add_build.call_args.args[0]
                self.assertEqual(record.outcome, KonfluxBuildOutcome.ITS_ERROR)
                self.assertEqual(record.ec_pipeline_url, url)
                self.assertEqual(record.image_pullspec, 'registry.example.com:5000/fbc@sha256:abc123')
                self.assertFalse(self.metadata.build_status)
                self.promote.assert_not_awaited()
                log = self.record_logger.add_record.call_args.kwargs
                self.assertEqual(log['status'], -1)
                self.assertEqual(log['outcome'], 'its_error')
                self.assertEqual(log['ec_pipeline_url'], url)

    async def test_no_fbc_policy_skips_verification(self):
        for product in ('oc-mirror', 'unknown-product'):
            with self.subTest(product=product):
                self.builder.product = product
                await self.builder.build(self.metadata)
                self.client.verify_enterprise_contract.assert_not_awaited()
                self.report.configure_checks.assert_awaited_with(
                    [{'kind': 'release', 'name': 'Publish FBC', 'blocking': True}]
                )
                self.assertEqual(self.db.add_build.call_args.args[0].outcome, KonfluxBuildOutcome.SUCCESS)

    async def test_failed_build_skips_conforma_and_retries_build(self):
        self.data['status']['conditions'][0]['status'] = 'False'
        with self.assertRaises(KonfluxFbcBuildError):
            await self.builder.build(self.metadata)
        self.assertEqual(self.builder._start_build.await_count, 3)
        self.client.verify_enterprise_contract.assert_not_awaited()
        self.assertEqual(self.db.add_build.call_args.args[0].outcome, KonfluxBuildOutcome.BUILD_ERROR)

    async def test_dry_run_does_not_verify_or_write_to_bigquery(self):
        self.builder.dry_run = True
        self.data['status']['results'] = []
        await self.builder.build(self.metadata)
        self.client.verify_enterprise_contract.assert_not_awaited()
        self.db.add_build.assert_not_called()
        self.promote.assert_not_awaited()

    async def test_missing_image_results_does_not_report_success(self):
        for name in ('IMAGE_URL', 'IMAGE_DIGEST'):
            with self.subTest(missing=name):
                original = self.data['status']['results']
                self.data['status']['results'] = [r for r in original if r['name'] != name]
                with self.assertRaisesRegex(ValueError, 'no image URL or digest for Conforma'):
                    await self.builder.build(self.metadata)
                self.client.verify_enterprise_contract.assert_not_awaited()
                self.assertFalse(self.metadata.build_status)
                self.assertEqual(self.record_logger.add_record.call_args.kwargs['status'], -1)
                self.data['status']['results'] = original


class TestKonfluxFbcPromotion(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch('doozerlib.backend.konflux_fbc.KonfluxClient.from_kubeconfig'))
        self.builder = KonfluxFbcBuilder(
            base_dir=Path('/tmp/fbc-promotion'),
            group='openshift-4.22',
            assembly='stream',
            product='ocp',
            db=None,
            fbc_repo='https://example.com/fbc.git',
            konflux_namespace='ocp-art-tenant',
        )
        self.copy = self.enterContext(
            patch('doozerlib.backend.konflux_fbc.exectools.cmd_assert_async', new_callable=AsyncMock)
        )
        self.sync = self.enterContext(
            patch('doozerlib.backend.konflux_fbc.artlib_util.sync_to_quay', new_callable=AsyncMock)
        )
        self.source = 'quay.io/test/art-images@sha256:' + 'a' * 64
        self.auth_file = Path(self.enterContext(TemporaryDirectory())) / 'auth.json'
        self.auth_file.write_text(
            json.dumps(
                {
                    'auths': {
                        self.source.split('@', 1)[0]: {'auth': 'source-credential'},
                        self.builder.image_repo: {'auth': 'test-credential'},
                    }
                }
            )
        )
        self.enterContext(patch.dict('os.environ', {'QUAY_AUTH_FILE': str(self.auth_file)}))
        self.auth = self.enterContext(patch('doozerlib.backend.konflux_fbc.RegistryConfig'))
        self.mock_config_dir = Path(self.enterContext(TemporaryDirectory()))
        (self.mock_config_dir / 'config.json').write_text(
            json.dumps(
                {
                    'auths': {
                        self.source.split('@', 1)[0]: {'auth': 'source-credential'},
                        self.builder.image_repo: {'auth': 'destination-credential'},
                    }
                }
            )
        )
        self.auth.return_value.__enter__.return_value = str(self.mock_config_dir)

    async def test_copies_artifacts_before_applying_consumer_tags(self):
        async def publish(*args, **kwargs):
            self.assertEqual(self.copy.await_count, 2)

        self.sync.side_effect = publish
        await self.builder._promote_image(self.source, ['fbc-1-1', 'consumer', 'consumer'])
        destination = self.builder.image_repo
        self.assertEqual(
            self.copy.await_args_list[0].args[0],
            [
                'oras',
                'copy',
                '--recursive',
                self.source,
                f'{destination}:sha256-' + 'a' * 64,
                '--from-registry-config',
                str(self.mock_config_dir),
                '--to-registry-config',
                str(self.mock_config_dir),
            ],
        )
        self.assertEqual(
            self.copy.await_args_list[1].args[0],
            [
                'cosign',
                'copy',
                '--force',
                '--only=sig,att,sbom',
                self.source,
                f'{destination}@sha256:' + 'a' * 64,
            ],
        )
        self.assertEqual(self.copy.await_args_list[1].kwargs['env']['DOCKER_CONFIG'], str(self.mock_config_dir))
        self.assertEqual(
            self.auth.call_args_list,
            [
                call(
                    source_files=[str(self.auth_file)], registries=[self.source.split('@', 1)[0]], collapse_to_host=True
                ),
                call(source_files=[str(self.auth_file)], registries=[destination], collapse_to_host=True),
                call(
                    source_files=[str(self.auth_file)],
                    registries=[self.source.split('@', 1)[0], destination],
                    output_dir=True,
                ),
            ],
        )
        self.sync.assert_awaited_once_with(self.source, destination, tags=['fbc-1-1', 'consumer'])

    async def test_oras_resolves_separate_source_and_destination_credentials(self):
        source_repo = self.source.split('@', 1)[0]
        destination = self.builder.image_repo
        cases = [
            {
                'quay.io': {'auth': 'generic-credential'},
                'quay.io/test': {'auth': 'parent-credential'},
                source_repo: {'auth': 'source-credential'},
            },
            {
                'quay.io/test': {'auth': 'source-credential'},
                source_repo: {'auth': ''},
                source_repo + '-other': {'auth': 'sibling-credential'},
            },
            {f'https://{source_repo.replace("quay.io", "QUAY.IO")}/': {'auth': 'source-credential'}},
            {'quay.io': {'auth': 'source-credential'}},
        ]
        for source_auths in cases:
            with self.subTest(scopes=list(source_auths)):
                auths = {**source_auths, destination: {'auth': 'destination-credential'}}
                original = json.dumps({'auths': auths})
                self.auth_file.write_text(original)
                self.auth_file.chmod(0o600)
                paths = []

                async def inspect_oras_config(cmd, **kwargs):
                    if cmd[0] != 'oras':
                        return
                    for flag, expected in [
                        ('--from-registry-config', 'source-credential'),
                        ('--to-registry-config', 'destination-credential'),
                    ]:
                        path = Path(cmd[cmd.index(flag) + 1])
                        paths.append(path)
                        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                        config = json.loads(path.read_text())
                        self.assertEqual(config['auths'].get('quay.io', {}).get('auth'), expected)
                        self.assertNotIn('sibling-credential', path.read_text())
                    self.assertNotEqual(paths[0], paths[1])
                    self.assertNotIn(self.auth_file, paths)

                self.copy.side_effect = inspect_oras_config
                with patch('doozerlib.backend.konflux_fbc.RegistryConfig', RegistryConfig):
                    await self.builder._promote_image(self.source, ['consumer'])
                self.assertEqual(len(paths), 2)
                self.assertTrue(all(not path.exists() for path in paths))
                self.assertEqual(self.auth_file.read_text(), original)

    async def test_oras_failure_cleans_temporary_credentials_without_publishing_tags(self):
        self.auth_file.write_text(
            json.dumps(
                {
                    'auths': {
                        self.source.split('@', 1)[0]: {'auth': 'source-credential'},
                        self.builder.image_repo: {'auth': 'destination-credential'},
                    }
                }
            )
        )
        paths = []

        async def fail_oras(cmd, **kwargs):
            self.assertEqual(cmd[0], 'oras')
            for flag in ('--from-registry-config', '--to-registry-config'):
                path = Path(cmd[cmd.index(flag) + 1])
                self.assertNotEqual(path, self.auth_file)
                self.assertTrue(path.is_file())
                paths.append(path)
            raise RuntimeError('artifact copy failed')

        self.copy.side_effect = fail_oras
        with patch('doozerlib.backend.konflux_fbc.RegistryConfig', RegistryConfig):
            with self.assertRaisesRegex(RuntimeError, 'artifact copy failed'):
                await self.builder._promote_image(self.source, ['consumer'])
        self.assertEqual(len(paths), 2)
        self.assertTrue(all(not path.exists() for path in paths))
        self.sync.assert_not_awaited()

    async def test_cosign_uses_both_repository_credentials_on_the_same_host(self):
        source_repo = self.source.split('@', 1)[0]
        destination = self.builder.image_repo
        self.auth_file.write_text(
            json.dumps(
                {
                    'auths': {
                        source_repo: {'auth': 'source-credential'},
                        destination: {'auth': 'destination-credential'},
                    }
                }
            )
        )
        config_paths = []

        async def inspect_cosign_config(cmd, **kwargs):
            if cmd[0] != 'cosign':
                return
            path = Path(kwargs['env']['DOCKER_CONFIG']) / 'config.json'
            config_paths.append(path)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(
                json.loads(path.read_text())['auths'],
                {
                    source_repo: {'auth': 'source-credential'},
                    destination: {'auth': 'destination-credential'},
                },
            )

        self.copy.side_effect = inspect_cosign_config
        with patch('doozerlib.backend.konflux_fbc.RegistryConfig', RegistryConfig):
            await self.builder._promote_image(self.source, ['consumer'])
        self.assertEqual(len(config_paths), 1)
        self.assertFalse(config_paths[0].exists())
        self.sync.assert_awaited_once()

    async def test_cosign_failure_cleans_credentials_without_publishing_tags(self):
        self.auth_file.write_text(
            json.dumps(
                {
                    'auths': {
                        self.source.split('@', 1)[0]: {'auth': 'source-credential'},
                        self.builder.image_repo: {'auth': 'destination-credential'},
                    }
                }
            )
        )
        config_paths = []

        async def fail_cosign(cmd, **kwargs):
            if cmd[0] == 'cosign':
                path = Path(kwargs['env']['DOCKER_CONFIG']) / 'config.json'
                self.assertTrue(path.is_file())
                config_paths.append(path)
                raise RuntimeError('cosign copy failed')

        self.copy.side_effect = fail_cosign
        with patch('doozerlib.backend.konflux_fbc.RegistryConfig', RegistryConfig):
            with self.assertRaisesRegex(RuntimeError, 'cosign copy failed'):
                await self.builder._promote_image(self.source, ['consumer'])
        self.assertEqual(len(config_paths), 1)
        self.assertFalse(config_paths[0].parent.exists())
        self.sync.assert_not_awaited()

    async def test_cosign_retries_clean_credentials_and_publish_only_after_success(self):
        promote = self.builder._promote_image.retry_with(wait=wait_none())
        for failures in (1, 3):
            with self.subTest(failed_attempts=failures):
                self.copy.reset_mock()
                self.sync.reset_mock()
                attempts = []
                cosign_dirs = []

                async def copy_with_transient_failure(cmd, **kwargs):
                    self.sync.assert_not_awaited()
                    if cmd[0] == 'oras':
                        self.assertTrue(all(not path.exists() for paths in attempts for path in paths))
                        self.assertTrue(all(not directory.exists() for directory in cosign_dirs))
                        current_paths = [
                            Path(cmd[cmd.index(flag) + 1])
                            for flag in ('--from-registry-config', '--to-registry-config')
                        ]
                        attempts.append(list(current_paths))
                    else:
                        self.assertEqual(cmd[0], 'cosign')
                        directory = Path(kwargs['env']['DOCKER_CONFIG'])
                        cosign_dirs.append(directory)
                        current_paths = [directory / 'config.json']
                        attempts[-1].extend(current_paths)
                    for path in current_paths:
                        self.assertTrue(path.is_file())
                        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                    if cmd[0] == 'cosign' and len(attempts) <= failures:
                        raise ChildProcessError('temporary registry failure')

                self.copy.side_effect = copy_with_transient_failure
                with patch('doozerlib.backend.konflux_fbc.RegistryConfig', RegistryConfig):
                    if failures == 3:
                        with self.assertRaisesRegex(ChildProcessError, 'temporary registry failure'):
                            await promote(self.builder, self.source, ['consumer'])
                        self.sync.assert_not_awaited()
                    else:
                        await promote(self.builder, self.source, ['consumer'])
                        self.sync.assert_awaited_once_with(self.source, self.builder.image_repo, tags=['consumer'])
                expected_attempts = 3 if failures == 3 else 2
                self.assertEqual(len(attempts), expected_attempts)
                self.assertEqual(
                    [invocation.args[0][0] for invocation in self.copy.await_args_list],
                    ['oras', 'cosign'] * expected_attempts,
                )
                paths = [path for attempt in attempts for path in attempt]
                self.assertEqual(len(paths), len(set(paths)))
                self.assertTrue(all(not path.exists() for path in paths))
                self.assertTrue(all(not directory.exists() for directory in cosign_dirs))

    async def test_cancellation_cleans_credentials_without_publishing_tags(self):
        for cancelled_command in ('oras', 'cosign'):
            with self.subTest(cancelled_command=cancelled_command):
                self.copy.reset_mock()
                self.sync.reset_mock()
                paths = []
                cosign_dirs = []

                async def cancel_copy(cmd, **kwargs):
                    if cmd[0] == 'oras':
                        current_paths = [
                            Path(cmd[cmd.index(flag) + 1])
                            for flag in ('--from-registry-config', '--to-registry-config')
                        ]
                    else:
                        directory = Path(kwargs['env']['DOCKER_CONFIG'])
                        cosign_dirs.append(directory)
                        current_paths = [directory / 'config.json']
                    for path in current_paths:
                        self.assertTrue(path.is_file())
                        paths.append(path)
                    if cmd[0] == cancelled_command:
                        raise asyncio.CancelledError()

                self.copy.side_effect = cancel_copy
                with patch('doozerlib.backend.konflux_fbc.RegistryConfig', RegistryConfig):
                    with self.assertRaises(asyncio.CancelledError):
                        await self.builder._promote_image(self.source, ['consumer'])
                self.assertEqual(self.copy.await_count, 1 if cancelled_command == 'oras' else 2)
                self.assertTrue(all(not path.exists() for path in paths))
                self.assertTrue(all(not directory.exists() for directory in cosign_dirs))
                self.sync.assert_not_awaited()

    async def test_shared_host_or_namespace_credential_covers_both_repositories(self):
        source_repo = 'quay.io/shared/art-images'
        destination = 'quay.io/shared/art-fbc'
        source = source_repo + '@sha256:' + 'a' * 64
        self.builder.image_repo = destination
        for scope in ('quay.io', 'quay.io/shared'):
            with self.subTest(scope=scope):
                self.copy.reset_mock()
                self.sync.reset_mock()
                original = json.dumps({'auths': {scope: {'auth': 'shared-credential'}}})
                self.auth_file.write_text(original)
                paths = []
                observed_commands = []

                async def inspect_shared_credentials(cmd, **kwargs):
                    observed_commands.append(cmd[0])
                    if cmd[0] == 'oras':
                        current_paths = [
                            Path(cmd[cmd.index(flag) + 1])
                            for flag in ('--from-registry-config', '--to-registry-config')
                        ]
                        self.assertNotEqual(current_paths[0], current_paths[1])
                        for path in current_paths:
                            auths = json.loads(path.read_text())['auths']
                            self.assertEqual(auths['quay.io'], {'auth': 'shared-credential'})
                    else:
                        current_paths = [Path(kwargs['env']['DOCKER_CONFIG']) / 'config.json']
                        self.assertEqual(
                            json.loads(current_paths[0].read_text())['auths'],
                            {
                                source_repo: {'auth': 'shared-credential'},
                                destination: {'auth': 'shared-credential'},
                            },
                        )
                    paths.extend(current_paths)

                self.copy.side_effect = inspect_shared_credentials
                with patch('doozerlib.backend.konflux_fbc.RegistryConfig', RegistryConfig):
                    await self.builder._promote_image(source, ['consumer'])
                self.assertEqual(observed_commands, ['oras', 'cosign'])
                self.assertTrue(all(not path.exists() for path in paths))
                self.assertEqual(self.auth_file.read_text(), original)
                self.sync.assert_awaited_once_with(source, destination, tags=['consumer'])

    async def test_cosign_auth_resolves_the_longest_matching_scope(self):
        destination = self.builder.image_repo
        host = destination.split('/')[0]
        namespace = destination.rsplit('/', 1)[0]
        parent = namespace.rsplit('/', 1)[0]
        cases = [
            ({host: {'auth': 'host-credential'}}, 'host-credential'),
            ({parent: {'auth': 'parent-credential'}}, 'parent-credential'),
            ({namespace: {'auth': 'namespace-credential'}}, 'namespace-credential'),
            ({destination: {'auth': 'repository-credential'}}, 'repository-credential'),
            (
                {
                    host: {'auth': 'host-credential'},
                    namespace: {'auth': 'namespace-credential'},
                    parent: {'auth': 'parent-credential'},
                    destination: {'auth': 'repository-credential'},
                },
                'repository-credential',
            ),
            (
                {
                    namespace: {'auth': 'namespace-credential'},
                    host: {'auth': 'host-credential'},
                    destination + '-other': {'auth': 'sibling-credential'},
                },
                'namespace-credential',
            ),
            ({f'https://{namespace}/': {'auth': 'namespace-credential'}}, 'namespace-credential'),
            ({f'https://{host.upper()}/': {'auth': 'host-credential'}}, 'host-credential'),
            ({namespace: {'auth': 'namespace-credential'}, destination: {'auth': ''}}, 'namespace-credential'),
        ]
        for auths, expected in cases:
            with self.subTest(scopes=list(auths)):
                self.auth_file.write_text(
                    json.dumps({'auths': {self.source.split('@', 1)[0]: {'auth': 'source-credential'}, **auths}})
                )
                configs = []

                async def capture_cosign_config(cmd, **kwargs):
                    if cmd[0] == 'cosign':
                        config = Path(kwargs['env']['DOCKER_CONFIG']) / 'config.json'
                        configs.append(json.loads(config.read_text()))

                self.copy.side_effect = capture_cosign_config
                with patch('doozerlib.backend.konflux_fbc.RegistryConfig', RegistryConfig):
                    await self.builder._promote_image(self.source, ['consumer'])
                self.assertEqual(len(configs), 1)
                self.assertEqual(configs[0]['auths'][destination]['auth'], expected)
                self.assertEqual(configs[0]['auths'][self.source.split('@', 1)[0]]['auth'], 'source-credential')

    async def test_nonmatching_auth_does_not_publish_consumer_tags(self):
        self.auth_file.write_text(
            json.dumps(
                {
                    'auths': {
                        self.builder.image_repo + '-other': {'auth': 'sibling-credential'},
                    }
                }
            )
        )
        with patch('doozerlib.backend.konflux_fbc.RegistryConfig', RegistryConfig):
            with self.assertRaisesRegex(ValueError, 'not found in any source file'):
                await self.builder._promote_image(self.source, ['consumer'])
        self.sync.assert_not_awaited()

    async def test_artifact_copy_failure_does_not_publish_consumer_tags(self):
        self.copy.side_effect = RuntimeError('artifact copy failed')
        with self.assertRaisesRegex(RuntimeError, 'artifact copy failed'):
            await self.builder._promote_image(self.source, ['consumer'])
        self.sync.assert_not_awaited()

    async def test_private_same_repository_promotion_only_applies_verified_tags(self):
        from artcommonlib.constants import KONFLUX_PRIVATE_FBC_REPO

        self.builder.image_repo = KONFLUX_PRIVATE_FBC_REPO
        source = f'{KONFLUX_PRIVATE_FBC_REPO}@sha256:' + 'a' * 64
        await self.builder._promote_image(source, ['fbc-1-1', 'consumer'])
        self.copy.assert_not_awaited()
        self.sync.assert_awaited_once_with(source, KONFLUX_PRIVATE_FBC_REPO, tags=['fbc-1-1', 'consumer'])


class TestKonfluxFbcFragmentMerger(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.working_dir = Path("/tmp/konflux_fbc_fragment_merger")
        self.group = "test-group"
        self.assembly = "test-assembly"
        self.db = MagicMock()
        self.fbc_repo = "https://example.com/fbc-repo.git"
        self.konflux_namespace = "test-namespace"
        self.konflux_kubeconfig = "/path/to/kube/config"
        self.konflux_context = None
        self.image_repo = "quay.io/test-repo"
        self.skip_checks = False
        self.pipelinerun_template_url = "https://example.com/template.yaml"
        self.dry_run = False
        self.record_logger = MagicMock()
        self.logger = MagicMock()

        with patch("doozerlib.backend.konflux_fbc.KonfluxClient", spec=KonfluxClient) as MockKonfluxClient:
            self.kube_client = MockKonfluxClient.from_kubeconfig.return_value = AsyncMock(spec=KonfluxClient)
            self.merger = KonfluxFbcFragmentMerger(
                working_dir=self.working_dir,
                group=self.group,
                group_config=MagicMock(),
                fbc_git_repo=self.fbc_repo,
                konflux_namespace=self.konflux_namespace,
                konflux_kubeconfig=self.konflux_kubeconfig,
                konflux_context=self.konflux_context,
                skip_checks=self.skip_checks,
                plr_template=self.pipelinerun_template_url,
                dry_run=self.dry_run,
                logger=self.logger,
            )

    async def test_start_build_priority(self):
        build_repo = MagicMock(https_url="https://example.com/fbc.git", branch="test-branch", commit_hash="deadbeef")
        self.merger.group_config = {"arches": ["x86_64"]}
        self.kube_client.get_component.return_value = None
        self.assertEqual(self.merger.build_priority, "7")
        for priority in ("7", "2", "1"):
            with self.subTest(priority=priority):
                self.merger.build_priority = priority
                await self.merger._start_build(build_repo, "quay.io/example/fbc:test")
                params = self.kube_client.start_pipeline_run_for_image_build.await_args.kwargs["build_params"]
                self.assertEqual(params.build_priority, priority)

    @patch("doozerlib.util.oc_image_info_for_arch_async", new_callable=AsyncMock)
    @patch("httpx.AsyncClient", autospec=True)
    async def test_merge_idms(self, mock_async_client: Mock, mock_oc_image_info_for_arch_async: AsyncMock):
        http_client = mock_async_client.return_value.__aenter__.return_value = AsyncMock()
        http_client.get.side_effect = [
            MagicMock(
                text=f"""
kind: ImageDigestMirrorSet
apiVersion: config.openshift.io/v1
metadata:
  name: art-images-fbc-staging-index
  namespace: openshift-marketplace
spec:
  imageDigestMirrors:
    - source: example.com/source-a{idx}
      mirrors:
        - example.com/mirror-a{idx}
    - source: example.com/source-b{idx}
      mirrors:
        - example.com/mirror-b{idx}

"""
            )
            for idx in range(3)
        ]
        mock_oc_image_info_for_arch_async.return_value = {
            "config": {
                "config": {
                    "Labels": {
                        "vcs-ref": "deadbeef",
                    },
                },
            },
        }

        expected = {
            'apiVersion': 'config.openshift.io/v1',
            'kind': 'ImageDigestMirrorSet',
            'metadata': {'name': 'art-stage-mirror-set', 'namespace': 'openshift-marketplace'},
            'spec': {
                'imageDigestMirrors': [
                    {'source': 'example.com/source-a0', 'mirrors': ['example.com/mirror-a0']},
                    {'source': 'example.com/source-a1', 'mirrors': ['example.com/mirror-a1']},
                    {'source': 'example.com/source-a2', 'mirrors': ['example.com/mirror-a2']},
                    {'source': 'example.com/source-b0', 'mirrors': ['example.com/mirror-b0']},
                    {'source': 'example.com/source-b1', 'mirrors': ['example.com/mirror-b1']},
                    {'source': 'example.com/source-b2', 'mirrors': ['example.com/mirror-b2']},
                ]
            },
        }

        result = await self.merger._merge_idms(["example.com/idm1", "example.com/idm2", "example.com/idm3"])
        self.assertEqual(result, expected)


class TestBaseImagePullspecFormat(unittest.TestCase):
    """Test that FBC base image pullspec format strings use the correct registry namespace."""

    def test_ocp4_rhel9_base_image(self):
        result = BASE_IMAGE_RHEL9_PULLSPEC_FORMAT.format(major=4, minor=17)
        self.assertEqual(result, "registry.redhat.io/openshift4/ose-operator-registry-rhel9:v4.17")

    def test_ocp5_rhel9_base_image(self):
        result = BASE_IMAGE_RHEL9_PULLSPEC_FORMAT.format(major=5, minor=0)
        self.assertEqual(result, "registry.redhat.io/openshift5/ose-operator-registry-rhel9:v5.0")

    def test_ocp4_rhel8_base_image(self):
        result = BASE_IMAGE_RHEL8_PULLSPEC_FORMAT.format(major=4, minor=14)
        self.assertEqual(result, "registry.redhat.io/openshift4/ose-operator-registry:v4.14")

    def test_ocp5_rhel8_base_image(self):
        result = BASE_IMAGE_RHEL8_PULLSPEC_FORMAT.format(major=5, minor=0)
        self.assertEqual(result, "registry.redhat.io/openshift5/ose-operator-registry:v5.0")


class TestGenerateFbcBranchName(unittest.TestCase):
    """Test the _generate_fbc_branch_name function."""

    def test_private_source_branch_is_separate_in_shared_repository(self):
        for group in ('acm-2.17', 'oadp-1.5'):
            with self.subTest(group=group):
                args = dict(group=group, assembly='stream', distgit_key='operator', ocp_version=(4, 18))
                public = _generate_fbc_branch_name(**args)
                private = _generate_fbc_branch_name(**args, private_fixes=True)
                self.assertEqual(private, f'{public}-private-fixes')

    def test_openshift_group_branch_naming(self):
        """Test branch naming for OpenShift groups (traditional naming)."""
        branch_name = _generate_fbc_branch_name(
            group="openshift-4.17",
            assembly="stream",
            distgit_key="cluster-nfd-operator",
            ocp_version=(4, 17),  # Should be ignored for OpenShift groups
        )
        expected = "art-openshift-4.17-assembly-stream-fbc-cluster-nfd-operator"
        self.assertEqual(branch_name, expected)

    def test_non_openshift_group_branch_naming(self):
        """Test branch naming for non-OpenShift groups (includes OCP version)."""
        branch_name = _generate_fbc_branch_name(
            group="oadp-1.5", assembly="stream", distgit_key="oadp-operator", ocp_version=(4, 17)
        )
        expected = "art-oadp-1.5-ocp-4.17-assembly-stream-fbc-oadp-operator"
        self.assertEqual(branch_name, expected)

    def test_non_openshift_group_different_assembly(self):
        """Test branch naming for non-OpenShift groups with different assembly."""
        branch_name = _generate_fbc_branch_name(
            group="mta-1.2", assembly="4.17.2", distgit_key="mta-operator", ocp_version=(4, 17)
        )
        expected = "art-mta-1.2-ocp-4.17-assembly-4.17.2-fbc-mta-operator"
        self.assertEqual(branch_name, expected)

    def test_non_openshift_group_missing_ocp_version(self):
        """Test that missing ocp_version raises ValueError for non-OpenShift groups."""
        with self.assertRaises(ValueError) as cm:
            _generate_fbc_branch_name(
                group="oadp-1.5", assembly="stream", distgit_key="oadp-operator", ocp_version=None
            )
        self.assertIn("ocp_version is required for non-OpenShift group 'oadp-1.5'", str(cm.exception))
