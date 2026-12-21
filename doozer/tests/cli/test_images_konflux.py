import json
import logging
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import click
from artcommonlib.build_priority import BuildPriorityPolicy
from artcommonlib.build_visibility import BuildVisibility
from artcommonlib.conforma import resolve_stage_policy
from artcommonlib.constants import KONFLUX_DEFAULT_IMAGE_REPO
from artcommonlib.konflux.konflux_build_record import (
    KonfluxBuildOutcome,
    KonfluxBuildRecord,
    KonfluxBundleBuildRecord,
)
from artcommonlib.model import Model
from artcommonlib.variants import BuildVariant
from doozerlib.backend.konflux_image_builder import KonfluxImageBuilder
from doozerlib.cli.images_konflux import (
    BundleStageReleaseRelatedImagesCli,
    KonfluxBuildCli,
    KonfluxBundleCli,
    KonfluxRebaseCli,
    _filter_okd_excluded_metas,
    images_konflux_bundle,
)
from doozerlib.exceptions import DoozerFatalError, ParentRebaseFailedError
from doozerlib.image import ImageMetadata
from doozerlib.runtime import Runtime
from doozerlib.source_resolver import SourceResolver


class TestKueueProductPolicies(unittest.TestCase):
    def test_canonical_product_selects_existing_policies(self):
        """Resolve canonical and legacy Kueue names through the shared catalog."""
        for assembly in ("stream", "test"):
            for product in ("kueue", "kueue-operator"):
                with self.subTest(assembly=assembly, product=product):
                    self.assertEqual(
                        resolve_stage_policy(product, assembly=assembly), "rhtap-releng-tenant/registry-art-kueue-stage"
                    )

    def test_quay_test_mapping_is_no_longer_missing(self):
        self.assertEqual(resolve_stage_policy("quay", assembly="test"), "rhtap-releng-tenant/registry-art-quay-stage")


class TestKonfluxBuildStagePolicies(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        patcher = mock.patch(
            'doozerlib.cli.images_konflux.load_build_priority_policy',
            new_callable=mock.AsyncMock,
            return_value=BuildPriorityPolicy(),
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    async def test_cli_passes_one_resolved_policy_to_builder(self):
        for product, assembly, phase in (
            ("ocp", "stream", "release"),
            ("ocp", "stream", "pre-release"),
            ("ocp", "test", "release"),
            ("ocp", "test", "pre-release"),
            ("quay", "test", "release"),
            ("mirror_gui", "stream", "release"),
            ("unknown", "stream", "release"),
            ("ocp", "stream", None),
            ("ocp", "test", None),
            ("logging", "stream", None),
        ):
            with self.subTest(product=product, assembly=assembly, phase=phase):
                runtime = mock.MagicMock(spec=Runtime)
                runtime.working_dir = "/tmp"
                runtime.group = "openshift-4.23"
                runtime.assembly = assembly
                runtime.product = product
                runtime.variant = BuildVariant.OCP
                runtime.group_config = Model({"software_lifecycle": None if phase is None else {"phase": phase}})
                runtime.ordered_image_metas.return_value = []
                runtime.source_resolver = mock.Mock()
                runtime.konflux_db = mock.Mock()
                runtime.record_logger = mock.Mock()
                runtime.logger = mock.Mock()
                builder = mock.MagicMock()
                builder.validate_custom_integration_test_scenarios = mock.AsyncMock()
                builder._konflux_client = mock.AsyncMock()
                with mock.patch("doozerlib.cli.images_konflux.KonfluxImageBuilder", return_value=builder) as factory:
                    cli = KonfluxBuildCli(runtime, None, None, "test", "test", None, False, True, None, "auto")
                    await cli.run()
                self.assertEqual(
                    factory.call_args.kwargs["config"].ec_policy_configuration,
                    (
                        "rhtap-releng-tenant/registry-art-logging-stage"
                        if product == "logging"
                        else (
                            "ocp-art-tenant/conforma-build-stage-test"
                            if assembly == "test"
                            else "rhtap-releng-tenant/registry-ocp-art-stage"
                        )
                    )
                    if phase is None
                    else resolve_stage_policy(product, assembly=assembly, lifecycle_phase=phase),
                )


class TestOkdBuildPriority(unittest.IsolatedAsyncioTestCase):
    @mock.patch("doozerlib.cli.images_konflux.load_build_priority_policy", new_callable=mock.AsyncMock)
    @mock.patch("doozerlib.cli.images_konflux.KonfluxImageBuilder")
    async def test_okd_auto_uses_policy_and_explicit_priority_bypasses_it(self, builder_cls, policy_loader):
        runtime = mock.MagicMock(spec=Runtime)
        runtime.working_dir = "/tmp"
        runtime.group = "openshift-5.0"
        runtime.assembly = "stream"
        runtime.product = "okd"
        runtime.variant = BuildVariant.OKD
        runtime.get_major_minor_fields.return_value = (5, 0)
        runtime.group_config = Model({"product": "okd", "konflux": {"build_priority": 8}})
        runtime.ordered_image_metas.return_value = []
        runtime.exclude = ()
        runtime.source_resolver = mock.Mock()
        runtime.konflux_db = mock.Mock()
        runtime.record_logger = mock.Mock()
        builder_cls.return_value.validate_custom_integration_test_scenarios = mock.AsyncMock()
        builder_cls.return_value._konflux_client = mock.AsyncMock()
        policy = BuildPriorityPolicy.model_validate({"enabled": True, "rules": [{"product": "okd", "priority": 9}]})
        policy_loader.return_value = policy

        for requested_priority, expected_policy in (("auto", policy), ("1", None)):
            with self.subTest(requested_priority=requested_priority):
                cli = KonfluxBuildCli(runtime, None, None, "test", "test", None, False, True, None, requested_priority)
                await cli.run()

                config = builder_cls.call_args.kwargs["config"]
                self.assertEqual(config.group_name, "okd-5.0")
                self.assertEqual(config.build_priority, requested_priority)
                self.assertIs(config.build_priority_policy, expected_policy)

        policy_loader.assert_awaited_once()


class TestOkdImageOverrides(unittest.IsolatedAsyncioTestCase):
    @mock.patch("doozerlib.cli.images_konflux.KonfluxImageBuilder")
    async def test_build_prefetch_honors_variant_overrides(self, builder_cls):
        for variant, group_enabled, image_konflux, okd_config, expected_enabled in (
            (BuildVariant.OKD, False, {}, {"konflux": {"cachi2": {"enabled": True}}}, True),
            (
                BuildVariant.OKD,
                False,
                {"cachi2": {"enabled": True}},
                {"konflux": {"cachi2": {"enabled": False}}},
                False,
            ),
            (BuildVariant.OKD, False, {"cachi2": {"enabled": True}}, {}, True),
            (BuildVariant.OKD, False, {}, {"content": {}}, False),
            (BuildVariant.OKD, False, None, {"konflux": {"cachi2": {"enabled": True}}}, True),
            (BuildVariant.OCP, True, {"cachi2": {"enabled": True}}, {"konflux": {"cachi2": {"enabled": False}}}, True),
            (BuildVariant.OCP, False, {}, {"konflux": {"cachi2": {"enabled": True}}}, False),
            (
                BuildVariant.OKD,
                False,
                {},
                {
                    "konflux": {"cachi2": {"enabled": True}},
                    "content": {"source": {"git": {"url": "https://example.org/okd.git"}}},
                    "from": {"stream": "centos"},
                    "arches": ["aarch64"],
                    "enabled_repos": ["centos"],
                },
                True,
            ),
        ):
            with self.subTest(variant=variant, image=image_konflux, okd=okd_config):
                runtime = mock.MagicMock(spec=Runtime)
                runtime.variant = variant
                runtime.group = "openshift-5.1"
                runtime.assembly = "test"
                runtime.product = "okd" if variant == BuildVariant.OKD else "ocp"
                runtime.working_dir = "/tmp"
                runtime.exclude = ()
                runtime.get_major_minor_fields.return_value = (5, 1)
                runtime.group_config = Model(
                    {"konflux": {"cachi2": {"enabled": group_enabled}, "network_mode": "open"}}
                )
                runtime.source_resolver = mock.Mock()
                runtime.konflux_db = mock.Mock()
                runtime.record_logger = mock.Mock()

                metadata = ImageMetadata.__new__(ImageMetadata)
                metadata.runtime = runtime
                metadata.logger = logging.getLogger(__name__)
                metadata.distgit_key = "networking-console-plugin"
                config = {
                    "content": {"source": {"pkg_managers": ["npm"]}},
                    "from": {"member": "ocp-base", "builder": [{"member": "ocp-builder"}]},
                    "arches": ["x86_64"],
                    "enabled_repos": ["rhel"],
                    "okd": okd_config,
                }
                if image_konflux is not None:
                    config["konflux"] = {"vm_override": {"aarch64": "test-vm"}, **image_konflux}
                    config["konflux"].setdefault("cachi2", {})["lockfile"] = {"enabled": False}
                metadata.config = Model(config)
                metadata.should_trigger_base_image_release = mock.Mock(return_value=False)
                runtime.ordered_image_metas.return_value = [metadata]

                prefetch_inputs = []

                async def build(meta, **kwargs):
                    prefetch_inputs.append(
                        KonfluxImageBuilder._prefetch(SimpleNamespace(_logger=metadata.logger), meta, "okd-5.1")
                    )
                    return ("nvr", "plr", {})

                builder = mock.Mock()
                builder.build = mock.AsyncMock(side_effect=build)
                builder.validate_custom_integration_test_scenarios = mock.AsyncMock()
                builder._konflux_client = mock.AsyncMock()
                builder_cls.return_value = builder

                cli = KonfluxBuildCli(
                    runtime, None, None, "test", "test", None, False, True, None, "1", skip_post_build=True
                )
                await cli.run()

                self.assertEqual(prefetch_inputs, [[{"type": "npm", "path": "."}]] if expected_enabled else [[]])
                self.assertEqual(metadata.get_konflux_network_mode(), "open")
                if variant == BuildVariant.OKD:
                    self.assertEqual(metadata.config.enabled_repos, okd_config.get("enabled_repos", []))
                    if "from" in okd_config:
                        self.assertEqual(metadata.config['from'].primitive(), {"stream": "centos"})
                        self.assertEqual(metadata.config.arches, ["aarch64"])
                        self.assertEqual(metadata.config.content.source.git.url, "https://example.org/okd.git")
                else:
                    self.assertEqual(metadata.config.enabled_repos, ["rhel"])
                    self.assertEqual(metadata.config.arches, ["x86_64"])
                if image_konflux is not None:
                    self.assertEqual(metadata.config.konflux.vm_override.aarch64, "test-vm")
                    self.assertFalse(metadata.config.konflux.cachi2.lockfile.enabled)


class TestKonfluxBundleCli(unittest.IsolatedAsyncioTestCase):
    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    def setUp(self, mock_konflux_db_class):
        self.runtime = mock.Mock(spec=Runtime)
        self.runtime.working_dir = "/tmp"
        self.runtime.group = "test-group"
        self.runtime.product = "ocp"
        self.runtime.assembly = "test-assembly"
        self.runtime.images = []
        self.runtime.upcycle = False
        self.runtime.assembly_type = None
        self.runtime.source_resolver = mock.Mock(spec=SourceResolver)
        self.runtime.konflux_db = mock.Mock()
        self.runtime.konflux_db.bind = mock.Mock()
        self.runtime.group_config = Model({})
        self.runtime.record_logger = mock.Mock()

        self.mock_bundle_db = mock.Mock()
        self.mock_bundle_db.bind = mock.Mock()
        mock_konflux_db_class.return_value = self.mock_bundle_db

        self.bundle_cli = KonfluxBundleCli(
            runtime=self.runtime,
            operator_nvrs=(),
            force=False,
            dry_run=False,
            konflux_kubeconfig="/path/to/kubeconfig",
            konflux_context="test-context",
            konflux_namespace="test-namespace",
            image_repo="test-repo",
            skip_checks=False,
            release=None,
            plr_template="test-template",
            output="json",
        )

    def _create_operator_build(self, name: str, nvr: str) -> KonfluxBuildRecord:
        build = mock.Mock(spec=KonfluxBuildRecord)
        build.name = name
        build.nvr = nvr
        return build

    @mock.patch("doozerlib.cli.images_konflux.require_private_github_repository", return_value="example")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxOlmBundleBuilder")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxOlmBundleRebaser")
    async def test_public_and_private_stream_bundles_use_art_images(self, rebaser_class, builder_class, private_repo):
        self.runtime.assembly = "stream"
        self.bundle_cli.image_repo = KONFLUX_DEFAULT_IMAGE_REPO
        self.bundle_cli.get_operator_builds = mock.AsyncMock(return_value={})
        builder = builder_class.return_value
        builder._konflux_client.ensure_git_auth_secret = mock.AsyncMock()
        builder._konflux_client.token_refresh_loop = mock.AsyncMock()
        builder._konflux_client.delete_git_auth_secret = mock.AsyncMock()
        builder._konflux_client.cleanup_stale_git_auth_secrets = mock.AsyncMock()
        for product, visibility, priority, expected in (
            ("ocp", None, None, "7"),
            ("rhacm2", None, None, "3"),
            ("rhacm2", BuildVisibility.PUBLIC, None, "3"),
            ("rhacm2", BuildVisibility.PRIVATE, None, "3"),
            ("rhacm2", BuildVisibility.PUBLIC, "7", "7"),
            ("rhacm2", BuildVisibility.PRIVATE, "2", "2"),
        ):
            with self.subTest(product=product, visibility=visibility, priority=priority):
                self.runtime.product = product
                self.bundle_cli.build_priority = priority
                self.bundle_cli.stream_visibility = visibility
                self.bundle_cli.private_source_repo = (
                    "https://github.com/example/private" if visibility is BuildVisibility.PRIVATE else None
                )
                await self.bundle_cli.run()
                self.assertEqual(builder_class.call_args.kwargs["image_repo"], KONFLUX_DEFAULT_IMAGE_REPO)
                self.assertEqual(builder_class.call_args.kwargs["build_priority"], expected)
                self.assertEqual(rebaser_class.call_args.kwargs["image_repo"], KONFLUX_DEFAULT_IMAGE_REPO)

    async def test_stream_reuses_matching_visibility_bundle_in_art_images(self):
        self.runtime.assembly = "stream"
        operator = KonfluxBuildRecord(name="operator", nvr="operator-container-1.0-1.p2", assembly="stream")
        image_meta = mock.Mock()
        image_meta.get_latest_konflux_build = mock.AsyncMock(return_value=operator)
        image_meta.get_olm_bundle_short_name.return_value = "operator-bundle"
        public_operand = "agent-container-1.0-1.p2"
        private_operand = "agent-container-1.0-2.p3"
        public = KonfluxBundleBuildRecord(
            nvr="operator-bundle-1.0.1.p2-1",
            operator_nvr=operator.nvr,
            operand_nvrs=[public_operand],
            image_pullspec=f"{KONFLUX_DEFAULT_IMAGE_REPO}@sha256:public",
        )
        private = KonfluxBundleBuildRecord(
            nvr="operator-bundle-1.0.1.p3-1",
            operator_nvr=operator.nvr,
            operand_nvrs=[private_operand],
            image_pullspec=f"{KONFLUX_DEFAULT_IMAGE_REPO}@sha256:private",
        )

        async def search(**kwargs):
            for bundle in (private, public):
                yield bundle

        self.mock_bundle_db.search_builds_by_fields = mock.Mock(side_effect=search)
        self.bundle_cli._next_bundle_release = mock.AsyncMock(return_value="2")
        builder = mock.AsyncMock()
        for visibility, expected in ((BuildVisibility.PUBLIC, public), (BuildVisibility.PRIVATE, private)):
            with self.subTest(visibility=visibility):
                self.bundle_cli.stream_visibility = visibility

                async def rebase(*args, find_existing):
                    return await find_existing(set(expected.operand_nvrs))

                rebaser = mock.Mock(rebase=mock.AsyncMock(side_effect=rebase))
                result = await self.bundle_cli._build_stream_bundle(rebaser, builder, image_meta, "git-auth")
                self.assertEqual(result, expected.nvr)
        builder.build.assert_not_awaited()

    async def test_overlay_reuses_bundle_only_for_exact_resolved_operands(self):
        from artcommonlib.assembly import AssemblyTypes
        from doozerlib.overlay import OverlayPlan

        self.runtime.assembly = 'art123'
        self.runtime.assembly_type = AssemblyTypes.OVERLAY
        plan = object.__new__(OverlayPlan)
        plan.chain = ['art123']
        plan.basis = 'stream'
        self.runtime.overlay_plan = plan
        operator = self._create_operator_build('operator', 'operator-container-1-1.p2')
        meta = mock.Mock()
        self.runtime.image_map = {'operator': meta}
        old = 'agent-container-1-1.p2'
        current = 'agent-container-1-2.p3'
        latest = KonfluxBundleBuildRecord(
            nvr='operator-bundle-1.1.p3-2',
            assembly='art123',
            operator_nvr=operator.nvr,
            operand_nvrs=[old],
            image_pullspec='quay.io/test/bundle@sha256:old',
        )
        matching = KonfluxBundleBuildRecord(
            nvr='operator-bundle-1.1.p3-1',
            assembly='art123',
            operator_nvr=operator.nvr,
            operand_nvrs=[current],
            image_pullspec='quay.io/test/bundle@sha256:match',
        )

        for candidates in ((latest,), (latest, matching)):
            with self.subTest(reuse=len(candidates) == 2):

                async def search(**kwargs):
                    for bundle in candidates:
                        yield bundle

                async def rebase(*args, find_existing):
                    return await find_existing({current}) or 'operator-bundle-1.1.p3-3'

                self.mock_bundle_db.search_builds_by_fields = mock.Mock(side_effect=search)
                self.bundle_cli._next_bundle_release = mock.AsyncMock(return_value='3')
                self.bundle_cli._get_bundle_build_by_nvr = mock.AsyncMock(return_value=None)
                builder = mock.AsyncMock()
                result = await self.bundle_cli._rebase_and_build(
                    mock.Mock(rebase=mock.AsyncMock(side_effect=rebase)), builder, meta, operator
                )
                if matching in candidates:
                    self.assertEqual(result, matching.nvr)
                    builder.build.assert_not_awaited()
                else:
                    self.assertEqual(result, 'operator-bundle-1.1.p3-3')
                    builder.build.assert_awaited_once()

    async def test_forced_rebuild_allocates_after_releases_from_other_assemblies(self):
        operator = self._create_operator_build("operator", "operator-container-1-1.p2")
        image_meta = mock.Mock()
        image_meta.get_olm_bundle_short_name.return_value = "operator-bundle"

        async def search(**kwargs):
            self.assertNotIn("assembly", kwargs["where"])
            for release in ("3", "11", "2"):
                yield mock.Mock(release=release)

        self.mock_bundle_db.search_builds_by_fields = mock.Mock(side_effect=search)
        self.bundle_cli.force = True
        self.bundle_cli._get_bundle_build_for = mock.AsyncMock(return_value=mock.Mock(release="2"))
        self.bundle_cli._get_bundle_build_by_nvr = mock.AsyncMock(return_value=None)
        rebaser = mock.AsyncMock()
        rebaser.rebase.return_value = "operator-bundle-1-12"
        builder = mock.AsyncMock()
        result = await self.bundle_cli._rebase_and_build(rebaser, builder, image_meta, operator)
        self.assertEqual(result, "operator-bundle-1-12")
        rebaser.rebase.assert_awaited_once_with(image_meta, operator, "12")
        builder.build.assert_awaited_once()

    async def test_explicit_stream_operator_is_preserved_and_validated(self):
        self.runtime.assembly = "stream"
        self.bundle_cli.force = True
        self.bundle_cli.release = "1"
        self.bundle_cli._get_bundle_build_by_nvr = mock.AsyncMock(return_value=None)
        newer = KonfluxBuildRecord(name="operator", nvr="operator-1.0-2.p2", assembly="stream")
        meta = mock.Mock(get_latest_konflux_build=mock.AsyncMock(return_value=newer))
        for visibility, flag in ((BuildVisibility.PUBLIC, "p2"), (BuildVisibility.PRIVATE, "p3")):
            with self.subTest(visibility=visibility):
                selected = KonfluxBuildRecord(name="operator", nvr=f"operator-1.0-1.{flag}", assembly="stream")
                self.bundle_cli.operator_nvrs = [selected.nvr]
                self.bundle_cli.stream_visibility = visibility
                rebaser = mock.Mock(rebase=mock.AsyncMock(return_value=f"operator-bundle-1.0.1.{flag}-1"))
                await self.bundle_cli._rebase_and_build(rebaser, mock.AsyncMock(), meta, selected)
                self.assertIs(rebaser.rebase.await_args.args[1], selected)
        meta.get_latest_konflux_build.assert_not_awaited()

        self.bundle_cli.stream_visibility = BuildVisibility.PUBLIC
        with self.assertRaisesRegex(DoozerFatalError, "public operator"):
            await self.bundle_cli._rebase_and_build(mock.AsyncMock(), mock.AsyncMock(), meta, selected)
        self.bundle_cli.public_operator_fallback = True
        rebaser = mock.Mock(rebase=mock.AsyncMock(return_value="operator-bundle-1.0.2.p2-1"))
        await self.bundle_cli._rebase_and_build(rebaser, mock.AsyncMock(), meta, selected)
        self.assertIs(rebaser.rebase.await_args.args[1], newer)
        selected.assembly = "1.0.1"
        with self.assertRaisesRegex(DoozerFatalError, "not a stream build"):
            await self.bundle_cli._rebase_and_build(rebaser, mock.AsyncMock(), meta, selected)

    async def test_ordinary_stream_reuse_filters_private_inputs_before_selection(self):
        operator = KonfluxBuildRecord(name="operator", nvr="operator-1.0-1.p2")
        self.runtime.image_map = {}
        private = KonfluxBundleBuildRecord(
            nvr="bundle-1.0.1.p3-1", operator_nvr=operator.nvr, operand_nvrs=["agent-1.0-2.p3"]
        )
        named = KonfluxBundleBuildRecord(
            nvr="bundle-1.0.1.p2-2", operator_nvr=operator.nvr, operand_nvrs=private.operand_nvrs
        )
        public = KonfluxBundleBuildRecord(
            nvr="bundle-1.0.1.p2-1", operator_nvr=operator.nvr, operand_nvrs=["agent-1.0-1.p2"]
        )

        async def search(**kwargs):
            self.assertNotIn("limit", kwargs)
            for bundle in (private, named, public):
                yield bundle

        self.mock_bundle_db.search_builds_by_fields = mock.Mock(side_effect=search)
        self.runtime.assembly = "stream"
        self.assertIs(await self.bundle_cli._get_bundle_build_for(operator), public)
        self.runtime.assembly = "1.0.1"
        self.assertIs(await self.bundle_cli._get_bundle_build_for(operator), private)

    async def test_explicit_forced_release_retains_collision_check(self):
        self.bundle_cli.force = True
        self.bundle_cli.release = "7"
        self.bundle_cli._next_bundle_release = mock.AsyncMock()
        self.bundle_cli._get_bundle_build_by_nvr = mock.AsyncMock(return_value=None)
        operator = self._create_operator_build("operator", "operator-container-1-1.p2")
        image_meta = mock.Mock()
        rebaser = mock.AsyncMock()
        await self.bundle_cli._rebase_and_build(rebaser, mock.AsyncMock(), image_meta, operator)
        rebaser.rebase.assert_awaited_once_with(image_meta, operator, "7")
        self.bundle_cli._next_bundle_release.assert_not_awaited()
        self.bundle_cli._get_bundle_build_by_nvr.assert_awaited_once()

    async def test_get_bundle_build_by_nvr_searches_without_assembly_filter(self):
        existing_build = mock.Mock(spec=KonfluxBundleBuildRecord)

        async def search_builds_by_fields(**_kwargs):
            yield existing_build

        self.mock_bundle_db.search_builds_by_fields = mock.Mock(side_effect=search_builds_by_fields)

        result = await self.bundle_cli._get_bundle_build_by_nvr("test-operator-bundle-1.0.0-1")

        self.assertIs(result, existing_build)
        self.mock_bundle_db.search_builds_by_fields.assert_called_once_with(
            where={
                "nvr": "test-operator-bundle-1.0.0-1",
                "outcome": str(KonfluxBuildOutcome.SUCCESS),
            },
            limit=1,
        )

    async def test_rebase_and_build_rejects_duplicate_nvr_from_another_assembly(self):
        operator_build = self._create_operator_build("test-operator", "test-operator-1.0.0-1.assembly.stream")
        image_meta = mock.Mock()
        rebaser = mock.AsyncMock()
        rebaser.rebase.return_value = "test-operator-bundle-1.0.0-1"
        builder = mock.AsyncMock()

        existing_build = mock.Mock(spec=KonfluxBundleBuildRecord)
        existing_build.assembly = "stream"
        existing_build.image_pullspec = "quay.io/example/bundle@sha256:existing"

        self.bundle_cli._get_bundle_build_for = mock.AsyncMock(return_value=None)
        self.bundle_cli._get_bundle_build_by_nvr = mock.AsyncMock(return_value=existing_build)
        self.bundle_cli._next_bundle_release = mock.AsyncMock(return_value="1")

        with self.assertRaisesRegex(
            ValueError,
            "Successful bundle NVR test-operator-bundle-1.0.0-1 already exists in DB",
        ):
            await self.bundle_cli._rebase_and_build(rebaser, builder, image_meta, operator_build)

        rebaser.rebase.assert_awaited_once_with(image_meta, operator_build, "1")
        self.bundle_cli._get_bundle_build_by_nvr.assert_awaited_once_with("test-operator-bundle-1.0.0-1")
        builder.build.assert_not_awaited()

    @mock.patch("doozerlib.cli.images_konflux.sys.exit", side_effect=SystemExit(1))
    @mock.patch("doozerlib.cli.images_konflux.click.echo")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxOlmBundleBuilder")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxOlmBundleRebaser")
    async def test_run_outputs_partial_json_before_exiting(
        self, mock_rebaser_class, mock_builder_class, mock_echo, mock_sys_exit
    ):
        operator_build_a = self._create_operator_build("test-operator-a", "test-operator-a-1.0.0-1")
        operator_build_b = self._create_operator_build("test-operator-b", "test-operator-b-1.0.0-1")
        self.runtime.image_map = {
            "test-operator-a": mock.Mock(distgit_key="test-operator-a"),
            "test-operator-b": mock.Mock(distgit_key="test-operator-b"),
        }
        self.bundle_cli.get_operator_builds = mock.AsyncMock(
            return_value={
                "test-operator-a": operator_build_a,
                "test-operator-b": operator_build_b,
            }
        )

        async def rebase_and_build_side_effect(_rebaser, _builder, image_meta, _operator_build, **kwargs):
            if image_meta.distgit_key == "test-operator-b":
                raise RuntimeError("bundle build failed")
            return "test-operator-a-bundle-1.0.0-1"

        self.bundle_cli._rebase_and_build = mock.AsyncMock(side_effect=rebase_and_build_side_effect)
        mock_rebaser_class.return_value = mock.Mock()
        mock_builder = mock.Mock()
        mock_builder._konflux_client.ensure_git_auth_secret = mock.AsyncMock(return_value="test-secret")
        mock_builder._konflux_client.token_refresh_loop = mock.AsyncMock()
        mock_builder._konflux_client.delete_git_auth_secret = mock.AsyncMock()
        mock_builder._konflux_client.cleanup_stale_git_auth_secrets = mock.AsyncMock()
        mock_builder_class.return_value = mock_builder

        with self.assertRaises(SystemExit):
            await self.bundle_cli.run()

        output = json.loads(mock_echo.call_args.args[0])
        self.assertEqual(output["nvrs"], ["test-operator-a-bundle-1.0.0-1"])
        self.assertEqual(output["failed_count"], 1)
        self.assertEqual(output["success_count"], 1)
        self.assertEqual(output["errors"][0]["operator"], "test-operator-b")
        self.assertEqual(output["errors"][0]["operator_nvr"], "test-operator-b-1.0.0-1")
        self.assertEqual(output["errors"][0]["error"], "bundle build failed")
        mock_sys_exit.assert_called_once_with(1)

    @mock.patch("doozerlib.cli.images_konflux.KonfluxOlmBundleBuilder")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxOlmBundleRebaser")
    async def test_run_raises_fatal_error_for_non_json_callers(self, mock_rebaser_class, mock_builder_class):
        operator_build = self._create_operator_build("test-operator", "test-operator-1.0.0-1")
        self.runtime.image_map = {"test-operator": mock.Mock(distgit_key="test-operator")}
        self.bundle_cli.output = ""
        self.bundle_cli.get_operator_builds = mock.AsyncMock(return_value={"test-operator": operator_build})
        self.bundle_cli._rebase_and_build = mock.AsyncMock(side_effect=RuntimeError("bundle build failed"))
        mock_rebaser_class.return_value = mock.Mock()
        mock_builder = mock.Mock()
        mock_builder._konflux_client.ensure_git_auth_secret = mock.AsyncMock(return_value="test-secret")
        mock_builder._konflux_client.token_refresh_loop = mock.AsyncMock()
        mock_builder._konflux_client.delete_git_auth_secret = mock.AsyncMock()
        mock_builder._konflux_client.cleanup_stale_git_auth_secrets = mock.AsyncMock()
        mock_builder_class.return_value = mock_builder

        with self.assertRaises(DoozerFatalError):
            await self.bundle_cli.run()


class TestKonfluxBuildSelection(unittest.TestCase):
    def test_build_argument_overrides_accept_equals_and_last_value_wins(self):
        cli = KonfluxBuildCli(
            mock.Mock(),
            None,
            None,
            'test',
            'test',
            None,
            False,
            True,
            None,
            'auto',
            build_args=('RELEASE_VALUE=old', ' RELEASE_VALUE =new=value', 'EMPTY='),
        )
        self.assertEqual(cli.build_args, {'RELEASE_VALUE': 'new=value', 'EMPTY': ''})

    def test_malformed_build_argument_is_rejected(self):
        for arg in ('NO_EQUALS', '=value', ' =value'):
            with self.subTest(arg=arg), self.assertRaises(click.BadParameter):
                KonfluxBuildCli(
                    mock.Mock(),
                    None,
                    None,
                    'test',
                    'test',
                    None,
                    False,
                    True,
                    None,
                    'auto',
                    build_args=(arg,),
                )

    def test_okd_excludes_dependents_added_during_metadata_expansion(self):
        runtime = mock.Mock(spec=Runtime)
        runtime.variant = BuildVariant.OKD
        runtime.exclude = ("pf-status-relay-operator",)
        public_meta = SimpleNamespace(distgit_key="kube-rbac-proxy")
        embargoed_meta = SimpleNamespace(distgit_key="pf-status-relay-operator")

        result = _filter_okd_excluded_metas(runtime, [public_meta, embargoed_meta])

        self.assertEqual(result, [public_meta])

    def test_non_okd_builds_are_not_filtered_by_okd_guard(self):
        runtime = mock.Mock(spec=Runtime)
        runtime.variant = BuildVariant.OCP
        runtime.exclude = ("pf-status-relay-operator",)
        public_meta = SimpleNamespace(distgit_key="kube-rbac-proxy")
        excluded_meta = SimpleNamespace(distgit_key="pf-status-relay-operator")

        result = _filter_okd_excluded_metas(runtime, [public_meta, excluded_meta])

        self.assertEqual(result, [public_meta, excluded_meta])


class TestBaseImageReleasePrioritisation(unittest.IsolatedAsyncioTestCase):
    """Verify that base_image_release images are submitted in a separate phase
    before leaf images, with an ``asyncio.sleep(0)`` yield in between.
    """

    def setUp(self):
        patcher = mock.patch(
            'doozerlib.cli.images_konflux.load_build_priority_policy',
            new_callable=mock.AsyncMock,
            return_value=BuildPriorityPolicy(),
        )
        self.policy_loader = patcher.start()
        self.addCleanup(patcher.stop)

    @mock.patch("doozerlib.cli.images_konflux.asyncio.sleep", new_callable=mock.AsyncMock)
    @mock.patch("doozerlib.cli.images_konflux.KonfluxImageBuilder")
    @mock.patch("doozerlib.cli.images_konflux.trace.get_current_span")
    async def test_base_image_release_tasks_created_before_yield(self, mock_get_span, mock_builder_cls, mock_sleep):
        """base_image_release tasks must be created before ``asyncio.sleep(0)``
        and leaf-image tasks after it, giving the base images a head start.
        """
        mock_get_span.return_value = mock.Mock()

        # Build three mock metas: leaf-a, base-b (base_image_release), leaf-c
        leaf_a = mock.Mock()
        leaf_a.distgit_key = "leaf-a"
        leaf_a.config = Model({})
        leaf_a.should_trigger_base_image_release.return_value = False

        base_b = mock.Mock()
        base_b.distgit_key = "base-b"
        base_b.config = Model({})
        base_b.should_trigger_base_image_release.return_value = True

        leaf_c = mock.Mock()
        leaf_c.distgit_key = "leaf-c"
        leaf_c.config = Model({})
        leaf_c.should_trigger_base_image_release.return_value = False

        runtime = mock.Mock(spec=Runtime)
        runtime.working_dir = "/tmp"
        runtime.group = "test-group"
        # Use a non-stream assembly to avoid triggering the stage_release path
        runtime.assembly = "test"
        runtime.variant = BuildVariant.OCP
        runtime.product = "ocp"
        runtime.source_resolver = mock.Mock(spec=SourceResolver)
        runtime.konflux_db = mock.Mock()
        runtime.konflux_db.bind = mock.Mock()
        runtime.ordered_image_metas.return_value = [leaf_a, base_b, leaf_c]
        runtime.exclude = ()
        runtime.group_config = Model({})
        runtime.record_logger = mock.Mock()
        runtime.logger = mock.Mock()

        # Track the order of build() calls relative to the sleep(0) yield.
        call_log = []

        async def build_side_effect(meta, **kwargs):
            call_log.append(("build", meta.distgit_key))
            return ("nvr", "plr-name", {})

        async def sleep_side_effect(seconds):
            call_log.append(("sleep", seconds))

        mock_builder = mock.Mock()
        mock_builder.build = mock.AsyncMock(side_effect=build_side_effect)
        mock_builder.validate_custom_integration_test_scenarios = mock.AsyncMock()
        mock_builder._konflux_client.ensure_git_auth_secret = mock.AsyncMock(return_value="test-secret")
        mock_builder._konflux_client.token_refresh_loop = mock.AsyncMock()
        mock_builder._konflux_client.delete_git_auth_secret = mock.AsyncMock()
        mock_builder._konflux_client.cleanup_stale_git_auth_secrets = mock.AsyncMock()
        mock_builder_cls.return_value = mock_builder
        mock_sleep.side_effect = sleep_side_effect

        cli = KonfluxBuildCli(
            runtime=runtime,
            konflux_kubeconfig="/path/to/kubeconfig",
            konflux_context="test-context",
            konflux_namespace="test-namespace",
            image_repo="test-repo",
            registry_auth_file="/path/to/auth",
            skip_checks=False,
            dry_run=False,
            plr_template="test-template",
            build_priority="auto",
        )

        await cli.run()

        # asyncio.create_task schedules the coroutine but the actual build
        # call happens asynchronously; what we *can* verify is that sleep(0)
        # was called (proving the yield happened) and the overall submission
        # order is base-b first.
        mock_sleep.assert_awaited_once_with(0)

        build_calls = mock_builder.build.call_args_list
        submitted_order = [call.args[0].distgit_key for call in build_calls]
        self.assertEqual(submitted_order, ["base-b", "leaf-a", "leaf-c"])

        self.policy_loader.assert_awaited_once_with()
        self.assertIs(
            mock_builder_cls.call_args.kwargs['config'].build_priority_policy,
            self.policy_loader.return_value,
        )

        # Verify the prioritisation was logged
        runtime.logger.info.assert_any_call(
            "Prioritised %d base_image_release image(s) for early PLR submission: %s",
            1,
            ["base-b"],
        )

    @mock.patch("doozerlib.cli.images_konflux.asyncio.sleep", new_callable=mock.AsyncMock)
    @mock.patch("doozerlib.cli.images_konflux.KonfluxImageBuilder")
    @mock.patch("doozerlib.cli.images_konflux.trace.get_current_span")
    async def test_no_reordering_when_no_base_image_release(self, mock_get_span, mock_builder_cls, mock_sleep):
        """When no image triggers base_image_release the original order is
        preserved and no ``asyncio.sleep(0)`` yield occurs.
        """
        mock_get_span.return_value = mock.Mock()

        leaf_a = mock.Mock()
        leaf_a.distgit_key = "leaf-a"
        leaf_a.config = Model({})
        leaf_a.should_trigger_base_image_release.return_value = False

        leaf_b = mock.Mock()
        leaf_b.distgit_key = "leaf-b"
        leaf_b.config = Model({})
        leaf_b.should_trigger_base_image_release.return_value = False

        runtime = mock.Mock(spec=Runtime)
        runtime.working_dir = "/tmp"
        runtime.group = "test-group"
        runtime.assembly = "test"
        runtime.variant = BuildVariant.OCP
        runtime.product = "ocp"
        runtime.source_resolver = mock.Mock(spec=SourceResolver)
        runtime.konflux_db = mock.Mock()
        runtime.konflux_db.bind = mock.Mock()
        runtime.ordered_image_metas.return_value = [leaf_a, leaf_b]
        runtime.exclude = ()
        runtime.group_config = Model({})
        runtime.record_logger = mock.Mock()
        runtime.logger = mock.Mock()

        mock_builder = mock.Mock()
        mock_builder.build = mock.AsyncMock(return_value=("nvr", "plr-name", {}))
        mock_builder.validate_custom_integration_test_scenarios = mock.AsyncMock()
        mock_builder._konflux_client.ensure_git_auth_secret = mock.AsyncMock(return_value="test-secret")
        mock_builder._konflux_client.token_refresh_loop = mock.AsyncMock()
        mock_builder._konflux_client.delete_git_auth_secret = mock.AsyncMock()
        mock_builder._konflux_client.cleanup_stale_git_auth_secrets = mock.AsyncMock()
        mock_builder_cls.return_value = mock_builder

        cli = KonfluxBuildCli(
            runtime=runtime,
            konflux_kubeconfig="/path/to/kubeconfig",
            konflux_context="test-context",
            konflux_namespace="test-namespace",
            image_repo="test-repo",
            registry_auth_file="/path/to/auth",
            skip_checks=False,
            dry_run=False,
            plr_template="test-template",
            build_priority="7",
        )

        await cli.run()

        build_calls = mock_builder.build.call_args_list
        submitted_order = [call.args[0].distgit_key for call in build_calls]
        self.assertEqual(submitted_order, ["leaf-a", "leaf-b"])

        # No sleep(0) yield should happen when there are no base_image_release images
        mock_sleep.assert_not_awaited()
        self.policy_loader.assert_not_awaited()
        config = mock_builder_cls.call_args.kwargs['config']
        self.assertEqual(config.build_priority, '7')
        self.assertIsNone(config.build_priority_policy)

        # Golang auto builds must also work when the policy service is unavailable.
        runtime.group = 'golang-1.26'
        cli.build_priority = 'auto'
        self.policy_loader.side_effect = AssertionError('Golang builds must not fetch the policy')
        await cli.run()
        self.policy_loader.assert_not_awaited()
        self.assertIsNone(mock_builder_cls.call_args.kwargs['config'].build_priority_policy)


class TestKonfluxRebaseCli(unittest.IsolatedAsyncioTestCase):
    """Tests for beta:images:konflux:rebase state recording."""

    @mock.patch("doozerlib.cli.images_konflux.trace.get_current_span")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxRebaser")
    async def test_run_records_direct_failures_separately_from_skipped_due_to_parent(
        self, mock_rebaser_cls, mock_get_span
    ):
        """Direct rebase failures go to failed-images; cascade failures use skipped-due-to-parent-rebase-failure."""
        mock_get_span.return_value = mock.Mock()

        parent = mock.Mock()
        parent.distgit_key = "parent-img"
        parent.get_lockfile_backend.return_value = "art-internal"
        child = mock.Mock()
        child.distgit_key = "child-img"
        child.get_lockfile_backend.return_value = "art-internal"

        runtime = mock.Mock(spec=Runtime)
        runtime.working_dir = "/tmp"
        runtime.upcycle = False
        runtime.initialize = mock.Mock()
        runtime.source_resolver = mock.Mock(spec=SourceResolver)
        runtime.ordered_image_metas = mock.Mock(return_value=[parent, child])
        runtime.state = {}

        mock_rebaser = mock_rebaser_cls.return_value
        mock_rebaser.rpm_lockfile_generator.ensure_repositories_loaded = mock.AsyncMock()

        async def rebase_to_side_effect(meta, *_args, **_kwargs):
            if meta.distgit_key == "parent-img":
                raise RuntimeError("upstream merge conflict")
            raise ParentRebaseFailedError(meta.distgit_key, ["parent-img"])

        mock_rebaser.rebase_to = mock.AsyncMock(side_effect=rebase_to_side_effect)

        cli = KonfluxRebaseCli(
            runtime=runtime,
            version="4.14.0",
            release="1",
            embargoed=False,
            force_yum_updates=False,
            repo_type="unsigned",
            image_repo="test-repo",
            message="test",
            push=False,
        )

        with self.assertRaises(DoozerFatalError):
            await cli.run()

        rebase_state = runtime.state["images:konflux:rebase"]
        self.assertEqual(rebase_state["failed-images"], ["parent-img"])
        self.assertEqual(
            rebase_state["skipped-due-to-parent-rebase-failure"],
            ["child-img"],
        )
        # Per-image status dict must be present
        self.assertEqual(rebase_state["images"]["parent-img"], {"status": "failure"})
        self.assertEqual(rebase_state["images"]["child-img"], {"status": "skipped"})

    @mock.patch("doozerlib.cli.images_konflux.trace.get_current_span")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxRebaser")
    async def test_ensure_repositories_loaded_skips_prototype_backend(self, mock_rebaser_cls, mock_get_span):
        """ensure_repositories_loaded should only receive art-internal images, not rpm-lockfile-prototype ones."""
        mock_get_span.return_value = mock.Mock()

        art_internal_img = mock.Mock()
        art_internal_img.distgit_key = "art-internal-img"
        art_internal_img.get_lockfile_backend.return_value = "art-internal"

        prototype_img = mock.Mock()
        prototype_img.distgit_key = "prototype-img"
        prototype_img.get_lockfile_backend.return_value = "rpm-lockfile-prototype"

        runtime = mock.Mock(spec=Runtime)
        runtime.working_dir = "/tmp"
        runtime.upcycle = False
        runtime.initialize = mock.Mock()
        runtime.source_resolver = mock.Mock(spec=SourceResolver)
        runtime.ordered_image_metas = mock.Mock(return_value=[art_internal_img, prototype_img])
        runtime.state = {}

        mock_rebaser = mock_rebaser_cls.return_value
        mock_rebaser.rpm_lockfile_generator.ensure_repositories_loaded = mock.AsyncMock()
        mock_rebaser.rebase_to = mock.AsyncMock(return_value=("4.14.0", "1"))

        cli = KonfluxRebaseCli(
            runtime=runtime,
            version="4.14.0",
            release="1",
            embargoed=False,
            force_yum_updates=False,
            repo_type="unsigned",
            image_repo="test-repo",
            message="test",
            push=False,
        )

        await cli.run()

        mock_rebaser.rpm_lockfile_generator.ensure_repositories_loaded.assert_called_once()
        loaded_metas = mock_rebaser.rpm_lockfile_generator.ensure_repositories_loaded.call_args[0][0]
        self.assertEqual([m.distgit_key for m in loaded_metas], ["art-internal-img"])

        self.assertEqual(mock_rebaser.rebase_to.call_count, 2)
        rebased_keys = [call.args[0].distgit_key for call in mock_rebaser.rebase_to.call_args_list]
        self.assertIn("art-internal-img", rebased_keys)
        self.assertIn("prototype-img", rebased_keys)

        # Success path must also write per-image state
        rebase_state = runtime.state["images:konflux:rebase"]
        self.assertEqual(rebase_state["images"]["art-internal-img"], {"status": "success"})
        self.assertEqual(rebase_state["images"]["prototype-img"], {"status": "success"})
        self.assertNotIn("failed-images", rebase_state)
        self.assertNotIn("skipped-due-to-parent-rebase-failure", rebase_state)

    @mock.patch("doozerlib.cli.images_konflux.trace.get_current_span")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxRebaser")
    async def test_run_success_writes_all_images_state(self, mock_rebaser_cls, mock_get_span):
        """On full success, state.yaml records every image with status='success'."""
        mock_get_span.return_value = mock.Mock()

        img_a = mock.Mock()
        img_a.distgit_key = "img-a"
        img_a.get_lockfile_backend.return_value = "art-internal"
        img_b = mock.Mock()
        img_b.distgit_key = "img-b"
        img_b.get_lockfile_backend.return_value = "art-internal"

        runtime = mock.Mock(spec=Runtime)
        runtime.working_dir = "/tmp"
        runtime.upcycle = False
        runtime.initialize = mock.Mock()
        runtime.source_resolver = mock.Mock(spec=SourceResolver)
        runtime.ordered_image_metas = mock.Mock(return_value=[img_a, img_b])
        runtime.state = {}

        mock_rebaser = mock_rebaser_cls.return_value
        mock_rebaser.rpm_lockfile_generator.ensure_repositories_loaded = mock.AsyncMock()
        mock_rebaser.rebase_to = mock.AsyncMock(return_value=("4.14.0", "1"))

        rebase_cli = KonfluxRebaseCli(
            runtime=runtime,
            version="4.14.0",
            release="1",
            embargoed=False,
            force_yum_updates=False,
            repo_type="unsigned",
            image_repo="test-repo",
            message="test",
            push=False,
        )

        await rebase_cli.run()

        rebase_state = runtime.state["images:konflux:rebase"]
        self.assertEqual(
            rebase_state["images"],
            {
                "img-a": {"status": "success"},
                "img-b": {"status": "success"},
            },
        )
        self.assertNotIn("failed-images", rebase_state)
        self.assertNotIn("skipped-due-to-parent-rebase-failure", rebase_state)


class TestBundleStageReleaseRelatedImagesCli(unittest.IsolatedAsyncioTestCase):
    """Cover product major/minor resolution and the per-operator stage release loop.

    Layered products (e.g. ACM) set `version: 2.16.0` in group.yml while using MAJOR/MINOR for
    the OCP brew-branch version (e.g. 4.21).  OCP groups have no `version:` field and their
    MAJOR/MINOR vars ARE the product version.  The code must prefer group_config.version when
    present and fall back to vars.MAJOR/MINOR only when it is absent (MissingModel is falsy).

    Each operator is stage-released on its own so that one failure cannot stop the others from
    reaching their FBC builds; every outcome is written to record.log for the calling pipeline.
    """

    def _make_runtime(
        self, *, product: str, version_str: str = "", major: int = 0, minor: int = 0, group: str = "rhacm2-2.16"
    ):
        runtime = mock.Mock(spec=Runtime)
        runtime.assembly = "stream"
        runtime.product = product
        runtime.konflux_db = mock.Mock()
        runtime.konflux_db.bind = mock.Mock()
        runtime.group = group
        runtime.record_logger = mock.Mock()
        gc_data = {"vars": {"MAJOR": major, "MINOR": minor}}
        if version_str:
            gc_data["version"] = version_str
        runtime.group_config = Model(gc_data)
        return runtime

    def _make_cli(self, runtime, operator_nvrs=("some-operator-nvr",), *, stage_release_plan=None):
        return BundleStageReleaseRelatedImagesCli(
            runtime=runtime,
            operator_nvrs=operator_nvrs,
            stage_release_plan=stage_release_plan,
            konflux_kubeconfig="/path/to/kubeconfig",
            konflux_context=None,
            konflux_namespace="test-namespace",
            dry_run=False,
        )

    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    @mock.patch("doozerlib.cli.images_konflux.resolve_konflux_fbc_stage_release_plan")
    async def test_layered_product_uses_group_name_version(self, mock_resolve, mock_db_class):
        """ACM: group name 'rhacm2-2.16' extracts product version (2, 16)."""
        mock_db_class.return_value = mock.Mock()
        mock_resolve.return_value = None  # no plan → early return after the resolve call

        runtime = self._make_runtime(product="rhacm2", version_str="2.16.0", major=4, minor=21, group="rhacm2-2.16")
        await self._make_cli(runtime).run()

        mock_resolve.assert_called_once_with("rhacm2", 2, 16)

    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    @mock.patch("doozerlib.cli.images_konflux.resolve_konflux_fbc_stage_release_plan")
    async def test_ocp_group_uses_vars_major_minor(self, mock_resolve, mock_db_class):
        """OCP: group name 'openshift-5.0' extracts product version (5, 0)."""
        mock_db_class.return_value = mock.Mock()
        mock_resolve.return_value = None

        runtime = self._make_runtime(product="ocp", major=5, minor=0, group="openshift-5.0")
        await self._make_cli(runtime).run()

        mock_resolve.assert_called_once_with("ocp", 5, 0)

    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    @mock.patch("doozerlib.cli.images_konflux.resolve_konflux_fbc_stage_release_plan")
    async def test_rhosdt_uses_group_name_not_version_field(self, mock_resolve, mock_db_class):
        """RHOSDT: version='0.158.1' (upstream) must NOT be used; group name 'rhosdt-3.11' → (3, 11)."""
        mock_db_class.return_value = mock.Mock()
        mock_resolve.return_value = None

        runtime = self._make_runtime(
            product="openshift-opentelemetry-operator",
            version_str="0.158.1",
            major=4,
            minor=18,
            group="rhosdt-3.11",
        )
        await self._make_cli(runtime).run()

        mock_resolve.assert_called_once_with("openshift-opentelemetry-operator", 3, 11)

    @staticmethod
    def _mock_konflux_client(released_condition):
        client = mock.AsyncMock()
        client.resource_url = mock.Mock(return_value="https://konflux/url")
        created_snapshot = mock.Mock()
        created_snapshot.metadata.name = "snapshot-xyz"
        created_release = mock.Mock()
        created_release.metadata.name = "release-xyz"
        client._create = mock.AsyncMock(side_effect=[created_snapshot, created_release])
        client._get = mock.AsyncMock(return_value={})
        client.wait_for_release = mock.AsyncMock(return_value={"status": {"conditions": [released_condition]}})
        return client

    @staticmethod
    def _component(name, pullspec):
        return {
            "name": name,
            "source": {"git": {"url": "https://git/repo", "revision": "deadbeef"}},
            "containerImage": pullspec,
        }

    @staticmethod
    def _operator_record(name):
        record = mock.Mock()
        record.name = name
        record.nvr = f"{name}-1-1"
        record.get_konflux_component_name.return_value = f"{name}-component"
        return record

    @staticmethod
    def _ref(component_name):
        build = mock.Mock()
        build.get_konflux_component_name.return_value = component_name
        build.rebase_repo_url = "https://git/repo"
        build.rebase_commitish = "deadbeef"
        build.image_pullspec = f"img-{component_name}"
        build.nvr = f"{component_name}-1.0.1.p2-1"
        build.operator_nvr = "operator-1.0-1.p2"
        build.operand_nvrs = ["agent-1.0-1.p2"]
        return build

    def _prepare_run(self, runtime, operator_names, records=None):
        """Wire up a runtime so run() reaches the per-operator stage release loop."""
        operators = records if records is not None else [self._operator_record(n) for n in operator_names]
        runtime.konflux_db.get_build_records_by_nvrs = mock.AsyncMock(return_value=operators)
        meta = mock.Mock()
        meta.get_olm_bundle_short_name.return_value = "some-bundle"
        runtime.image_map = {name: meta for name in operator_names}
        return operators

    @mock.patch("doozerlib.cli.images_konflux.get_referenced_images", return_value=[])
    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    async def test_stage_selection_preserves_named_embargo_and_filters_public_stream(self, mock_db, refs):
        runtime = self._make_runtime(product="quay", version_str="3.18.3", major=4, minor=22)
        cli = self._make_cli(runtime)
        cli.stage_release_plan = "stage-plan"
        operator = self._prepare_run(runtime, ["operator"])[0]
        private = self._ref("private-bundle")
        private.nvr = "operator-bundle-1.0.1.p3-1"
        private.operand_nvrs = ["agent-1.0-2.p3"]
        private.image_pullspec = f"{KONFLUX_DEFAULT_IMAGE_REPO}@sha256:private"
        public = self._ref("public-bundle")
        public.image_pullspec = f"{KONFLUX_DEFAULT_IMAGE_REPO}@sha256:public"

        async def bundles(**kwargs):
            for bundle in (private, public):
                yield bundle

        cli._db_for_bundles.search_builds_by_fields = mock.Mock(side_effect=bundles)
        cli._stage_release = mock.AsyncMock(return_value="https://example.com/release")
        for assembly, expected in (("stream", "public-bundle"), ("3.18.3", "private-bundle")):
            with self.subTest(assembly=assembly):
                await cli._stage_release_operator(mock.AsyncMock(), operator, "stage-plan", assembly)
                self.assertEqual(cli._stage_release.await_args.kwargs["components"][0]["name"], expected)

    @mock.patch.dict("os.environ", {"QUAY_AUTH_FILE": "/path/to/auth.json"})
    @mock.patch("doozerlib.backend.konflux_fbc.util.oc_image_extract_async")
    @mock.patch("doozerlib.cli.images_konflux.get_referenced_images")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    async def test_stage_release_creates_snapshot_with_csv_version_default_tags(
        self, mock_db_class, mock_get_refs, mock_extract
    ):
        client = self._mock_konflux_client({"type": "Released", "status": "True", "reason": "Succeeded"})
        runtime = self._make_runtime(product="rhacm2", version_str="2.16.0", major=4, minor=21)
        operator = self._operator_record("operator-a")
        self._prepare_run(runtime, [operator.name], records=[operator])
        cli = self._make_cli(runtime)
        bundle_build = self._ref("bundle-comp")
        bundle_build.image_pullspec = "quay.io/example/bundle@sha256:abcd"
        mock_get_refs.return_value = [self._ref("operator-a-component"), self._ref("operand-comp")]

        async def bundle_builds(**kwargs):
            yield bundle_build

        async def extract(pullspec, *, path_specs, registry_config):
            self.assertEqual(pullspec, bundle_build.image_pullspec)
            self.assertEqual(registry_config, "/path/to/auth.json")
            [path_spec] = path_specs
            manifests_dir, destination = path_spec.split(":", 1)
            self.assertEqual(manifests_dir, "manifests/")
            Path(destination, "operator.clusterserviceversion.yaml").write_text(
                "spec:\n  version: 2.16.7-rc.1+build.9\n"
            )

        cli._db_for_bundles.search_builds_by_fields = mock.Mock(side_effect=bundle_builds)
        mock_extract.side_effect = extract
        url = await cli._stage_release_operator(
            konflux_client=client,
            record=operator,
            release_plan_name="acm-advisory-stage-2-16",
            assembly="stream",
        )

        self.assertEqual(url, "https://konflux/url")
        self.assertEqual(
            cli._db_for_bundles.search_builds_by_fields.call_args.kwargs["where"]["operator_nvr"], operator.nvr
        )
        mock_extract.assert_awaited_once()
        self.assertEqual([c.args[0]["kind"] for c in client._create.call_args_list], ["Snapshot", "Release"])
        snapshot = client._create.call_args_list[0].args[0]
        self.assertEqual(
            [c["name"] for c in snapshot["spec"]["components"]],
            ["bundle-comp", "operand-comp", "operator-a-component"],
        )
        self.assertEqual(snapshot["metadata"]["labels"]["release.appstudio.openshift.io/auto-release"], "false")
        # Names are generated server-side so two operators cannot collide on a truncated label
        self.assertNotIn("name", snapshot["metadata"])
        self.assertTrue(snapshot["metadata"]["generateName"].startswith("fbc-ri-stage-rhacm2-2-16-operator-a-"))
        release = client._create.call_args_list[1].args[0]
        self.assertEqual(release["spec"]["releasePlan"], "acm-advisory-stage-2-16")
        self.assertEqual(
            release["spec"]["data"],
            {"mapping": {"defaults": {"tags": ["v2.16.7-rc.1_build.9", "2.16.7-rc.1_build.9"]}}},
        )
        self.assertEqual(release["metadata"]["annotations"]["art.redhat.com/operator-nvr"], "operator-a-1-1")
        client.wait_for_release.assert_awaited_once_with("release-xyz")

    @mock.patch("doozerlib.cli.images_konflux.load_csv_from_bundle")
    @mock.patch("doozerlib.cli.images_konflux.get_referenced_images")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxClient")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    @mock.patch("doozerlib.cli.images_konflux.resolve_konflux_fbc_stage_release_plan")
    async def test_run_uses_configured_tags_with_release_plan_override(
        self, mock_resolve, mock_db_class, mock_client_cls, mock_get_refs, mock_load_csv
    ):
        client = self._mock_konflux_client({"type": "Released", "status": "True", "reason": "Succeeded"})
        mock_client_cls.from_kubeconfig.return_value = client
        runtime = self._make_runtime(product="rhacm2", version_str="2.16.0", major=4, minor=21)
        [operator] = self._prepare_run(runtime, ["operator-a"])
        mock_get_refs.return_value = [self._ref("operator-a-component")]

        async def bundle_builds(**kwargs):
            yield self._ref("bundle-comp")

        cli = self._make_cli(runtime, operator_nvrs=(operator.nvr,), stage_release_plan="custom-stage")
        cli._db_for_bundles.search_builds_by_fields = bundle_builds
        await cli.run()

        mock_resolve.assert_not_called()
        mock_load_csv.assert_not_awaited()
        release = client._create.call_args_list[1].args[0]
        self.assertEqual(release["spec"], {"releasePlan": "custom-stage", "snapshot": "snapshot-xyz"})

    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    async def test_stage_release_raises_when_release_fails(self, mock_db_class):
        client = self._mock_konflux_client(
            {"type": "Released", "status": "False", "reason": "Failed", "message": "managed pipeline blew up"}
        )
        cli = self._make_cli(self._make_runtime(product="rhacm2", version_str="2.16.0", major=4, minor=21))

        with self.assertRaisesRegex(RuntimeError, "managed pipeline blew up"):
            await cli._stage_release(
                konflux_client=client,
                components=[self._component("comp-a", "img-a")],
                release_plan_name="acm-advisory-stage-2-16",
                group="rhacm2-2.16",
                assembly="stream",
                operator_name="operator-a",
                operator_nvr="operator-a-1-1",
            )

    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    async def test_stage_release_raises_when_release_is_still_progressing(self, mock_db_class):
        client = self._mock_konflux_client(
            {"type": "Released", "status": "False", "reason": "Progressing", "message": "release is running"}
        )
        cli = self._make_cli(self._make_runtime(product="rhacm2", version_str="2.16.0", major=4, minor=21))

        with self.assertRaisesRegex(RuntimeError, "Progressing"):
            await cli._stage_release(
                konflux_client=client,
                components=[self._component("comp-a", "img-a")],
                release_plan_name="acm-advisory-stage-2-16",
                group="rhacm2-2.16",
                assembly="stream",
                operator_name="operator-a",
                operator_nvr="operator-a-1-1",
            )

    @mock.patch("doozerlib.cli.images_konflux.load_csv_from_bundle")
    @mock.patch("doozerlib.cli.images_konflux.get_referenced_images")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxClient")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    @mock.patch("doozerlib.cli.images_konflux.resolve_konflux_fbc_stage_release_plan")
    async def test_run_creates_one_release_per_operator(
        self, mock_resolve, mock_db_class, mock_client_cls, mock_get_refs, mock_load_csv
    ):
        """Two operators sharing an operand get one Release each; the shared operand is in both."""
        mock_resolve.return_value = "acm-advisory-stage-2-16"
        runtime = self._make_runtime(product="rhacm2", version_str="2.16.0", major=4, minor=21)
        self._prepare_run(runtime, ["operator-a", "operator-b"])
        mock_load_csv.side_effect = [{"spec": {"version": "2.16.1"}}, {"spec": {"version": "2.16.2"}}]

        mock_get_refs.side_effect = [
            [self._ref("operator-a-component"), self._ref("comp-shared")],
            [self._ref("operator-b-component"), self._ref("comp-shared")],
        ]

        async def _bundle_builds(*args, **kwargs):
            yield self._ref("bundle-comp")

        cli = self._make_cli(runtime, operator_nvrs=("operator-a-1-1", "operator-b-1-1"))
        cli._db_for_bundles.search_builds_by_fields = _bundle_builds
        cli._stage_release = mock.AsyncMock(return_value="https://konflux/url")

        await cli.run()

        self.assertEqual(cli._stage_release.await_count, 2)
        first, second = cli._stage_release.await_args_list
        # The bundle build itself is included alongside the operator + operand images
        self.assertEqual(
            [c["name"] for c in first.kwargs["components"]], ["bundle-comp", "comp-shared", "operator-a-component"]
        )
        self.assertEqual(first.kwargs["operator_nvr"], "operator-a-1-1")
        self.assertEqual(
            [c["name"] for c in second.kwargs["components"]], ["bundle-comp", "comp-shared", "operator-b-component"]
        )
        self.assertEqual(second.kwargs["operator_nvr"], "operator-b-1-1")
        self.assertEqual(
            first.kwargs["release_data"],
            {"mapping": {"defaults": {"tags": ["v2.16.1", "2.16.1"]}}},
        )
        self.assertEqual(
            second.kwargs["release_data"],
            {"mapping": {"defaults": {"tags": ["v2.16.2", "2.16.2"]}}},
        )

        statuses = [call.kwargs["status"] for call in runtime.record_logger.add_record.call_args_list]
        self.assertEqual(statuses, [0, 0])

    @mock.patch("doozerlib.cli.images_konflux.load_csv_from_bundle")
    @mock.patch("doozerlib.cli.images_konflux.get_referenced_images")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxClient")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    @mock.patch("doozerlib.cli.images_konflux.resolve_konflux_fbc_stage_release_plan")
    async def test_run_continues_after_invalid_csv_version(
        self, mock_resolve, mock_db_class, mock_client_cls, mock_get_refs, mock_load_csv
    ):
        mock_resolve.return_value = "acm-advisory-stage-2-16"
        runtime = self._make_runtime(product="rhacm2", version_str="2.16.0", major=4, minor=21)
        self._prepare_run(runtime, ["operator-a", "operator-b"])
        mock_load_csv.side_effect = [{"spec": {"version": "invalid"}}, {"spec": {"version": "2.16.2"}}]
        mock_get_refs.return_value = [self._ref("operator-b-component")]

        async def _bundle_builds(*args, **kwargs):
            bundle_build = self._ref("bundle-comp")
            bundle_build.nvr = "bundle-comp-2.16.0.1.p2-1"
            yield bundle_build

        cli = self._make_cli(runtime, operator_nvrs=("operator-a-1-1", "operator-b-1-1"))
        cli._db_for_bundles.search_builds_by_fields = _bundle_builds
        cli._stage_release = mock.AsyncMock(return_value="https://konflux/url")

        with self.assertRaisesRegex(DoozerFatalError, "operator-a-1-1"):
            await cli.run()

        cli._stage_release.assert_awaited_once()
        self.assertEqual(cli._stage_release.await_args.kwargs["operator_nvr"], "operator-b-1-1")
        records = [call.kwargs for call in runtime.record_logger.add_record.call_args_list]
        self.assertEqual(
            [(r["operator_nvr"], r["status"]) for r in records], [("operator-a-1-1", 1), ("operator-b-1-1", 0)]
        )
        self.assertIn("Cannot read CSV version from bundle bundle-comp-2.16.0.1.p2-1", records[0]["message"])

    @mock.patch("doozerlib.cli.images_konflux.load_csv_from_bundle")
    @mock.patch("doozerlib.cli.images_konflux.get_referenced_images")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxClient")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxDb")
    @mock.patch("doozerlib.cli.images_konflux.resolve_konflux_fbc_stage_release_plan")
    async def test_run_records_operator_with_missing_build_record(
        self, mock_resolve, mock_db_class, mock_client_cls, mock_get_refs, mock_load_csv
    ):
        """An NVR with no build record fails only itself; the others are still stage-released."""
        mock_resolve.return_value = "ocp-advisory-stage-5-0"
        runtime = self._make_runtime(product="ocp", major=5, minor=0, group="openshift-5.0")
        self._prepare_run(runtime, ["operator-b"], records=[None, self._operator_record("operator-b")])

        mock_get_refs.side_effect = [[self._ref("comp-b")]]

        async def _bundle_builds(*args, **kwargs):
            yield self._ref("bundle-comp")

        cli = self._make_cli(runtime, operator_nvrs=("operator-a-1-1", "operator-b-1-1"))
        cli._db_for_bundles.search_builds_by_fields = _bundle_builds
        cli._stage_release = mock.AsyncMock(return_value="https://konflux/url")

        with self.assertRaisesRegex(DoozerFatalError, "operator-a-1-1"):
            await cli.run()

        # strict=False keeps a missing NVR from taking down the whole command
        self.assertFalse(runtime.konflux_db.get_build_records_by_nvrs.await_args.kwargs["strict"])
        mock_load_csv.assert_not_awaited()
        cli._stage_release.assert_awaited_once()
        self.assertEqual(cli._stage_release.await_args.kwargs["operator_nvr"], "operator-b-1-1")
        self.assertIsNone(cli._stage_release.await_args.kwargs["release_data"])
        records = [call.kwargs for call in runtime.record_logger.add_record.call_args_list]
        self.assertEqual(
            [(r["operator_nvr"], r["status"]) for r in records], [("operator-a-1-1", 1), ("operator-b-1-1", 0)]
        )


class TestKonfluxBuildCliStandaloneStageRelease(unittest.IsolatedAsyncioTestCase):
    """Tests for standalone image stage release triggered after a successful build.

    After refactoring, ``_stage_release_standalone_image`` delegates Snapshot/Release/wait
    to :class:`~doozerlib.backend.base_image_handler.BaseImageHandler` instead of duplicating
    that logic inline.  Tests mock the handler rather than a raw KonfluxClient.
    """

    def _make_image_meta(self, name, stage_release=False):
        meta = mock.Mock()
        meta.distgit_key = name
        meta.config = Model({"konflux": {"stage_release": stage_release}} if stage_release else {})
        return meta

    def _make_build_record(self, name):
        record = mock.Mock(spec=KonfluxBuildRecord)
        record.name = name
        record.nvr = f"{name}-1.0.0-1"
        record.rebase_repo_url = "https://github.com/example/repo"
        record.rebase_commitish = "abc123"
        record.image_pullspec = f"quay.io/example/{name}@sha256:deadbeef"
        record.get_konflux_component_name.return_value = f"group-{name}"
        return record

    def _make_build_cli(self, runtime):
        return KonfluxBuildCli(
            runtime=runtime,
            konflux_kubeconfig="/path/to/kubeconfig",
            konflux_context="test-context",
            konflux_namespace="test-namespace",
            image_repo="test-repo",
            registry_auth_file="/path/to/auth",
            skip_checks=False,
            dry_run=False,
            plr_template="test-template",
            build_priority="auto",
        )

    def _make_runtime(self, *, product="openshift-logging", version_str="", major=6, minor=6, group="logging-6.6"):
        runtime = mock.Mock(spec=Runtime)
        runtime.assembly = "stream"
        runtime.product = product
        runtime.group = group
        runtime.konflux_db = mock.Mock()
        runtime.konflux_db.bind = mock.Mock()
        runtime.record_logger = mock.Mock()
        gc_data = {"vars": {"MAJOR": major, "MINOR": minor}}
        if version_str:
            gc_data["version"] = version_str
        runtime.group_config = Model(gc_data)
        return runtime

    @mock.patch("doozerlib.cli.images_konflux.resolve_konflux_fbc_stage_release_plan")
    async def test_trigger_standalone_stage_releases_skips_when_no_release_plan(self, mock_resolve):
        """If no release plan is configured for the product, skip silently."""
        mock_resolve.return_value = None
        runtime = self._make_runtime()
        cli = self._make_build_cli(runtime)
        meta = self._make_image_meta("eventrouter", stage_release=True)

        await cli._trigger_standalone_stage_releases([meta], {"eventrouter": "eventrouter-1.0.0-1"})

        mock_resolve.assert_called_once_with("openshift-logging", 6, 6)

    @mock.patch("doozerlib.cli.images_konflux.BaseImageHandler")
    async def test_stage_release_standalone_image_delegates_to_handler(self, mock_handler_cls):
        """Verify that BaseImageHandler methods are called for snapshot/release/wait."""
        runtime = self._make_runtime()
        build_record = self._make_build_record("eventrouter")
        runtime.konflux_db.get_latest_build = mock.AsyncMock(return_value=build_record)

        # Mock the handler instance
        mock_handler = mock.Mock()
        mock_handler._build_component_from_snapshot_input = mock.Mock(
            return_value={"name": "group-eventrouter", "containerImage": build_record.image_pullspec}
        )
        mock_handler._snapshot_from_component = mock.AsyncMock(return_value="snapshot-xyz")
        mock_handler._create_release_from_snapshot = mock.AsyncMock(return_value=("release-xyz", "https://konflux/url"))
        mock_handler._wait_for_release_completion = mock.AsyncMock(return_value=True)
        mock_handler_cls.return_value = mock_handler

        cli = self._make_build_cli(runtime)
        meta = self._make_image_meta("eventrouter", stage_release=True)

        release_url = await cli._stage_release_standalone_image(
            meta, "logging-advisory-stage-auto-6-6", "eventrouter-1.0.0-1"
        )

        self.assertEqual(release_url, "https://konflux/url")

        # Build record was looked up by exact NVR (not by name/group/assembly)
        runtime.konflux_db.get_latest_build.assert_awaited_once_with(
            nvr="eventrouter-1.0.0-1",
            outcome=KonfluxBuildOutcome.SUCCESS,
            exclude_large_columns=True,
        )

        # Handler was created with overrides
        mock_handler_cls.assert_called_once_with(
            runtime,
            dry_run=False,
            release_plan_name="logging-advisory-stage-auto-6-6",
            application_name=mock.ANY,
            namespace="test-namespace",
            kubeconfig="/path/to/kubeconfig",
            context="test-context",
        )

        # Snapshot was created with auto-release=false label
        mock_handler._snapshot_from_component.assert_awaited_once()
        snapshot_call_kwargs = mock_handler._snapshot_from_component.call_args.kwargs
        self.assertEqual(
            snapshot_call_kwargs["extra_labels"],
            {"release.appstudio.openshift.io/auto-release": "false"},
        )

        # Release was created with standalone-image-stage-release kind annotation
        mock_handler._create_release_from_snapshot.assert_awaited_once()
        release_call_kwargs = mock_handler._create_release_from_snapshot.call_args.kwargs
        self.assertEqual(
            release_call_kwargs["extra_annotations"],
            {"art.redhat.com/kind": "standalone-image-stage-release"},
        )

        # Wait was called
        mock_handler._wait_for_release_completion.assert_awaited_once_with("release-xyz")

    @mock.patch("doozerlib.cli.images_konflux.BaseImageHandler")
    async def test_stage_release_standalone_image_returns_none_on_failure(self, mock_handler_cls):
        """A stage release failure logs but returns None instead of raising."""
        runtime = self._make_runtime()
        build_record = self._make_build_record("eventrouter")
        runtime.konflux_db.get_latest_build = mock.AsyncMock(return_value=build_record)

        mock_handler = mock.Mock()
        mock_handler._build_component_from_snapshot_input = mock.Mock(
            return_value={"name": "group-eventrouter", "containerImage": build_record.image_pullspec}
        )
        mock_handler._snapshot_from_component = mock.AsyncMock(return_value="snapshot-xyz")
        mock_handler._create_release_from_snapshot = mock.AsyncMock(return_value=("release-xyz", "https://konflux/url"))
        # Release did not complete successfully
        mock_handler._wait_for_release_completion = mock.AsyncMock(return_value=False)
        mock_handler_cls.return_value = mock_handler

        cli = self._make_build_cli(runtime)
        meta = self._make_image_meta("eventrouter", stage_release=True)

        result = await cli._stage_release_standalone_image(
            meta, "logging-advisory-stage-auto-6-6", "eventrouter-1.0.0-1"
        )

        # Failure is swallowed — not raised
        self.assertIsNone(result)

    @mock.patch("doozerlib.cli.images_konflux.resolve_konflux_fbc_stage_release_plan")
    async def test_stage_release_standalone_image_returns_none_when_no_build_record(self, mock_resolve):
        """If no successful build record exists, skip gracefully."""
        runtime = self._make_runtime()
        runtime.konflux_db.get_latest_build = mock.AsyncMock(return_value=None)

        cli = self._make_build_cli(runtime)
        meta = self._make_image_meta("eventrouter", stage_release=True)

        result = await cli._stage_release_standalone_image(
            meta, "logging-advisory-stage-auto-6-6", "eventrouter-1.0.0-1"
        )

        self.assertIsNone(result)
        # Verify lookup was by exact NVR
        runtime.konflux_db.get_latest_build.assert_awaited_once_with(
            nvr="eventrouter-1.0.0-1",
            outcome=KonfluxBuildOutcome.SUCCESS,
            exclude_large_columns=True,
        )

    @mock.patch("doozerlib.cli.images_konflux.resolve_konflux_fbc_stage_release_plan")
    async def test_trigger_standalone_stage_releases_uses_product_version(self, mock_resolve):
        """Product version is resolved from group name (primary) or vars.MAJOR/MINOR (fallback)."""
        mock_resolve.return_value = None

        # Layered product: group name 'logging-6.6' extracts (6, 6)
        runtime_layered = self._make_runtime(
            product="openshift-logging", version_str="6.6.0", major=4, minor=21, group="logging-6.6"
        )
        cli = self._make_build_cli(runtime_layered)
        await cli._trigger_standalone_stage_releases([self._make_image_meta("img")], {"img": "img-1.0.0-1"})
        mock_resolve.assert_called_with("openshift-logging", 6, 6)

        mock_resolve.reset_mock()

        # OCP group: group name 'openshift-5.0' extracts (5, 0)
        runtime_ocp = self._make_runtime(product="ocp", major=5, minor=0, group="openshift-5.0")
        cli = self._make_build_cli(runtime_ocp)
        await cli._trigger_standalone_stage_releases([self._make_image_meta("img")], {"img": "img-1.0.0-1"})
        mock_resolve.assert_called_with("ocp", 5, 0)

    async def test_stage_release_config_flag_defaults_to_false(self):
        """Missing konflux.stage_release config must be falsy (default is no stage release)."""
        meta_with_flag = self._make_image_meta("eventrouter", stage_release=True)
        meta_without_flag = self._make_image_meta("some-image", stage_release=False)

        self.assertTrue(meta_with_flag.config.konflux.stage_release)
        self.assertFalse(meta_without_flag.config.konflux.stage_release)

    @mock.patch("doozerlib.cli.images_konflux.BaseImageHandler")
    async def test_stage_release_standalone_image_dry_run(self, mock_handler_cls):
        """In dry-run mode, handler methods handle dry-run internally; result is returned."""
        runtime = self._make_runtime()
        build_record = self._make_build_record("eventrouter")
        runtime.konflux_db.get_latest_build = mock.AsyncMock(return_value=build_record)

        mock_handler = mock.Mock()
        mock_handler._build_component_from_snapshot_input = mock.Mock(
            return_value={"name": "group-eventrouter", "containerImage": build_record.image_pullspec}
        )
        # In dry-run, handler methods return synthetic results
        mock_handler._snapshot_from_component = mock.AsyncMock(return_value="dry-run-snapshot")
        mock_handler._create_release_from_snapshot = mock.AsyncMock(
            return_value=("dry-run-release", "https://dry-run.invalid")
        )
        mock_handler._wait_for_release_completion = mock.AsyncMock(return_value=True)
        mock_handler_cls.return_value = mock_handler

        cli = self._make_build_cli(runtime)
        cli.dry_run = True
        meta = self._make_image_meta("eventrouter", stage_release=True)

        result = await cli._stage_release_standalone_image(
            meta, "logging-advisory-stage-auto-6-6", "eventrouter-1.0.0-1"
        )

        self.assertEqual(result, "https://dry-run.invalid")
        # Handler was created with dry_run=True
        mock_handler_cls.assert_called_once_with(
            runtime,
            dry_run=True,
            release_plan_name="logging-advisory-stage-auto-6-6",
            application_name=mock.ANY,
            namespace="test-namespace",
            kubeconfig="/path/to/kubeconfig",
            context="test-context",
        )

    @mock.patch("doozerlib.cli.images_konflux.BaseImageHandler")
    async def test_stage_release_standalone_image_returns_none_on_snapshot_failure(self, mock_handler_cls):
        """If snapshot creation fails, return None without attempting release."""
        runtime = self._make_runtime()
        build_record = self._make_build_record("eventrouter")
        runtime.konflux_db.get_latest_build = mock.AsyncMock(return_value=build_record)

        mock_handler = mock.Mock()
        mock_handler._build_component_from_snapshot_input = mock.Mock(
            return_value={"name": "group-eventrouter", "containerImage": build_record.image_pullspec}
        )
        mock_handler._snapshot_from_component = mock.AsyncMock(return_value=None)
        mock_handler_cls.return_value = mock_handler

        cli = self._make_build_cli(runtime)
        meta = self._make_image_meta("eventrouter", stage_release=True)

        result = await cli._stage_release_standalone_image(
            meta, "logging-advisory-stage-auto-6-6", "eventrouter-1.0.0-1"
        )

        self.assertIsNone(result)
        mock_handler._create_release_from_snapshot.assert_not_called()


class TestKonfluxBuildPostBuildWiring(unittest.IsolatedAsyncioTestCase):
    """The build command delegates post-build callback assembly to the registry factory."""

    def setUp(self):
        patcher = mock.patch(
            'doozerlib.cli.images_konflux.load_build_priority_policy',
            new_callable=mock.AsyncMock,
            return_value=BuildPriorityPolicy(),
        )
        self.policy_loader = patcher.start()
        self.addCleanup(patcher.stop)

    @mock.patch("doozerlib.cli.images_konflux.asyncio.sleep", new_callable=mock.AsyncMock)
    @mock.patch("doozerlib.cli.images_konflux.build_post_build_callbacks")
    @mock.patch("doozerlib.cli.images_konflux.KonfluxImageBuilder")
    @mock.patch("doozerlib.cli.images_konflux.trace.get_current_span")
    async def test_run_delegates_to_build_post_build_callbacks(
        self, mock_get_span, mock_builder_cls, mock_build_callbacks, _mock_sleep
    ):
        mock_get_span.return_value = mock.Mock()

        leaf_a = mock.Mock()
        leaf_a.distgit_key = "leaf-a"
        leaf_a.config = Model({})
        leaf_a.should_trigger_base_image_release.return_value = False

        runtime = mock.Mock(spec=Runtime)
        runtime.working_dir = "/tmp"
        runtime.group = "test-group"
        runtime.assembly = "test"
        runtime.variant = BuildVariant.OCP
        runtime.product = "ocp"
        runtime.source_resolver = mock.Mock(spec=SourceResolver)
        runtime.konflux_db = mock.Mock()
        runtime.konflux_db.bind = mock.Mock()
        runtime.ordered_image_metas.return_value = [leaf_a]
        runtime.exclude = ()
        runtime.group_config = Model({})
        runtime.record_logger = mock.Mock()
        runtime.logger = mock.Mock()

        sentinel_callbacks = {"rhcos_node_image": mock.Mock()}
        mock_build_callbacks.return_value = sentinel_callbacks

        async def build_side_effect(meta, **kwargs):
            return ("nvr", "plr-name", {})

        mock_builder = mock.Mock()
        mock_builder.build = mock.AsyncMock(side_effect=build_side_effect)
        mock_builder.validate_custom_integration_test_scenarios = mock.AsyncMock()
        mock_builder._konflux_client.ensure_git_auth_secret = mock.AsyncMock(return_value="test-secret")
        mock_builder._konflux_client.token_refresh_loop = mock.AsyncMock()
        mock_builder._konflux_client.delete_git_auth_secret = mock.AsyncMock()
        mock_builder._konflux_client.cleanup_stale_git_auth_secrets = mock.AsyncMock()
        mock_builder_cls.return_value = mock_builder

        cli = KonfluxBuildCli(
            runtime=runtime,
            konflux_kubeconfig="/path/to/kubeconfig",
            konflux_context="test-context",
            konflux_namespace="test-namespace",
            image_repo="test-repo",
            registry_auth_file="/path/to/auth",
            skip_checks=False,
            dry_run=False,
            plr_template="test-template",
            build_priority="auto",
        )

        await cli.run()

        # The factory is invoked once with the selected metas, the runtime, and the skip flag.
        mock_build_callbacks.assert_called_once_with(metas=[leaf_a], runtime=runtime, skip=False)
        # And its result is forwarded verbatim to the image builder config.
        config = mock_builder_cls.call_args.kwargs["config"]
        self.assertIs(config.post_build_callbacks, sentinel_callbacks)


class TestKonfluxBuildCliBuildArgs(unittest.TestCase):
    """Tests for the --build-arg override of beta:images:konflux:build."""

    def _make_cli(self, build_args):
        return KonfluxBuildCli(
            runtime=mock.Mock(spec=Runtime),
            konflux_kubeconfig=None,
            konflux_context=None,
            konflux_namespace="test-namespace",
            image_repo="test-repo",
            registry_auth_file=None,
            skip_checks=False,
            dry_run=True,
            plr_template="test-template",
            build_priority="auto",
            build_args=build_args,
        )

    def test_valid_build_args_are_parsed_into_a_dict(self):
        cli = self._make_cli(("RELEASE_VERSION=4.22.18", "DIGEST_MULTI=sha256:abc", "EMPTY="))
        self.assertEqual(cli.build_args, {"RELEASE_VERSION": "4.22.18", "DIGEST_MULTI": "sha256:abc", "EMPTY": ""})

    def test_no_build_args_by_default(self):
        cli = self._make_cli(())
        self.assertEqual(cli.build_args, {})

    def test_repeated_key_overrides_by_key(self):
        cli = self._make_cli(("RELEASE_VERSION=4.22.18", "RELEASE_VERSION=4.22.19"))
        self.assertEqual(cli.build_args, {"RELEASE_VERSION": "4.22.19"})

    def test_build_arg_without_equals_is_rejected(self):
        with self.assertRaises(click.BadParameter) as ctx:
            self._make_cli(("RELEASE_VERSION",))
        self.assertIn("KEY=VALUE", str(ctx.exception))

    def test_build_arg_flag_is_repeatable_on_the_command(self):
        from doozerlib.cli.images_konflux import images_konflux_build

        option = next(p for p in images_konflux_build.params if p.name == "build_args")
        self.assertEqual(option.opts, ["--build-arg"])
        self.assertTrue(option.multiple)


class TestBundlePriorityOptions(unittest.TestCase):
    def test_background_release_and_emergency_priorities(self):
        for options, expected in (([], None), (['--build-priority=2'], '2'), (['--build-priority=1'], '1')):
            with self.subTest(expected=expected):
                with images_konflux_bundle.make_context('bundle', options, obj=mock.Mock(local=False)) as context:
                    self.assertEqual(context.params['build_priority'], expected)

    def test_rejects_invalid_priorities(self):
        for priority in ('0', '11', 'auto'):
            with self.subTest(priority=priority):
                with self.assertRaises(click.BadParameter):
                    images_konflux_bundle.make_context('bundle', [f'--build-priority={priority}'])
