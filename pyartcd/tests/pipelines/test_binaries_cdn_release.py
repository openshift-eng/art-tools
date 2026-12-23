import hashlib
import os
import tempfile
from pathlib import Path
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, patch

from gitlab.exceptions import GitlabGetError
from pyartcd.cli import cli
from pyartcd.pipelines import binaries_cdn_release as icr
from pyartcd.pipelines.binaries_cdn_release import (
    BINARIES,
    BinariesCdnReleasePipeline,
    binaries_cdn_enabled,
    cgw_version_name,
    parse_binary_dockerfile_arg_defaults,
    parse_binary_dockerfile_parents,
    release_build_arg_overrides,
    rpa_component_cgw_targets,
)

from pyartcd import constants

ARCHES = {"x86_64": "amd64", "aarch64": "arm64", "ppc64le": "ppc64le", "s390x": "s390x"}
PREFIX_TAG = {"inst": "installer", "art": "installer-artifacts", "bm": "baremetal-installer"}


def _digest(arch: str, tag: str) -> str:
    return "sha256:" + hashlib.sha256(f"{arch}/{tag}".encode()).hexdigest()


EXPECTED_PARENTS = {arch: {tag: _digest(arch, tag) for tag in PREFIX_TAG.values()} for arch in ARCHES}

REBASED_DOCKERFILE = (
    "\n".join(
        f"FROM --platform=linux/{goarch} quay.io/redhat-user-workloads/ocp-art-tenant/art-images@"
        f"{EXPECTED_PARENTS[arch][tag]} AS {prefix}_{goarch}"
        for prefix, tag in PREFIX_TAG.items()
        for arch, goarch in ARCHES.items()
    )
    + "\nARG RELEASE_VERSION=4.22.18\n"
    + "FROM art_amd64 AS packer\nRUN bash /work/package.sh\nFROM registry.redhat.io/rhel9-8-els/rhel-minimal:latest\n"
)


def _attestation(build_args=None, build_args_file="", pipeline_build_args=None, pipeline_build_args_file=""):
    task = {"name": "build-images", "invocation": {"parameters": {}}}
    if build_args is not None:
        task["invocation"]["parameters"]["BUILD_ARGS"] = build_args
    if build_args_file:
        task["invocation"]["parameters"]["BUILD_ARGS_FILES"] = [build_args_file]
    pipeline_params = {}
    if pipeline_build_args is not None:
        pipeline_params["build-args"] = pipeline_build_args
    if pipeline_build_args_file:
        pipeline_params["build-args-file"] = pipeline_build_args_file
    return {
        "predicateType": "https://slsa.dev/provenance/v0.2",
        "predicate": {
            "invocation": {"parameters": pipeline_params},
            "buildConfig": {"tasks": [task]},
        },
    }


CLEAN_ATTESTATION = _attestation(build_args=[], pipeline_build_args=[])

RPA_TEMPLATE = """---
kind: ReleasePlanAdmission
metadata:
  name: ocp-art-binaries-prod-4-22
spec:
  data:
    mapping:
      components:
        - name: ose-4-22-openshift-install-binaries
          contentGateway:
            productName: "RHOSE - OpenShift Installer"
            productCode: "openshift-install"
            productVersionName: "{version}"
"""

OPM_COMPONENT = """        - name: ose-4-22-opm-binaries
          contentGateway:
            productName: "RHOSE - opm"
            productCode: "opm"
            productVersionName: "{version}"
"""


def _runtime(working_dir: str, dry_run: bool = False):
    runtime = MagicMock()
    runtime.dry_run = dry_run
    runtime.working_dir = Path(working_dir)
    runtime.doozer_working = os.path.join(working_dir, "doozer_working")
    return runtime


def _pipeline(working_dir: str, client_type: str = "ocp", **kwargs) -> BinariesCdnReleasePipeline:
    return BinariesCdnReleasePipeline(
        runtime=_runtime(working_dir, kwargs.pop("dry_run", False)),
        binary=kwargs.pop("binary", "openshift-install"),
        version=kwargs.pop("version", "4.22"),
        assembly="4.22.18",
        release_name=kwargs.pop("release_name", "4.22.18"),
        client_type=client_type,
        **kwargs,
    )


class TestHelpers(TestCase):
    def test_cgw_version_name_is_major_minor_for_every_client_type(self):
        for client_type in ("ocp", "ocp-dev-preview"):
            with self.subTest(client_type=client_type):
                self.assertEqual(cgw_version_name("4.22", client_type), "4.22")

    def test_rpa_component_cgw_targets(self):
        rpa = RPA_TEMPLATE.format(version="4.22")
        install = "ose-4-22-openshift-install-binaries"
        self.assertEqual(rpa_component_cgw_targets(rpa, install), [("openshift-install", "4.22")])
        self.assertEqual(rpa_component_cgw_targets(rpa, "ose-4-22-opm-binaries"), [])
        self.assertEqual(rpa_component_cgw_targets("spec: {}\n", install), [])
        both = rpa + OPM_COMPONENT.format(version="4.22")
        self.assertEqual(rpa_component_cgw_targets(both, "ose-4-22-opm-binaries"), [("opm", "4.22")])
        self.assertEqual(rpa_component_cgw_targets(both, install), [("openshift-install", "4.22")])

    def test_rpa_component_cgw_targets_unquoted_version_never_matches_str(self):
        rpa = RPA_TEMPLATE.replace('productVersionName: "{version}"', 'productVersionName: {version}').format(
            version="4.20"
        )
        install = "ose-4-22-openshift-install-binaries"
        targets = rpa_component_cgw_targets(rpa, install)
        self.assertEqual(targets, [("openshift-install", 4.2)])
        self.assertNotEqual(targets, [("openshift-install", "4.20")])

    def test_parse_binary_dockerfile_parents_reads_all_twelve_parents(self):
        self.assertEqual(parse_binary_dockerfile_parents(REBASED_DOCKERFILE, PREFIX_TAG), EXPECTED_PARENTS)

    def test_parse_binary_dockerfile_parents_ignores_stages_of_other_prefixes(self):
        extra = f"FROM --platform=linux/amd64 quay.io/x/y@{_digest('x86_64', 'cli')} AS cli_amd64\n"
        self.assertEqual(parse_binary_dockerfile_parents(extra + REBASED_DOCKERFILE, PREFIX_TAG), EXPECTED_PARENTS)

    def test_parse_binary_dockerfile_parents_rejects_platform_stage_mismatch(self):
        bad = f"FROM --platform=linux/arm64 quay.io/x/y@{_digest('x86_64', 'installer')} AS inst_amd64\n"
        with self.assertRaises(ValueError):
            parse_binary_dockerfile_parents(bad, PREFIX_TAG)

    def test_verify_parents_fails_on_mismatch(self):
        wrong = {arch: dict(tags) for arch, tags in EXPECTED_PARENTS.items()}
        wrong["s390x"]["installer"] = "sha256:" + "0" * 64
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            pipeline.verify_parents(REBASED_DOCKERFILE, EXPECTED_PARENTS)
            with self.assertRaises(RuntimeError):
                pipeline.verify_parents(REBASED_DOCKERFILE, wrong)

    def test_parse_binary_dockerfile_arg_defaults_reads_consistent_values(self):
        text = "ARG RELEASE_VERSION=4.22.18\nFROM a AS b\nARG RELEASE_VERSION=4.22.18\nARG DIGEST_MULTI=sha256:m\n"
        self.assertEqual(
            parse_binary_dockerfile_arg_defaults(text, ["RELEASE_VERSION", "DIGEST_MULTI"]),
            {"RELEASE_VERSION": "4.22.18", "DIGEST_MULTI": "sha256:m"},
        )
        self.assertEqual(parse_binary_dockerfile_arg_defaults(text, ["DIGEST_X86_64"]), {})

    def test_parse_binary_dockerfile_arg_defaults_rejects_inconsistent_values(self):
        text = "ARG RELEASE_VERSION=4.22.18\nARG RELEASE_VERSION=4.22.17\n"
        with self.assertRaises(ValueError):
            parse_binary_dockerfile_arg_defaults(text, ["RELEASE_VERSION"])

    def test_verify_release_values_passes_when_arg_defaults_match(self):
        with tempfile.TemporaryDirectory() as tmp:
            _pipeline(tmp).verify_release_values(
                "ARG RELEASE_VERSION=4.22.18\nARG DIGEST_MULTI=sha256:m\n",
                ["RELEASE_VERSION=4.22.18", "DIGEST_MULTI=sha256:m"],
            )

    def test_verify_release_values_fails_on_missing_arg(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(RuntimeError):
                _pipeline(tmp).verify_release_values("FROM a AS b\n", ["RELEASE_VERSION=4.22.18"])

    def test_verify_release_values_fails_on_mismatched_value(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(RuntimeError):
                _pipeline(tmp).verify_release_values("ARG RELEASE_VERSION=4.22.17\n", ["RELEASE_VERSION=4.22.18"])

    def test_release_build_arg_overrides_passes_when_build_args_are_empty(self):
        self.assertEqual(release_build_arg_overrides(CLEAN_ATTESTATION, ["RELEASE_VERSION"]), [])

    def test_release_build_arg_overrides_rejects_task_level_override(self):
        attestation = _attestation(build_args=["RELEASE_VERSION=4.22.17"], pipeline_build_args=[])
        self.assertEqual(release_build_arg_overrides(attestation, ["RELEASE_VERSION"]), ["RELEASE_VERSION=4.22.17"])

    def test_release_build_arg_overrides_rejects_pipeline_level_override(self):
        attestation = _attestation(build_args=[], pipeline_build_args=["DIGEST_X86_64=sha256:" + "1" * 64])
        overrides = release_build_arg_overrides(attestation, ["DIGEST_X86_64"])
        self.assertEqual(overrides, ["DIGEST_X86_64=sha256:" + "1" * 64])

    def test_release_build_arg_overrides_ignores_unrelated_keys(self):
        attestation = _attestation(build_args=["SOME_OTHER_ARG=1"], pipeline_build_args=[])
        self.assertEqual(release_build_arg_overrides(attestation, ["RELEASE_VERSION"]), [])

    def test_release_build_arg_overrides_rejects_nonempty_build_args_file(self):
        attestation = _attestation(build_args=[], build_args_file="s3://x/args.env", pipeline_build_args=[])
        overrides = release_build_arg_overrides(attestation, ["RELEASE_VERSION"])
        self.assertEqual(overrides, ["BUILD_ARGS_FILES=s3://x/args.env"])

    def test_release_build_arg_overrides_ignores_empty_build_args_file_default(self):
        attestation = _attestation(build_args=[], pipeline_build_args=[], pipeline_build_args_file="")
        self.assertEqual(release_build_arg_overrides(attestation, ["RELEASE_VERSION"]), [])

    def test_release_build_arg_overrides_rejects_non_v02_predicate(self):
        attestation = _attestation(build_args=[])
        attestation["predicateType"] = "https://slsa.dev/provenance/v1"
        with self.assertRaises(ValueError):
            release_build_arg_overrides(attestation, ["RELEASE_VERSION"])

    def test_release_build_arg_overrides_rejects_missing_tasks(self):
        attestation = {"predicateType": "https://slsa.dev/provenance/v0.2", "predicate": {}}
        with self.assertRaises(ValueError):
            release_build_arg_overrides(attestation, ["RELEASE_VERSION"])

    def test_release_build_arg_overrides_rejects_when_build_args_cannot_be_found(self):
        attestation = {
            "predicateType": "https://slsa.dev/provenance/v0.2",
            "predicate": {
                "invocation": {"parameters": {}},
                "buildConfig": {"tasks": [{"invocation": {"parameters": {}}}]},
            },
        }
        with self.assertRaises(ValueError):
            release_build_arg_overrides(attestation, ["RELEASE_VERSION"])

    def test_binaries_profiles(self):
        self.assertEqual(sorted(BINARIES), sorted(constants.CDN_BINARIES))
        self.assertEqual(BINARIES["openshift-install"].payload_parents, PREFIX_TAG)
        self.assertEqual(BINARIES["openshift-install"].cgw_product, "openshift-install")
        self.assertEqual(BINARIES["opm"].payload_parents, {"ofw": "operator-framework-tools"})
        self.assertEqual(BINARIES["opm"].cgw_product, "opm")

    def test_binaries_cdn_enabled(self):
        self.assertTrue(binaries_cdn_enabled({"binaries": {"cdn": {"enabled": True}}}))
        for config in ({}, {"binaries": None}, {"binaries": {}}, {"binaries": {"cdn": {"enabled": False}}}):
            with self.subTest(config=config):
                self.assertFalse(binaries_cdn_enabled(config))
        self.assertFalse(binaries_cdn_enabled({"cdn_clients": {"enabled": True}}))

    def test_constructor_derives_names_per_client_type(self):
        with tempfile.TemporaryDirectory() as tmp:
            ga = _pipeline(tmp)
            preview = _pipeline(tmp, client_type="ocp-dev-preview", version="5.0", release_name="5.0.0-ec.6")
        self.assertEqual(ga.release_plan_key, "openshift-4-22-binaries")
        self.assertEqual(ga.rpa_names, ["ocp-art-binaries-stage-4-22", "ocp-art-binaries-prod-4-22"])
        self.assertEqual(ga.cgw_version, "4.22")
        self.assertEqual(preview.release_plan_key, "openshift-5-0-binaries-dev-preview")
        self.assertEqual(
            preview.rpa_names, ["ocp-art-binaries-dev-preview-stage-5-0", "ocp-art-binaries-dev-preview-prod-5-0"]
        )
        self.assertEqual(preview.cgw_version, "5.0")

    def test_constructor_rejects_bad_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                _pipeline(tmp, client_type="ocp-nightly")
            with self.assertRaises(ValueError):
                _pipeline(tmp, version="4.22.18")
            with self.assertRaises(ValueError):
                _pipeline(tmp, binary="not-a-binary")

    def test_constructor_rejects_release_names_outside_the_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name in ("4.22", "4.2.18", "4.23.1", "4.22.18.1", "latest"):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    _pipeline(tmp, release_name=name)
            self.assertEqual(_pipeline(tmp, release_name="4.22.0-rc.1").release_name, "4.22.0-rc.1")

    def test_cli_command_registered(self):
        self.assertIn("binaries-cdn-release", cli.commands)
        self.assertNotIn("installer-cdn-release", cli.commands)
        params = [p.name for p in cli.commands["binaries-cdn-release"].params]
        self.assertEqual(params[:2], ["binary", "version"])
        self.assertNotIn("skip_cgw_mr", params)
        self.assertNotIn("cgw_mr_timeout_hours", params)


class TestCollectAndBuild(IsolatedAsyncioTestCase):
    def _release_info(self, arch):
        return {
            "digest": f"sha256:{arch}release",
            "metadata": {"version": "4.22.18"},
            "references": {
                "spec": {
                    "tags": [
                        {
                            "name": tag,
                            "from": {"name": f"quay.io/openshift-release-dev/ocp-v4.0-art-dev@{digest}"},
                        }
                        for tag, digest in EXPECTED_PARENTS[arch].items()
                    ]
                    + [{"name": "cli", "from": {"name": "quay.io/x@sha256:cli"}}]
                }
            },
        }

    @patch("pyartcd.pipelines.binaries_cdn_release.oc.get_image_info", new_callable=AsyncMock)
    @patch("pyartcd.pipelines.binaries_cdn_release.oc.get_release_image_info", new_callable=AsyncMock)
    async def test_collect_release_values_all_flavors(self, get_release_image_info, get_image_info):
        get_release_image_info.side_effect = lambda pullspec, **_: self._release_info(pullspec.rsplit("-", 1)[1])
        get_image_info.return_value = [{"listDigest": "sha256:multilist"}]
        with tempfile.TemporaryDirectory() as tmp:
            release_values, parents = await _pipeline(tmp).collect_release_values(list(ARCHES), True)
        self.assertEqual(
            release_values,
            [
                "RELEASE_VERSION=4.22.18",
                "DIGEST_X86_64=sha256:x86_64release",
                "DIGEST_AARCH64=sha256:aarch64release",
                "DIGEST_PPC64LE=sha256:ppc64lerelease",
                "DIGEST_S390X=sha256:s390xrelease",
                "DIGEST_MULTI=sha256:multilist",
            ],
        )
        self.assertEqual(parents, EXPECTED_PARENTS)
        get_image_info.assert_awaited_once()
        self.assertEqual(get_image_info.await_args.args[0], "quay.io/openshift-release-dev/ocp-release:4.22.18-multi")

    @patch("pyartcd.pipelines.binaries_cdn_release.oc.get_image_info", new_callable=AsyncMock)
    @patch("pyartcd.pipelines.binaries_cdn_release.oc.get_release_image_info", new_callable=AsyncMock)
    async def test_collect_hotfix_values_preserves_version_and_encodes_tags(self, release_info, image_info):
        version = "4.22.18+assembly.art26861"
        info = self._release_info("x86_64")
        info["metadata"]["version"] = version
        release_info.return_value = info
        image_info.return_value = [{"listDigest": "sha256:multi"}]
        with tempfile.TemporaryDirectory() as tmp:
            values, parents = await _pipeline(tmp, release_name=version).collect_release_values(["x86_64"], True)
        self.assertEqual(
            values,
            [f"RELEASE_VERSION={version}", "DIGEST_X86_64=sha256:x86_64release", "DIGEST_MULTI=sha256:multi"],
        )
        self.assertEqual(parents, {"x86_64": EXPECTED_PARENTS["x86_64"]})
        self.assertEqual(
            release_info.await_args.args[0],
            "quay.io/openshift-release-dev/ocp-release:4.22.18_assembly.art26861-x86_64",
        )
        self.assertEqual(
            image_info.await_args.args[0],
            "quay.io/openshift-release-dev/ocp-release:4.22.18_assembly.art26861-multi",
        )

    @patch("pyartcd.pipelines.binaries_cdn_release.oc.get_release_image_info", new_callable=AsyncMock)
    async def test_collect_release_values_rejects_wrong_version(self, get_release_image_info):
        info = self._release_info("x86_64")
        info["metadata"]["version"] = "4.22.17"
        get_release_image_info.return_value = info
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                await _pipeline(tmp).collect_release_values(["x86_64"], False)

    @patch("pyartcd.pipelines.binaries_cdn_release.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_binary_configured(self, cmd_gather_async):
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            cmd_gather_async.return_value = (0, '{"binaries": ["openshift-install"]}\n', "")
            self.assertTrue(await pipeline.binary_configured())
            cmd = cmd_gather_async.await_args.args[0]
            self.assertEqual(cmd[-3:], ["--binaries=openshift-install", "binaries:list", "--json"])
            self.assertNotIn("--load-disabled", cmd)
            self.assertFalse(any(arg.startswith("--images") for arg in cmd))
            cmd_gather_async.return_value = (
                1,
                "",
                "The following binaries were either missing or filtered out: openshift-install",
            )
            self.assertFalse(await pipeline.binary_configured())
            cmd_gather_async.return_value = (1, "", "boom")
            with self.assertRaises(RuntimeError):
                await pipeline.binary_configured()

    @patch("pyartcd.pipelines.binaries_cdn_release.exectools.cmd_assert_async", new_callable=AsyncMock)
    async def test_build_binary_rebases_with_release_values_and_reads_record_log(self, cmd_assert_async):
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            os.makedirs(pipeline.runtime.doozer_working)
            Path(pipeline.runtime.doozer_working, "record.log").write_text(
                "image_build_konflux|name=openshift-install|status=0|nvrs=other-1-1|\n"
                "binary_build_konflux|name=other|status=0|nvrs=other-1-1|\n"
                "binary_build_konflux|name=openshift-install|status=0|"
                "nvrs=openshift-install-binaries-container-v4.22.0-1.p2.assembly.4.22.18.el9|dockerfile=/df|\n"
            )
            with patch.dict(os.environ, {"KONFLUX_SA_KUBECONFIG": "/kc"}):
                entry = await pipeline.build_binary(["RELEASE_VERSION=4.22.18", "DIGEST_MULTI=sha256:m"])
        rebase_cmd, build_cmd = [c.args[0] for c in cmd_assert_async.await_args_list]
        self.assertIn("beta:binaries:konflux:rebase", rebase_cmd)
        self.assertEqual(
            rebase_cmd[rebase_cmd.index("--build-arg") :],
            ["--build-arg", "RELEASE_VERSION=4.22.18", "--build-arg", "DIGEST_MULTI=sha256:m", "--push"],
        )
        for cmd in (rebase_cmd, build_cmd):
            self.assertIn("--latest-parent-version", cmd)
            self.assertIn("--binaries=openshift-install", cmd)
            self.assertNotIn("--load-disabled", cmd)
            self.assertFalse(any(arg.startswith("--images") for arg in cmd))
        self.assertEqual(
            build_cmd[build_cmd.index("beta:binaries:konflux:build") :],
            [
                "beta:binaries:konflux:build",
                "--konflux-namespace=ocp-art-tenant",
                "--konflux-kubeconfig",
                "/kc",
            ],
        )
        self.assertEqual(entry["nvrs"], "openshift-install-binaries-container-v4.22.0-1.p2.assembly.4.22.18.el9")

    @patch("pyartcd.pipelines.binaries_cdn_release.exectools.cmd_assert_async", new_callable=AsyncMock)
    async def test_build_binary_fails_when_build_failed(self, cmd_assert_async):
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            os.makedirs(pipeline.runtime.doozer_working)
            Path(pipeline.runtime.doozer_working, "record.log").write_text(
                "binary_build_konflux|name=openshift-install|status=-1|nvrs=n/a|\n"
            )
            with self.assertRaises(RuntimeError):
                await pipeline.build_binary(["RELEASE_VERSION=4.22.18"])


class TestVerifyCgwOnboarding(TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.enterContext(patch.dict(os.environ, {"GITLAB_TOKEN": "t"}))
        self.project = MagicMock()
        self.gitlab = MagicMock()
        self.gitlab.get_project.return_value = self.project
        self.enterContext(patch.object(BinariesCdnReleasePipeline, "_gitlab", return_value=self.gitlab))
        self.files = {}
        self.project.files.get.side_effect = self._get_file

    def _get_file(self, file_path, ref):
        self.assertEqual(ref, "main")
        if file_path not in self.files:
            raise GitlabGetError("404 File Not Found", response_code=404)
        f = MagicMock()
        f.decode.return_value = self.files[file_path].encode()
        return f

    def _onboard(
        self, rpa_version="4.22", prefix="ocp-art-binaries", version_file="4.22", extra="", product="openshift-install"
    ):
        for env in ("stage", "prod"):
            self.files[f"{icr.KRD_RPA_DIR}/{prefix}-{env}-4-22.yaml"] = RPA_TEMPLATE.format(version=rpa_version) + extra
        if version_file:
            self.files[f"{icr.KRD_CGW_DIR}/{product}/{version_file}.yaml"] = "versionName: x\n"

    def _assert_read_only(self):
        self.project.commits.create.assert_not_called()
        self.project.mergerequests.create.assert_not_called()
        self.gitlab.list_merge_requests.assert_not_called()

    def test_passes_when_rpas_and_version_are_on_main(self):
        self._onboard()
        _pipeline(self.tmp.name, release_name="4.22.22").verify_cgw_onboarding()
        self.gitlab.get_project.assert_called_once_with(icr.KRD_PROJECT)
        self._assert_read_only()

    def test_dev_preview_uses_its_rpas_and_the_same_version(self):
        self._onboard(prefix="ocp-art-binaries-dev-preview")
        _pipeline(self.tmp.name, client_type="ocp-dev-preview", release_name="4.22.0-ec.6").verify_cgw_onboarding()
        self._assert_read_only()

    def test_fails_when_an_rpa_is_missing(self):
        self._onboard()
        del self.files[f"{icr.KRD_RPA_DIR}/ocp-art-binaries-prod-4-22.yaml"]
        with self.assertRaises(RuntimeError) as ctx:
            _pipeline(self.tmp.name).verify_cgw_onboarding()
        message = str(ctx.exception)
        self.assertIn("openshift-4.22 is not onboarded", message)
        self.assertIn(f"missing {icr.KRD_RPA_DIR}/ocp-art-binaries-prod-4-22.yaml", message)
        self.assertNotIn("ocp-art-binaries-stage-4-22", message)
        self._assert_read_only()

    def test_fails_when_rpa_still_names_a_release(self):
        self._onboard(rpa_version="4.22.18")
        with self.assertRaises(RuntimeError) as ctx:
            _pipeline(self.tmp.name, release_name="4.22.22").verify_cgw_onboarding()
        message = str(ctx.exception)
        self.assertIn("not onboarded", message)
        for env in ("stage", "prod"):
            self.assertIn(
                f"{icr.KRD_RPA_DIR}/ocp-art-binaries-{env}-4-22.yaml maps ose-4-22-openshift-install-binaries to CGW "
                "[('openshift-install', '4.22.18')], expected exactly one ('openshift-install', '4.22')",
                message,
            )
        self._assert_read_only()

    def test_passes_when_rpa_also_maps_another_binary(self):
        self._onboard(extra=OPM_COMPONENT.format(version="4.22"))
        self.files[f"{icr.KRD_CGW_DIR}/opm/4.22.yaml"] = "versionName: x\n"
        _pipeline(self.tmp.name).verify_cgw_onboarding()
        _pipeline(self.tmp.name, binary="opm").verify_cgw_onboarding()
        self._assert_read_only()

    def test_fails_when_rpa_does_not_map_the_binary(self):
        self._onboard()
        self.files[f"{icr.KRD_CGW_DIR}/opm/4.22.yaml"] = "versionName: x\n"
        with self.assertRaises(RuntimeError) as ctx:
            _pipeline(self.tmp.name, binary="opm").verify_cgw_onboarding()
        self.assertIn(
            f"{icr.KRD_RPA_DIR}/ocp-art-binaries-stage-4-22.yaml maps ose-4-22-opm-binaries to CGW [], "
            "expected exactly one ('opm', '4.22')",
            str(ctx.exception),
        )

    def test_fails_when_rpa_maps_the_binary_twice(self):
        self._onboard()
        path = f"{icr.KRD_RPA_DIR}/ocp-art-binaries-stage-4-22.yaml"
        self.files[path] += RPA_TEMPLATE.format(version="4.22").split("components:\n", 1)[1]
        with self.assertRaises(RuntimeError) as ctx:
            _pipeline(self.tmp.name).verify_cgw_onboarding()
        self.assertIn(
            f"{path} maps ose-4-22-openshift-install-binaries to CGW "
            "[('openshift-install', '4.22'), ('openshift-install', '4.22')]",
            str(ctx.exception),
        )

    def test_fails_when_version_file_is_missing(self):
        self._onboard(version_file="4.22.22")
        with self.assertRaises(RuntimeError) as ctx:
            _pipeline(self.tmp.name, release_name="4.22.22").verify_cgw_onboarding()
        self.assertIn(f"missing {icr.KRD_CGW_DIR}/openshift-install/4.22.yaml", str(ctx.exception))
        self._assert_read_only()

    def test_other_gitlab_errors_propagate(self):
        self.project.files.get.side_effect = GitlabGetError("500", response_code=500)
        with self.assertRaises(GitlabGetError):
            _pipeline(self.tmp.name).verify_cgw_onboarding()

    def test_dry_run_still_checks(self):
        with self.assertRaises(RuntimeError):
            _pipeline(self.tmp.name, dry_run=True).verify_cgw_onboarding()
        self._onboard()
        _pipeline(self.tmp.name, dry_run=True).verify_cgw_onboarding()
        self.assertEqual(self.project.files.get.call_count, 6)
        self._assert_read_only()


class TestVerifyNvr(IsolatedAsyncioTestCase):
    NVR = "openshift-install-binaries-container-v4.22.0-1.p2.assembly.4.22.18.el9"

    def _record(self, **overrides):
        record = MagicMock()
        record.rebase_repo_url = overrides.get("rebase_repo_url", "https://github.com/openshift-priv/installer")
        record.rebase_commitish = overrides.get("rebase_commitish", "abc123")
        record.image_pullspec = overrides.get("image_pullspec", "quay.io/art-images@sha256:" + "0" * 64)
        return record

    async def test_rejects_nvr_built_for_a_different_assembly(self):
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            with self.assertRaises(RuntimeError) as ctx:
                await pipeline.verify_nvr(
                    "openshift-install-binaries-container-v4.22.0-1.p2.assembly.4.22.17.el9",
                    ["RELEASE_VERSION=4.22.18"],
                    EXPECTED_PARENTS,
                )
            self.assertIn("4.22.17", str(ctx.exception))
            self.assertIn("4.22.18", str(ctx.exception))

    @patch.object(icr, "KonfluxDb")
    async def test_fails_closed_when_build_record_is_missing(self, konflux_db):
        konflux_db.return_value.get_build_record_by_nvr = AsyncMock(return_value=None)
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            with self.assertRaises(RuntimeError) as ctx:
                await pipeline.verify_nvr(self.NVR, ["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS)
            self.assertIn("Cannot verify NVR", str(ctx.exception))

    @patch.object(icr, "KonfluxDb")
    async def test_fails_closed_when_build_record_has_no_rebase_commit(self, konflux_db):
        record = self._record(rebase_commitish="")
        konflux_db.return_value.get_build_record_by_nvr = AsyncMock(return_value=record)
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            with self.assertRaises(RuntimeError) as ctx:
                await pipeline.verify_nvr(self.NVR, ["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS)
            self.assertIn("Cannot verify NVR", str(ctx.exception))

    @patch.object(icr, "fetch_slsa_attestation", new_callable=AsyncMock, return_value=CLEAN_ATTESTATION)
    @patch.object(icr, "KonfluxDb")
    async def test_verifies_parents_and_release_values_from_the_rebased_dockerfile(self, konflux_db, _attest):
        record = self._record()
        konflux_db.return_value.get_build_record_by_nvr = AsyncMock(return_value=record)
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            pipeline._fetch_rebased_dockerfile = AsyncMock(return_value=REBASED_DOCKERFILE)
            await pipeline.verify_nvr(self.NVR, ["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS)
            pipeline._fetch_rebased_dockerfile.assert_awaited_once_with(record.rebase_repo_url, record.rebase_commitish)

    @patch.object(icr, "fetch_slsa_attestation", new_callable=AsyncMock, return_value=CLEAN_ATTESTATION)
    @patch.object(icr, "KonfluxDb")
    async def test_mismatched_release_values_fail_even_when_parents_match(self, konflux_db, _attest):
        record = self._record()
        konflux_db.return_value.get_build_record_by_nvr = AsyncMock(return_value=record)
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            pipeline._fetch_rebased_dockerfile = AsyncMock(return_value=REBASED_DOCKERFILE)
            with self.assertRaises(RuntimeError):
                await pipeline.verify_nvr(self.NVR, ["RELEASE_VERSION=4.22.17"], EXPECTED_PARENTS)

    @patch.object(icr, "fetch_slsa_attestation", new_callable=AsyncMock, return_value=CLEAN_ATTESTATION)
    @patch.object(icr, "KonfluxDb")
    async def test_mismatched_parents_fail_even_when_release_values_match(self, konflux_db, _attest):
        record = self._record()
        konflux_db.return_value.get_build_record_by_nvr = AsyncMock(return_value=record)
        wrong = {arch: dict(tags) for arch, tags in EXPECTED_PARENTS.items()}
        wrong["x86_64"]["installer"] = "sha256:" + "1" * 64
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            pipeline._fetch_rebased_dockerfile = AsyncMock(return_value=REBASED_DOCKERFILE)
            with self.assertRaises(RuntimeError):
                await pipeline.verify_nvr(self.NVR, ["RELEASE_VERSION=4.22.18"], wrong)

    @patch.object(icr, "KonfluxDb")
    async def test_fails_closed_when_no_attestation_found(self, konflux_db):
        record = self._record()
        konflux_db.return_value.get_build_record_by_nvr = AsyncMock(return_value=record)
        with patch.object(icr, "fetch_slsa_attestation", new_callable=AsyncMock, return_value=None):
            with tempfile.TemporaryDirectory() as tmp:
                pipeline = _pipeline(tmp)
                with self.assertRaises(RuntimeError) as ctx:
                    await pipeline.verify_nvr(self.NVR, ["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS)
                self.assertIn("Cannot verify NVR", str(ctx.exception))

    @patch.object(icr, "KonfluxDb")
    async def test_rejects_nvr_whose_build_args_override_a_release_value(self, konflux_db):
        record = self._record()
        konflux_db.return_value.get_build_record_by_nvr = AsyncMock(return_value=record)
        overridden = _attestation(build_args=["DIGEST_X86_64=sha256:" + "9" * 64], pipeline_build_args=[])
        with patch.object(icr, "fetch_slsa_attestation", new_callable=AsyncMock, return_value=overridden):
            with tempfile.TemporaryDirectory() as tmp:
                pipeline = _pipeline(tmp)
                pipeline._fetch_rebased_dockerfile = AsyncMock(return_value=REBASED_DOCKERFILE)
                with self.assertRaises(RuntimeError) as ctx:
                    await pipeline.verify_nvr(
                        self.NVR, ["RELEASE_VERSION=4.22.18", "DIGEST_X86_64=sha256:" + "0" * 64], EXPECTED_PARENTS
                    )
                self.assertIn("DIGEST_X86_64", str(ctx.exception))
                pipeline._fetch_rebased_dockerfile.assert_not_awaited()

    @patch.object(icr, "KonfluxDb")
    async def test_rejects_nvr_whose_build_args_file_is_set(self, konflux_db):
        record = self._record()
        konflux_db.return_value.get_build_record_by_nvr = AsyncMock(return_value=record)
        overridden = _attestation(build_args=[], build_args_file="s3://bucket/args.env", pipeline_build_args=[])
        with patch.object(icr, "fetch_slsa_attestation", new_callable=AsyncMock, return_value=overridden):
            with tempfile.TemporaryDirectory() as tmp:
                pipeline = _pipeline(tmp)
                with self.assertRaises(RuntimeError):
                    await pipeline.verify_nvr(self.NVR, ["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS)

    @patch.object(icr, "KonfluxDb")
    async def test_rejects_nvr_whose_build_args_cannot_be_determined(self, konflux_db):
        record = self._record()
        konflux_db.return_value.get_build_record_by_nvr = AsyncMock(return_value=record)
        no_build_args = {
            "predicateType": "https://slsa.dev/provenance/v0.2",
            "predicate": {
                "invocation": {"parameters": {}},
                "buildConfig": {"tasks": [{"invocation": {"parameters": {}}}]},
            },
        }
        with patch.object(icr, "fetch_slsa_attestation", new_callable=AsyncMock, return_value=no_build_args):
            with tempfile.TemporaryDirectory() as tmp:
                pipeline = _pipeline(tmp)
                with self.assertRaises(RuntimeError) as ctx:
                    await pipeline.verify_nvr(self.NVR, ["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS)
                self.assertIn("Cannot verify NVR", str(ctx.exception))

    async def test_fetch_rebased_dockerfile_rejects_non_github_url(self):
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            with self.assertRaises(RuntimeError):
                await pipeline._fetch_rebased_dockerfile("https://gitlab.cee.redhat.com/x/y", "abc123")

    @patch.object(icr, "get_github_client_for_org")
    async def test_fetch_rebased_dockerfile_reads_dockerfile_at_commit(self, get_client):
        content_file = MagicMock()
        content_file.decoded_content = REBASED_DOCKERFILE.encode()
        repo_obj = MagicMock()
        repo_obj.get_contents.return_value = content_file
        get_client.return_value.get_repo.return_value = repo_obj
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = _pipeline(tmp)
            text = await pipeline._fetch_rebased_dockerfile("https://github.com/openshift-priv/installer", "abc123")
        self.assertEqual(text, REBASED_DOCKERFILE)
        get_client.assert_called_once_with("openshift-priv")
        repo_obj.get_contents.assert_called_once_with("Dockerfile", ref="abc123")


class TestRun(IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.binary = self.enterContext(patch.object(icr, "BinaryReleaseKonfluxPipeline"))
        self.binary.return_value.run = AsyncMock()
        self.load_group_config = self.enterContext(patch.object(icr.util, "load_group_config", new_callable=AsyncMock))
        self.load_group_config.return_value = {
            "arches": ["x86_64"],
            "multi_arch": {"enabled": False},
            "binaries": {"cdn": {"enabled": True}},
        }
        self.load_releases_config = self.enterContext(
            patch.object(icr.util, "load_releases_config", new_callable=AsyncMock)
        )
        self.load_releases_config.return_value = {"releases": {"4.22.18": {}}}
        self.get_assembly_type = self.enterContext(patch.object(icr.util, "get_assembly_type"))
        self.get_assembly_type.return_value = icr.AssemblyTypes.STANDARD

    async def test_noop_when_binary_not_configured(self):
        pipeline = _pipeline(self.tmp.name)
        pipeline.binary_configured = AsyncMock(return_value=False)
        pipeline.build_binary = AsyncMock()
        await pipeline.run()
        pipeline.build_binary.assert_not_awaited()
        self.binary.assert_not_called()

    async def test_builds_verifies_and_releases(self):
        pipeline = _pipeline(self.tmp.name)
        df = Path(self.tmp.name, "Dockerfile")
        df.write_text(REBASED_DOCKERFILE)
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=(["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS))
        nvr = "openshift-install-binaries-container-v4.22.0-1.p2.assembly.4.22.18.el9"
        pipeline.build_binary = AsyncMock(return_value={"nvrs": nvr, "dockerfile": str(df)})
        pipeline.verify_cgw_onboarding = MagicMock()
        await pipeline.run()
        pipeline.collect_release_values.assert_awaited_once_with(["x86_64"], False)
        pipeline.verify_cgw_onboarding.assert_called_once_with()
        kwargs = self.binary.call_args.kwargs
        self.assertEqual(kwargs["group"], "openshift-4.22")
        self.assertEqual(kwargs["nvrs"], [nvr])
        self.assertEqual(kwargs["release_plan_key"], "openshift-4-22-binaries")
        self.assertEqual(kwargs["shipment_kind"], "binaries")
        self.assertEqual(kwargs["binary"], "openshift-install")
        self.assertTrue(kwargs["create_mr"])
        self.binary.return_value.run.assert_awaited_once()

    async def test_noop_when_binaries_cdn_disabled(self):
        for group_config in ({"arches": ["x86_64"]}, {"arches": ["x86_64"], "binaries": {"cdn": {"enabled": False}}}):
            self.load_group_config.return_value = group_config
            pipeline = _pipeline(self.tmp.name)
            pipeline.binary_configured = AsyncMock(return_value=True)
            pipeline.collect_release_values = AsyncMock()
            pipeline.build_binary = AsyncMock()
            await pipeline.run()
            pipeline.collect_release_values.assert_not_awaited()
            pipeline.build_binary.assert_not_awaited()
            self.binary.assert_not_called()

    async def test_build_only_runs_when_binaries_cdn_disabled(self):
        self.load_group_config.return_value = {"arches": ["x86_64"], "binaries": {"cdn": {"enabled": False}}}
        pipeline = _pipeline(self.tmp.name, build_only=True)
        df = Path(self.tmp.name, "Dockerfile")
        df.write_text(REBASED_DOCKERFILE)
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=(["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS))
        pipeline.build_binary = AsyncMock(return_value={"nvrs": "x-1-1.el9", "dockerfile": str(df)})
        pipeline.verify_cgw_onboarding = MagicMock()
        await pipeline.run()
        pipeline.build_binary.assert_awaited_once()
        pipeline.verify_cgw_onboarding.assert_not_called()
        self.binary.assert_not_called()

    async def test_build_only_stops_after_verified_build(self):
        pipeline = _pipeline(self.tmp.name, build_only=True)
        df = Path(self.tmp.name, "Dockerfile")
        df.write_text(REBASED_DOCKERFILE)
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=(["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS))
        pipeline.build_binary = AsyncMock(return_value={"nvrs": "x-1-1.el9", "dockerfile": str(df)})
        pipeline.verify_cgw_onboarding = MagicMock()
        await pipeline.run()
        pipeline.build_binary.assert_awaited_once()
        pipeline.verify_cgw_onboarding.assert_not_called()
        self.binary.assert_not_called()

    async def test_parent_mismatch_stops_before_release(self):
        pipeline = _pipeline(self.tmp.name)
        df = Path(self.tmp.name, "Dockerfile")
        df.write_text(REBASED_DOCKERFILE)
        wrong = {arch: dict(tags) for arch, tags in EXPECTED_PARENTS.items()}
        wrong["x86_64"]["installer"] = "sha256:" + "1" * 64
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=(["RELEASE_VERSION=4.22.18"], wrong))
        pipeline.build_binary = AsyncMock(return_value={"nvrs": "x-1-1.el9", "dockerfile": str(df)})
        pipeline.verify_cgw_onboarding = MagicMock()
        with self.assertRaises(RuntimeError):
            await pipeline.run()
        pipeline.verify_cgw_onboarding.assert_not_called()
        self.binary.assert_not_called()

    async def test_release_value_mismatch_stops_before_release(self):
        pipeline = _pipeline(self.tmp.name)
        df = Path(self.tmp.name, "Dockerfile")
        df.write_text(REBASED_DOCKERFILE)
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=(["RELEASE_VERSION=4.22.17"], EXPECTED_PARENTS))
        pipeline.build_binary = AsyncMock(return_value={"nvrs": "x-1-1.el9", "dockerfile": str(df)})
        pipeline.verify_cgw_onboarding = MagicMock()
        with self.assertRaises(RuntimeError):
            await pipeline.run()
        pipeline.verify_cgw_onboarding.assert_not_called()
        self.binary.assert_not_called()

    async def test_given_nvr_skips_build_and_dev_preview_uses_dev_preview_plans(self):
        pipeline = _pipeline(
            self.tmp.name,
            client_type="ocp-dev-preview",
            version="5.0",
            release_name="5.0.0-ec.6",
            nvr="openshift-install-binaries-container-v5.0.0-1.p2.assembly.ec.6.el9",
        )
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=(["RELEASE_VERSION=5.0.0-ec.6"], {}))
        pipeline.build_binary = AsyncMock()
        pipeline.verify_nvr = AsyncMock()
        pipeline.verify_cgw_onboarding = MagicMock()
        await pipeline.run()
        pipeline.build_binary.assert_not_awaited()
        pipeline.verify_nvr.assert_awaited_once_with(
            "openshift-install-binaries-container-v5.0.0-1.p2.assembly.ec.6.el9", ["RELEASE_VERSION=5.0.0-ec.6"], {}
        )
        pipeline.verify_cgw_onboarding.assert_called_once_with()
        kwargs = self.binary.call_args.kwargs
        self.assertEqual(kwargs["release_plan_key"], "openshift-5-0-binaries-dev-preview")
        self.assertEqual(kwargs["shipment_kind"], "binaries-dev-preview")

    async def test_embargoed_nvr_is_not_released(self):
        pipeline = _pipeline(
            self.tmp.name, nvr="openshift-install-binaries-container-v4.22.0-1.p1.assembly.4.22.18.el9"
        )
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=([], {}))
        pipeline.verify_nvr = AsyncMock()
        pipeline.verify_cgw_onboarding = MagicMock()
        await pipeline.run()
        pipeline.verify_cgw_onboarding.assert_not_called()
        self.binary.assert_not_called()

    async def test_not_onboarded_stops_before_release(self):
        pipeline = _pipeline(
            self.tmp.name, nvr="openshift-install-binaries-container-v4.22.0-1.p2.assembly.4.22.18.el9"
        )
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=([], {}))
        pipeline.verify_nvr = AsyncMock()
        pipeline.verify_cgw_onboarding = MagicMock(side_effect=RuntimeError("openshift-4.22 is not onboarded"))
        with self.assertRaises(RuntimeError):
            await pipeline.run()
        self.binary.assert_not_called()

    async def test_nvr_not_verified_stops_before_onboarding(self):
        pipeline = _pipeline(
            self.tmp.name, nvr="openshift-install-binaries-container-v4.22.0-1.p2.assembly.4.22.18.el9"
        )
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=(["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS))
        pipeline.verify_nvr = AsyncMock(side_effect=RuntimeError("parents do not match"))
        pipeline.verify_cgw_onboarding = MagicMock()
        with self.assertRaises(RuntimeError):
            await pipeline.run()
        pipeline.verify_cgw_onboarding.assert_not_called()
        self.binary.assert_not_called()

    async def test_dry_run_without_nvr_checks_onboarding_then_stops(self):
        pipeline = _pipeline(self.tmp.name, dry_run=True)
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=(["RELEASE_VERSION=4.22.18"], EXPECTED_PARENTS))
        pipeline.build_binary = AsyncMock(return_value={"nvrs": "n/a", "dockerfile": "/nonexistent"})
        pipeline.verify_cgw_onboarding = MagicMock()
        await pipeline.run()
        pipeline.build_binary.assert_awaited_once()
        pipeline.verify_cgw_onboarding.assert_called_once_with()
        self.binary.assert_not_called()

    async def test_skips_custom_assembly_before_any_build(self):
        self.get_assembly_type.return_value = icr.AssemblyTypes.CUSTOM
        pipeline = _pipeline(self.tmp.name)
        pipeline.binary_configured = AsyncMock()
        pipeline.build_binary = AsyncMock()
        await pipeline.run()
        pipeline.binary_configured.assert_not_awaited()
        pipeline.build_binary.assert_not_awaited()
        self.binary.assert_not_called()

    async def test_fails_when_releases_config_cannot_be_loaded(self):
        self.load_releases_config.return_value = None
        pipeline = _pipeline(self.tmp.name)
        pipeline.binary_configured = AsyncMock()
        with self.assertRaisesRegex(RuntimeError, "cannot tell whether"):
            await pipeline.run()
        self.get_assembly_type.assert_not_called()
        pipeline.binary_configured.assert_not_awaited()

    async def test_assembly_type_lookup_uses_data_gitref(self):
        pipeline = _pipeline(self.tmp.name, data_gitref="my-branch")
        pipeline.binary_configured = AsyncMock(return_value=False)
        await pipeline.run()
        self.load_releases_config.assert_awaited_once_with("openshift-4.22@my-branch", data_path=pipeline.data_path)

    async def test_dry_run_with_nvr_checks_onboarding_and_runs_shipment_dry(self):
        pipeline = _pipeline(
            self.tmp.name,
            dry_run=True,
            nvr="openshift-install-binaries-container-v4.22.0-1.p2.assembly.4.22.18.el9",
        )
        pipeline.binary_configured = AsyncMock(return_value=True)
        pipeline.collect_release_values = AsyncMock(return_value=([], {}))
        pipeline.verify_nvr = AsyncMock()
        pipeline.verify_cgw_onboarding = MagicMock()
        await pipeline.run()
        pipeline.verify_nvr.assert_awaited_once()
        pipeline.verify_cgw_onboarding.assert_called_once_with()
        self.assertTrue(self.binary.call_args.kwargs["runtime"].dry_run)
        self.binary.return_value.run.assert_awaited_once()
