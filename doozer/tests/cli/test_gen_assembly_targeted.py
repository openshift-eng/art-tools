from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, call, patch

from artcommonlib.assembly import assembly_group_config, assembly_metadata_config
from artcommonlib.model import Model
from doozerlib.cli.release_gen_assembly_targeted import AssemblyParams, GenAssemblyTargetedCli, KernelInfo
from doozerlib.image import ImageMetadata
from pydantic import ValidationError


def _make_runtime():
    runtime = MagicMock()
    runtime.build_system = "konflux"
    runtime.group_config.vars.MAJOR = 4
    runtime.group_config.vars.MINOR = 17
    runtime.group_config.arches = ["x86_64", "aarch64"]
    runtime.group_config.rhcos.get.return_value = False
    runtime.group_config.get.return_value = {}
    runtime.group_config.primitive.return_value = {}
    runtime.get_releases_config.return_value = Model({"releases": {"4.17.4": {"assembly": {}}}})
    return runtime


def _make_params(**overrides) -> AssemblyParams:
    defaults = {
        "assembly_name": "4.17.5",
        "basis_assembly": "4.17.4",
        "kernel_nvrs": ("kernel-5.14.0-284.28.1.el9_2",),
        "bug_ids": ("OCPBUGS-12345",),
        "cve_ids": ("CVE-2025-1234",),
    }
    defaults.update(overrides)
    return AssemblyParams(**defaults)


def _make_kernel_info(**overrides) -> KernelInfo:
    defaults = {
        "nvr": "kernel-5.14.0-284.28.1.el9_2",
        "el_ver": 9,
        "kernel_core_nvr": "kernel-core-5.14.0-284.28.1.el9_2",
        "kernel_devel_nvr": "kernel-devel-5.14.0-284.28.1.el9_2",
    }
    defaults.update(overrides)
    return KernelInfo(**defaults)


def _make_cli(**overrides):
    params_keys = set(AssemblyParams.model_fields)
    params_kw = {k: overrides.pop(k) for k in list(overrides) if k in params_keys}
    params = _make_params(**params_kw)
    runtime = overrides.pop("runtime", _make_runtime())
    return GenAssemblyTargetedCli(runtime=runtime, params=params)


class TestAssemblyParamsValidation(TestCase):
    def test_in_flight_requires_previous_line_or_none(self):
        for value in (None, "none", "4.16.42"):
            with self.subTest(value=value):
                self.assertEqual(_make_cli(in_flight=value).params.in_flight, value)
        for value in ("", "4.16", "4.17.4", "4.15.42"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    _make_cli(in_flight=value)

    def test_non_kernel_nvr_rejected(self):
        """
        Pydantic rejects NVR whose name is not exactly 'kernel'.
        """
        with self.assertRaises(ValidationError) as ctx:
            _make_params(kernel_nvrs=("httpd-2.4.0-1.el9",))
        self.assertIn("does not look like a kernel package", str(ctx.exception))

    def test_kernel_core_nvr_rejected(self):
        """
        Pydantic rejects kernel-core NVR — only base 'kernel' NVRs accepted.
        """
        with self.assertRaises(ValidationError) as ctx:
            _make_params(kernel_nvrs=("kernel-core-5.14.0-284.28.1.el9_2",))
        self.assertIn("does not look like a kernel package", str(ctx.exception))

    def test_empty_kernel_nvrs_allowed_with_image_nvrs(self):
        """
        Empty kernel NVRs tuple is valid when image NVRs are provided (image-only assembly).
        """
        params = _make_params(kernel_nvrs=(), image_nvrs=("ose-installer-container-v4.17.0-202502110000.p0.el9",))
        self.assertEqual(params.kernel_nvrs, ())

    def test_both_empty_pins_rejected(self):
        """
        Both kernel_nvrs and image_nvrs empty raises ValidationError.
        """
        with self.assertRaises(ValidationError) as ctx:
            _make_params(kernel_nvrs=(), image_nvrs=())
        self.assertIn("At least one --kernel-nvr or --image-nvr must be provided", str(ctx.exception))

    def test_valid_params(self):
        """
        Valid params construct without error.
        """
        params = _make_params()
        self.assertEqual(params.assembly_name, "4.17.5")
        self.assertEqual(params.basis_assembly, "4.17.4")


class TestValidateAndParseKernelNvrs(TestCase):
    @patch("doozerlib.cli.release_gen_assembly_targeted.koji.ClientSession")
    def test_valid_kernel_nvr(self, mock_koji_cls):
        """
        Valid kernel NVR populates kernel_info with derived kernel-core and kernel-devel NVRs.
        """
        mock_session = MagicMock()
        mock_koji_cls.return_value = mock_session
        mock_session.getBuild.return_value = {"build_id": 12345, "nvr": "kernel-5.14.0-284.28.1.el9_2"}

        cli = _make_cli()
        cli._validate_and_parse_kernel_nvrs()

        self.assertEqual(len(cli.kernel_info), 1)
        self.assertEqual(cli.kernel_info[0].nvr, "kernel-5.14.0-284.28.1.el9_2")
        self.assertEqual(cli.kernel_info[0].el_ver, 9)
        self.assertEqual(cli.kernel_info[0].kernel_core_nvr, "kernel-core-5.14.0-284.28.1.el9_2")
        self.assertEqual(cli.kernel_info[0].kernel_devel_nvr, "kernel-devel-5.14.0-284.28.1.el9_2")

    @patch("doozerlib.cli.release_gen_assembly_targeted.koji.ClientSession")
    def test_kernel_nvr_not_in_brew(self, mock_koji_cls):
        """
        Kernel NVR not found in Brew raises ValueError.
        """
        mock_session = MagicMock()
        mock_koji_cls.return_value = mock_session
        mock_session.getBuild.return_value = None

        cli = _make_cli()
        with self.assertRaises(ValueError) as ctx:
            cli._validate_and_parse_kernel_nvrs()
        self.assertIn("not found in Brew", str(ctx.exception))

    @patch("doozerlib.cli.release_gen_assembly_targeted.koji.ClientSession")
    def test_multiple_kernel_nvrs(self, mock_koji_cls):
        """
        Multiple kernel NVRs (different RHEL targets) all get parsed correctly.
        """
        mock_session = MagicMock()
        mock_koji_cls.return_value = mock_session
        mock_session.getBuild.return_value = {"build_id": 1, "nvr": ""}

        cli = _make_cli(
            kernel_nvrs=("kernel-5.14.0-284.28.1.el8_6", "kernel-5.14.0-284.28.1.el9_2"),
        )
        cli._validate_and_parse_kernel_nvrs()

        self.assertEqual(len(cli.kernel_info), 2)
        self.assertEqual(cli.kernel_info[0].el_ver, 8)
        self.assertEqual(cli.kernel_info[1].el_ver, 9)


class TestFindRhcosBuildNonlayered(TestCase):
    def _make_cli_with_rhcos_config(self):
        cli = _make_cli()
        cli.runtime.group_config.urls.rhcos_release_base.get.return_value = None
        cli.runtime.group_config.rhcos.payload_tags = [
            MagicMock(name="machine-os-content", build_metadata_key="oscontainer", primary=True),
        ]
        return cli

    @patch("doozerlib.cli.release_gen_assembly_targeted.get_container_configs")
    @patch("doozerlib.cli.release_gen_assembly_targeted.get_container_pullspec")
    @patch("doozerlib.cli.release_gen_assembly_targeted.RHCOSBuildFinder")
    def test_find_matching_build(self, mock_finder_cls, mock_pullspec, mock_container_configs):
        """
        Non-layered RHCOS build found when commitmeta contains matching kernel-core.
        """
        cli = self._make_cli_with_rhcos_config()
        cli.kernel_info = [_make_kernel_info()]

        container_conf = MagicMock()
        container_conf.name = "machine-os-content"
        mock_container_configs.return_value = [container_conf]

        mock_finder = MagicMock()
        mock_finder_cls.return_value = mock_finder

        commitmeta = {
            "rpmostree.rpmdb.pkglist": [
                ["kernel-core", "0", "5.14.0", "284.28.1.el9_2", "x86_64"],
            ],
        }
        meta = {
            "buildid": "417.92.202401150000-0",
            "oscontainer": {
                "digest": "sha256:abc123",
                "image": "quay.io/openshift-release-dev/ocp-v4.0-art-dev",
            },
        }
        mock_finder.rhcos_build_meta.side_effect = [commitmeta, meta, meta]
        mock_pullspec.return_value = "quay.io/test@sha256:abc123"

        with patch("doozerlib.cli.release_gen_assembly_targeted.requests") as mock_requests:
            builds_resp = MagicMock()
            builds_resp.json.return_value = {"builds": [{"id": "417.92.202401150000-0"}]}
            mock_requests.get.return_value = builds_resp
            cli._find_rhcos_build_nonlayered()

        self.assertIn("machine-os-content", cli.rhcos_config)
        self.assertIn("images", cli.rhcos_config["machine-os-content"])

    @patch("doozerlib.cli.release_gen_assembly_targeted.get_container_configs")
    @patch("doozerlib.cli.release_gen_assembly_targeted.RHCOSBuildFinder")
    def test_no_matching_build(self, mock_finder_cls, mock_container_configs):
        """
        Raises RuntimeError when no RHCOS build contains the target kernel.
        """
        cli = self._make_cli_with_rhcos_config()
        cli.kernel_info = [_make_kernel_info()]
        mock_container_configs.return_value = []

        mock_finder = MagicMock()
        mock_finder_cls.return_value = mock_finder

        commitmeta = {
            "rpmostree.rpmdb.pkglist": [
                ["kernel-core", "0", "5.14.0", "284.27.1.el9_2", "x86_64"],
            ],
        }
        mock_finder.rhcos_build_meta.return_value = commitmeta

        with patch("doozerlib.cli.release_gen_assembly_targeted.requests") as mock_requests:
            builds_resp = MagicMock()
            builds_resp.json.return_value = {"builds": [{"id": "417.92.202401150000-0"}]}
            mock_requests.get.return_value = builds_resp

            with self.assertRaises(RuntimeError) as ctx:
                cli._find_rhcos_build_nonlayered()
            self.assertIn("No complete RHCOS build found", str(ctx.exception))


class TestFindDtkBuildBrew(TestCase):
    @patch("doozerlib.cli.release_gen_assembly_targeted.koji.ClientSession")
    def test_find_matching_dtk(self, mock_koji_cls):
        """
        DTK build found in Brew when it contains matching kernel-devel.
        """
        mock_session = MagicMock()
        mock_koji_cls.return_value = mock_session
        mock_session.listTagged.return_value = [
            {"nvr": "driver-toolkit-container-v4.17.0-202401150000.el9", "build_id": 100},
        ]
        mock_session.listArchives.return_value = [{"id": 200}]
        mock_session.listRPMs.return_value = [
            {"name": "kernel-devel", "version": "5.14.0", "release": "284.28.1.el9_2"},
            {"name": "glibc", "version": "2.34", "release": "1.el9"},
        ]

        cli = _make_cli()
        cli.runtime.build_system = "brew"
        cli.kernel_info = [_make_kernel_info()]
        cli._find_dtk_build_brew()

        self.assertEqual(cli.dtk_nvrs["driver-toolkit"], "driver-toolkit-container-v4.17.0-202401150000.el9")

    @patch("doozerlib.cli.release_gen_assembly_targeted.koji.ClientSession")
    def test_dtk_not_found(self, mock_koji_cls):
        """
        Raises RuntimeError when no DTK build contains matching kernel-devel.
        """
        mock_session = MagicMock()
        mock_koji_cls.return_value = mock_session
        mock_session.listTagged.return_value = [
            {"nvr": "driver-toolkit-container-v4.17.0-202401150000.el9", "build_id": 100},
        ]
        mock_session.listArchives.return_value = [{"id": 200}]
        mock_session.listRPMs.return_value = [
            {"name": "kernel-devel", "version": "5.14.0", "release": "284.27.1.el9_2"},
        ]

        cli = _make_cli()
        cli.runtime.build_system = "brew"
        cli.kernel_info = [_make_kernel_info()]
        with self.assertRaises(RuntimeError) as ctx:
            cli._find_dtk_build_brew()
        self.assertIn("No driver-toolkit build found", str(ctx.exception))


class TestBuildAssemblyDefinition(TestCase):
    def test_rhcos_output_follows_build_source(self):
        for mirror in (False, True):
            baseline = None
            for source in (None, False, True):
                with self.subTest(source=source, mirror=mirror):
                    cli = _make_cli()
                    cli.runtime.group_config = Model(
                        {
                            'rhcos': {
                                'mirror_to_release_dev': mirror,
                                **({'from_art': source} if source is not None else {}),
                            }
                        }
                    )
                    cli.kernel_info = [_make_kernel_info()]
                    cli.rhcos_config = {'rhel-coreos': {'images': {'x86_64': 'quay.io/test@sha256:abc'}}}
                    cli.dtk_nvrs = {'driver-toolkit': 'driver-toolkit-container-v4.17.0-test.el9'}

                    generated = cli._build_assembly_definition()
                    assembly = generated['releases']['4.17.5']['assembly']
                    if source is None:
                        baseline = generated
                        self.assertEqual(assembly['rhcos'], cli.rhcos_config)
                        self.assertEqual(assembly['group']['advisories!'], {'rpm': -1, 'rhcos': -1})
                    elif source is False:
                        self.assertEqual(generated, baseline)
                    else:
                        expected_assembly = baseline['releases']['4.17.5']['assembly']
                        del expected_assembly['rhcos']
                        del expected_assembly['group']['advisories!']['rhcos']
                        self.assertEqual(generated, baseline)

    def test_clears_inherited_microshift_shipment(self):
        """
        Resolve the generated assembly against bases with and without a MicroShift MR.
        """
        for parent_group in ({}, {"microshift_bootc_shipment": {"url": "https://gitlab.example.com/parent/mr/1"}}):
            with self.subTest(parent_group=parent_group):
                cli = _make_cli()
                generated = cli._build_assembly_definition()
                generated["releases"]["4.17.4"] = {"assembly": {"basis": {"assembly": "4.17.3"}}}
                generated["releases"]["4.17.3"] = {"assembly": {"group": parent_group}}
                resolved = assembly_group_config(Model(generated), "4.17.5", Model({}))
                self.assertEqual(resolved.microshift_bootc_shipment.primitive(), {})
                self.assertNotIn("microshift_bootc_shipment!", resolved)

    def test_assembly_definition_structure(self):
        """
        Assembly definition has correct structure with basis, issues, kernel dependencies and DTK pins, and RHCOS.
        """
        cli = _make_cli()
        cli.kernel_info = [_make_kernel_info()]
        cli.rhcos_config = {
            "machine-os-content": {
                "images": {
                    "x86_64": "quay.io/test@sha256:abc",
                    "aarch64": "quay.io/test@sha256:def",
                },
            },
        }
        cli.dtk_nvrs = {"driver-toolkit": "driver-toolkit-container-v4.17.0-202401150000.el9"}

        result = cli._build_assembly_definition()

        self.assertIn("releases", result)
        self.assertIn("4.17.5", result["releases"])
        assembly = result["releases"]["4.17.5"]["assembly"]

        self.assertEqual(assembly["type"], "standard")
        self.assertEqual(assembly["basis"]["assembly"], "4.17.4")
        self.assertEqual(assembly["basis"]["reference_releases!"], {})
        self.assertTrue(assembly["issues"]["targeted_fixes_only"])
        self.assertEqual(assembly["issues"]["include"], [{"id": "OCPBUGS-12345"}])

        self.assertEqual(assembly["members"]["rpms"], [])
        kernel_dependency = assembly["group"]["dependencies"]["rpms"][0]
        self.assertEqual(kernel_dependency["el9"], "kernel-5.14.0-284.28.1.el9_2")
        self.assertEqual(kernel_dependency["non_gc_tag"], "hotfix")
        self.assertIn("CVE-2025-1234", kernel_dependency["why"])

        dtk_pin = assembly["members"]["images"][0]
        self.assertEqual(dtk_pin["distgit_key"], "driver-toolkit")
        self.assertEqual(dtk_pin["metadata"]["is"]["nvr"], cli.dtk_nvrs["driver-toolkit"])

        self.assertIn("machine-os-content", assembly["rhcos"])

    def test_multiple_kernel_targets_are_dependencies(self):
        """
        Multiple kernel NVRs remain external dependencies for their RHEL targets.
        """
        cli = _make_cli(
            kernel_nvrs=("kernel-5.14.0-284.28.1.el8_6", "kernel-5.14.0-284.28.1.el9_2"),
            bug_ids=("OCPBUGS-11111", "OCPBUGS-22222"),
            cve_ids=("CVE-2025-1234",),
        )
        cli.kernel_info = [
            _make_kernel_info(
                nvr="kernel-5.14.0-284.28.1.el8_6",
                el_ver=8,
                kernel_core_nvr="kernel-core-5.14.0-284.28.1.el8_6",
                kernel_devel_nvr="kernel-devel-5.14.0-284.28.1.el8_6",
            ),
            _make_kernel_info(nvr="kernel-5.14.0-284.28.1.el9_2", el_ver=9),
        ]
        cli.dtk_nvrs = {"driver-toolkit": "dtk-nvr"}

        result = cli._build_assembly_definition()
        assembly = result["releases"]["4.17.5"]["assembly"]
        self.assertEqual(assembly["members"]["rpms"], [])
        dependencies = assembly["group"]["dependencies"]["rpms"]
        self.assertEqual(
            dependencies,
            [
                {"el8": "kernel-5.14.0-284.28.1.el8_6", "why": "CVE fix for CVE-2025-1234", "non_gc_tag": "hotfix"},
                {"el9": "kernel-5.14.0-284.28.1.el9_2", "why": "CVE fix for CVE-2025-1234", "non_gc_tag": "hotfix"},
            ],
        )
        self.assertEqual(len(assembly["issues"]["include"]), 2)

    def test_generated_kernel_dependencies_resolve_for_consumers(self):
        """
        Select the operator using resolved basis dependencies, including inherited lists.
        Preserve unrelated dependencies while replacing an old kernel pin.
        """
        for parent_group in (
            {},
            {"dependencies": {"rpms": []}},
            {
                "dependencies": {
                    "rpms": [
                        {"el9": "kernel-5.14.0-284.27.1.el9_2", "el10": "kernel-6.12.0-1.el10_2"},
                        {"el9": "cri-tools-1.32.0-1.el9"},
                    ]
                }
            },
        ):
            with self.subTest(parent_group=parent_group):
                cli = _make_cli()
                cli.kernel_info = [_make_kernel_info()]
                parents = {
                    "releases": {
                        "4.17.4": {"assembly": {"basis": {"assembly": "4.17.3"}}},
                        "4.17.3": {"assembly": {"group": parent_group}},
                    }
                }
                cli.runtime.get_releases_config.return_value = Model(parents)
                generated = cli._build_assembly_definition()
                raw_deps = generated["releases"]["4.17.5"]["assembly"]["group"]["dependencies"]
                self.assertIn("rpms!" if parent_group else "rpms", raw_deps)
                generated["releases"].update(parents["releases"])
                resolved = assembly_group_config(Model(generated), "4.17.5", Model({}))
                self.assertIn("rpms", resolved.dependencies)
                self.assertNotIn("rpms!", resolved.dependencies)
                image = MagicMock()
                image.runtime.get_group_config.return_value = resolved
                image.config = Model({})
                _, overrides = ImageMetadata.get_assembly_rpm_package_dependencies(image, 9)
                self.assertEqual(overrides["kernel"], cli.kernel_info[0].nvr)
                if parent_group.get("dependencies", {}).get("rpms"):
                    self.assertEqual(overrides["cri-tools"], "cri-tools-1.32.0-1.el9")
                    _, el10_overrides = ImageMetadata.get_assembly_rpm_package_dependencies(image, 10)
                    self.assertEqual(el10_overrides["kernel"], "kernel-6.12.0-1.el10_2")
                    self.assertNotIn("kernel-5.14.0-284.27.1.el9_2", str(resolved.dependencies))

    def test_candidate_assembly_type_for_rc(self):
        """
        Assembly name like rc.5 produces candidate type.
        """
        cli = _make_cli(
            assembly_name="rc.5",
            basis_assembly="rc.4",
            kernel_nvrs=(),
            image_nvrs=("ose-installer-container-v4.17.0-202502110000.p0.el9",),
        )
        result = cli._build_assembly_definition()
        assembly = result["releases"]["rc.5"]["assembly"]

        self.assertEqual(assembly["type"], "candidate")

    def test_no_targeted_fixes_only_without_bugs(self):
        """
        targeted_fixes_only not set when no bug IDs provided.
        """
        cli = _make_cli(bug_ids=(), kernel_nvrs=(), image_nvrs=("ose-installer-container-v4.17.0-202502110000.p0.el9",))
        result = cli._build_assembly_definition()
        assembly = result["releases"]["4.17.5"]["assembly"]

        self.assertNotIn("targeted_fixes_only", assembly["issues"])

    def test_image_nvrs_pinned(self):
        """
        Extra image NVRs added to members.images alongside DTK.
        """
        cli = _make_cli(
            image_nvrs=(
                "ose-installer-container-v4.18.0-202502110000.p0.el9",
                "ose-installer-artifacts-container-v4.18.0-202502110000.p0.el9",
            ),
        )
        cli.kernel_info = [_make_kernel_info()]
        cli.dtk_nvrs = {"driver-toolkit": "dtk-nvr"}

        result = cli._build_assembly_definition()
        images = result["releases"]["4.17.5"]["assembly"]["members"]["images"]

        self.assertEqual(len(images), 3)
        self.assertEqual(images[0]["distgit_key"], "driver-toolkit")
        self.assertEqual(images[1]["distgit_key"], "ose-installer")
        self.assertEqual(images[1]["metadata"]["is"]["nvr"], "ose-installer-container-v4.18.0-202502110000.p0.el9")
        self.assertEqual(images[2]["distgit_key"], "ose-installer-artifacts")

    def test_image_only_assembly(self):
        """
        Assembly with only image NVRs has empty RPM and RHCOS pins.
        """
        cli = _make_cli(
            kernel_nvrs=(),
            bug_ids=(),
            image_nvrs=("ose-installer-container-v4.22.0-202505200000.p0.el9",),
        )

        result = cli._build_assembly_definition()
        assembly = result["releases"]["4.17.5"]["assembly"]

        self.assertEqual(assembly["members"]["rpms"], [])
        self.assertNotIn("dependencies", assembly["group"])
        self.assertEqual(len(assembly["members"]["images"]), 1)
        self.assertEqual(assembly["members"]["images"][0]["distgit_key"], "ose-installer")
        self.assertEqual(assembly["rhcos"], {})

    def test_explicit_dtk_pins_are_not_duplicated(self):
        """
        Repeating automatically selected DTKs as explicit images produces one pin each.
        """
        dtk_nvrs = {
            "driver-toolkit": "driver-toolkit-container-v4.22.0-202612141443.assembly.stream.el9",
            "driver-toolkit-rhel10": "driver-toolkit-rhel10-container-v4.22.0-202612141443.assembly.stream.el10",
        }
        cli = _make_cli(image_nvrs=tuple(dtk_nvrs.values()) * 2)
        cli.kernel_info = [_make_kernel_info()]
        cli.dtk_nvrs = dtk_nvrs

        generated = cli._build_assembly_definition()
        images = generated["releases"]["4.17.5"]["assembly"]["members"]["images"]
        self.assertEqual(len(images), 2)
        self.assertEqual({pin["distgit_key"]: pin["metadata"]["is"]["nvr"] for pin in images}, dtk_nvrs)

    def test_unvalidated_dtk_conflict_is_rejected(self):
        """
        A conflicting explicit image cannot bypass validation by replacing the selected DTK.
        """
        for name, el_ver in (("driver-toolkit", 9), ("driver-toolkit-rhel10", 10)):
            with self.subTest(name=name):
                selected = f"{name}-container-v4.22.0-202612141443.assembly.stream.el{el_ver}"
                explicit = f"{name}-container-v4.22.0-202612131443.assembly.stream.el{el_ver}"
                cli = _make_cli(image_nvrs=(explicit,))
                cli.kernel_info = [_make_kernel_info()]
                cli.dtk_nvrs = {name: selected}

                with self.assertRaisesRegex(ValueError, f"Conflicting image pins for {name}") as ctx:
                    cli._build_assembly_definition()
                self.assertIn(selected, str(ctx.exception))
                self.assertIn(explicit, str(ctx.exception))

    def test_image_only_duplicate_pins(self):
        """
        Image-only assemblies also coalesce identical pins and reject conflicting NVRs.
        """
        nvr = "driver-toolkit-container-v4.22.0-202612141443.assembly.stream.el9"
        cli = _make_cli(kernel_nvrs=(), image_nvrs=(nvr, nvr))
        images = cli._build_assembly_definition()["releases"]["4.17.5"]["assembly"]["members"]["images"]
        self.assertEqual(len(images), 1)
        self.assertEqual(images[0]["metadata"]["is"]["nvr"], nvr)

        cli = _make_cli(
            kernel_nvrs=(),
            image_nvrs=(nvr, "driver-toolkit-container-v4.22.0-202612131443.assembly.stream.el9"),
        )
        with self.assertRaisesRegex(ValueError, "Conflicting image pins for driver-toolkit"):
            cli._build_assembly_definition()

    def test_selected_dtk_replaces_inherited_pin(self):
        """
        The kernel-matched DTK is the effective pin even when the basis pins an older DTK.
        """
        selected = "driver-toolkit-container-v4.17.0-202612141443.assembly.stream.el9"
        cli = _make_cli(image_nvrs=(selected,))
        cli.kernel_info = [_make_kernel_info()]
        cli.dtk_nvrs = {"driver-toolkit": selected}
        generated = cli._build_assembly_definition()
        generated["releases"]["4.17.4"] = {
            "assembly": {
                "members": {
                    "images": [
                        {
                            "distgit_key": "driver-toolkit",
                            "metadata": {"is": {"nvr": "driver-toolkit-container-v4.17.0-old.el9"}},
                        }
                    ]
                }
            }
        }
        resolved = assembly_metadata_config(Model(generated), "4.17.5", "image", "driver-toolkit", Model({}))
        self.assertEqual(resolved["is"].nvr, selected)

    def test_release_date_in_group_config(self):
        """
        Release date included in group config when provided.
        """
        cli = _make_cli(
            release_date="2026-Jun-15",
            kernel_nvrs=(),
            image_nvrs=("ose-installer-container-v4.17.0-202502110000.p0.el9",),
        )
        result = cli._build_assembly_definition()
        assembly = result["releases"]["4.17.5"]["assembly"]

        self.assertEqual(assembly["group"]["release_date"], "2026-Jun-15")


class TestComputeUpgrades(IsolatedAsyncioTestCase):
    @patch("doozerlib.cli.release_gen_assembly_targeted.get_inflight", return_value="4.16.42")
    @patch("doozerlib.cli.release_gen_assembly_targeted.calc_upgrade_sources_async", new_callable=AsyncMock)
    async def test_schedule_source_and_all_arches_are_included(self, mock_sources, mock_inflight):
        mock_sources.side_effect = [["4.17.4", "4.16.40"], ["4.17.3", "4.16.40"]]
        cli = _make_cli(release_date="2026-Dec-16")
        await cli._compute_upgrades()
        mock_inflight.assert_called_once_with("4.17.5", "openshift-4.17", "2026-Dec-16")
        self.assertEqual(
            mock_sources.await_args_list,
            [
                call("4.17.5", "x86_64", in_flight="4.16.42"),
                call("4.17.5", "aarch64", in_flight="4.16.42"),
            ],
        )
        self.assertEqual(cli.upgrades, "4.16.40,4.16.42,4.17.3,4.17.4")

    @patch("doozerlib.cli.release_gen_assembly_targeted.get_inflight")
    @patch("doozerlib.cli.release_gen_assembly_targeted.calc_upgrade_sources_async", new_callable=AsyncMock)
    async def test_explicit_source_bypasses_schedule(self, mock_sources, mock_inflight):
        mock_sources.return_value = ["4.22.26"]
        runtime = _make_runtime()
        runtime.group_config.vars.MINOR = 22
        cli = _make_cli(runtime=runtime, assembly_name="4.22.27", basis_assembly="4.22.26", in_flight="4.21.47")
        await cli._compute_upgrades()
        mock_inflight.assert_not_called()
        group = cli._build_assembly_definition()["releases"]["4.22.27"]["assembly"]["group"]
        self.assertEqual(group["upgrades"], "4.21.47,4.22.26")

    @patch("doozerlib.cli.release_gen_assembly_targeted.get_inflight")
    @patch("doozerlib.cli.release_gen_assembly_targeted.calc_upgrade_sources_async", new_callable=AsyncMock)
    async def test_none_disables_schedule_lookup(self, mock_sources, mock_inflight):
        mock_sources.return_value = ["4.17.4"]
        cli = _make_cli(in_flight="none")
        await cli._compute_upgrades()
        mock_inflight.assert_not_called()
        self.assertEqual(cli.upgrades, "4.17.4")

    @patch("doozerlib.cli.release_gen_assembly_targeted.get_inflight", return_value=None)
    @patch("doozerlib.cli.release_gen_assembly_targeted.calc_upgrade_sources_async", new_callable=AsyncMock)
    async def test_missing_schedule_source_warns(self, mock_sources, _mock_inflight):
        mock_sources.return_value = ["4.17.4"]
        cli = _make_cli()
        await cli._compute_upgrades()
        self.assertEqual(cli.upgrades, "4.17.4")
        self.assertIn("--in-flight", cli.logger.warning.call_args[0][0])

    @patch("doozerlib.cli.release_gen_assembly_targeted.get_inflight", return_value=None)
    @patch("doozerlib.cli.release_gen_assembly_targeted.calc_upgrade_sources_async", new_callable=AsyncMock)
    async def test_graph_failure_stops_generation(self, mock_sources, _mock_inflight):
        mock_sources.side_effect = RuntimeError("graph unavailable")
        with self.assertRaisesRegex(RuntimeError, "Failed to calculate upgrade sources for arch x86_64"):
            await _make_cli()._compute_upgrades()


class TestFindDtkBuildKonflux(IsolatedAsyncioTestCase):
    async def _run_lookup(
        self,
        missing_name: str | None = None,
        dtk_targets: dict[str, int] | None = None,
        non_payload: set[str] | None = None,
        image_nvrs: tuple[str, ...] = (),
        extra_builds: dict[str, list[tuple[str, str]]] | None = None,
    ) -> GenAssemblyTargetedCli:
        """
        Generate an assembly with real DTK selection and mocked RHCOS and upgrade lookups.
        """
        kernel_info = [
            _make_kernel_info(),
            _make_kernel_info(
                nvr="kernel-6.12.0-211.73.1.el10_2",
                el_ver=10,
                kernel_core_nvr="kernel-core-6.12.0-211.73.1.el10_2",
                kernel_devel_nvr="kernel-devel-6.12.0-211.73.1.el10_2",
            ),
        ]
        cli = _make_cli(kernel_nvrs=tuple(ki.nvr for ki in kernel_info), image_nvrs=image_nvrs)
        targets = dtk_targets if dtk_targets is not None else {"driver-toolkit": 9, "driver-toolkit-rhel10": 10}
        metas = []
        for name, target in targets.items():
            meta = MagicMock(distgit_key=name, is_payload=name not in (non_payload or set()))
            meta.determine_rhel_targets.return_value = [target]
            metas.append(meta)
        cli.runtime.image_metas.return_value = metas

        async def search_builds(**kwargs):
            """
            Return a build only when the query uses the correct kernel for its image.
            """
            name = kwargs["where"]["name"]
            expected_kernel = next(ki for ki in cli.kernel_info if ki.el_ver == targets[name])
            expected_where = {
                "name": name,
                "group": "openshift-4.17",
                "el_target": f"el{targets[name]}",
                "outcome": "success",
            }
            explicit_nvr = next((nvr for nvr in image_nvrs if nvr.startswith(f"{name}-container-")), None)
            if explicit_nvr:
                expected_where["nvr"] = explicit_nvr
            self.assertEqual(kwargs["where"], expected_where)
            self.assertEqual(kwargs["array_contains"], {"installed_rpms": expected_kernel.kernel_devel_nvr})
            self.assertEqual(kwargs["order_by"], "start_time")
            self.assertEqual(kwargs["sorting"], "DESC")
            self.assertEqual(kwargs["limit"], 1)
            if name != missing_name:
                builds = [
                    (f"{name}-container-v5.0.0-test.el{targets[name]}", expected_kernel.kernel_devel_nvr),
                    *(extra_builds or {}).get(name, []),
                ]
                for nvr, kernel_devel in builds:
                    if kwargs["where"].get("nvr", nvr) != nvr:
                        continue
                    if kwargs["array_contains"]["installed_rpms"] != kernel_devel:
                        continue
                    yield MagicMock(nvr=nvr)
                    return

        with (
            patch("artcommonlib.konflux.konflux_db.KonfluxDb") as mock_db,
            patch("doozerlib.cli.release_gen_assembly_targeted.koji.ClientSession") as mock_koji,
            patch.object(
                cli, "_validate_and_parse_kernel_nvrs", side_effect=lambda: cli.kernel_info.extend(kernel_info)
            ),
            patch.object(cli, "_find_rhcos_build", new_callable=AsyncMock),
            patch.object(cli, "_compute_upgrades", new_callable=AsyncMock),
            patch.object(cli, "_build_assembly_definition", wraps=cli._build_assembly_definition) as build_definition,
        ):
            mock_db.return_value.search_builds_by_fields.side_effect = search_builds
            try:
                await cli.run()
            except RuntimeError:
                mock_koji.assert_not_called()
                build_definition.assert_not_called()
                raise
            mock_koji.assert_not_called()
            build_definition.assert_called_once()
        return cli

    async def test_pins_both_dtk_targets(self):
        """
        Both DTKs get pins matching their RHEL kernels.
        """
        cli = await self._run_lookup()
        self.assertEqual(cli.params.image_nvrs, ())
        assembly = cli._build_assembly_definition()["releases"]["4.17.5"]["assembly"]
        self.assertEqual(len(assembly["members"]["images"]), 2)
        pins = {pin["distgit_key"]: pin["metadata"]["is"]["nvr"] for pin in assembly["members"]["images"]}
        self.assertEqual(
            pins,
            {
                "driver-toolkit": "driver-toolkit-container-v5.0.0-test.el9",
                "driver-toolkit-rhel10": "driver-toolkit-rhel10-container-v5.0.0-test.el10",
            },
        )

    async def test_missing_rhel10_build_fails(self):
        """
        Finding RHEL 9 DTK does not hide a missing RHEL 10 DTK build.
        """
        with self.assertRaisesRegex(RuntimeError, "No driver-toolkit-rhel10 build found"):
            await self._run_lookup(missing_name="driver-toolkit-rhel10")

    async def test_older_explicit_dtks_with_matching_kernels_are_pinned_once(self):
        """
        A newer compatible DTK must not invalidate an older compatible explicit build.
        """
        pins = {
            "driver-toolkit": "driver-toolkit-container-v5.0.0-older.el9",
            "driver-toolkit-rhel10": "driver-toolkit-rhel10-container-v5.0.0-older.el10",
        }
        cli = await self._run_lookup(
            image_nvrs=tuple(pins.values()) * 2,
            extra_builds={
                "driver-toolkit": [(pins["driver-toolkit"], "kernel-devel-5.14.0-284.28.1.el9_2")],
                "driver-toolkit-rhel10": [(pins["driver-toolkit-rhel10"], "kernel-devel-6.12.0-211.73.1.el10_2")],
            },
        )
        images = cli._build_assembly_definition()["releases"]["4.17.5"]["assembly"]["members"]["images"]
        self.assertEqual(len(images), 2)
        self.assertEqual({pin["distgit_key"]: pin["metadata"]["is"]["nvr"] for pin in images}, pins)

    async def test_explicit_dtk_with_wrong_kernel_is_rejected(self):
        """
        Reject an incompatible explicit DTK even when another build matches the target kernel.
        """
        for name, el_ver in (("driver-toolkit", 9), ("driver-toolkit-rhel10", 10)):
            with self.subTest(name=name):
                nvr = f"{name}-container-v5.0.0-older.el{el_ver}"
                with self.assertRaisesRegex(RuntimeError, f"Explicit {name} build {nvr} .* containing kernel-devel"):
                    await self._run_lookup(
                        image_nvrs=(nvr,),
                        extra_builds={name: [(nvr, f"kernel-devel-1.0.0-wrong.el{el_ver}")]},
                    )

    async def test_unknown_explicit_dtk_is_rejected(self):
        """
        Missing explicit build records cannot fall back to an automatically selected DTK.
        """
        with self.assertRaisesRegex(RuntimeError, "Explicit driver-toolkit build .* containing kernel-devel"):
            await self._run_lookup(image_nvrs=("driver-toolkit-container-v5.0.0-unknown.el9",))

    async def test_missing_rhel9_build_fails(self):
        """
        A configured RHEL 9 DTK must match before an assembly can be emitted.
        """
        with self.assertRaisesRegex(RuntimeError, "No driver-toolkit build found"):
            await self._run_lookup(missing_name="driver-toolkit")

    async def test_non_payload_dtk_is_not_required(self):
        """
        A DTK configured outside the payload does not require a matching build.
        """
        cli = await self._run_lookup(missing_name="driver-toolkit-rhel10", non_payload={"driver-toolkit-rhel10"})
        self.assertEqual(set(cli.dtk_nvrs), {"driver-toolkit"})

    async def test_rhel10_rhcos_without_rhel10_dtk(self):
        """
        OCP 4.22 pins both RHCOS kernels while only its configured RHEL 9 DTK is required.
        """
        cli = await self._run_lookup(dtk_targets={"driver-toolkit": 9})
        assembly = cli._build_assembly_definition()["releases"]["4.17.5"]["assembly"]
        self.assertEqual(cli.dtk_nvrs, {"driver-toolkit": "driver-toolkit-container-v5.0.0-test.el9"})
        self.assertEqual([pin["distgit_key"] for pin in assembly["members"]["images"]], ["driver-toolkit"])
        dependencies = assembly["group"]["dependencies"]["rpms"]
        self.assertEqual(dependencies[0]["el9"], cli.kernel_info[0].nvr)
        self.assertEqual(dependencies[1]["el10"], cli.kernel_info[1].nvr)

    async def test_rhcos_only_targets_need_no_dtk(self):
        """
        Kernels with no configured payload DTK do not require a DTK build.
        """
        cli = await self._run_lookup(dtk_targets={})
        self.assertEqual(cli.dtk_nvrs, {})
