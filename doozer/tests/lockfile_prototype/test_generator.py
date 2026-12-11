"""
Tests for doozerlib.lockfile_prototype.generator (orchestration).
"""

import asyncio
import tempfile
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, MagicMock, patch

import yaml
from doozerlib.lockfile_prototype.container_utils import ContainerImageHelper
from doozerlib.lockfile_prototype.generator import (
    RpmLockfilePrototypeGenerator,
    _detect_stages_with_bare_updates,
    _detect_stages_with_installroot_only,
    _extract_install_packages,
    _is_local_rpm,
    build_rpms_in_yaml,
)
from doozerlib.lockfile_prototype.models import (
    ArchResult,
    ArchSpecificPackage,
    LockfileData,
    PackageEntry,
    RepoEntry,
    RpmsInConfig,
)
from doozerlib.lockfile_prototype.rebaser_hooks import generate_lockfile
from doozerlib.lockfile_prototype.resolver import RpmResolver


class TestBuildRpmsInYaml(unittest.TestCase):
    def test_basic_structure(self):
        repos = [
            RepoEntry(
                repoid="rhel-9-baseos-rpms",
                baseurl="https://example.com/baseos/$basearch/os/",
            ),
        ]
        result = build_rpms_in_yaml(
            repos=repos,
            arches=["x86_64", "ppc64le"],
            packages=["nfs-utils", "jq"],
        )
        self.assertIsInstance(result, RpmsInConfig)
        self.assertEqual(result.arches, ["x86_64", "ppc64le"])
        self.assertEqual(len(result.contentOrigin["repos"]), 1)
        self.assertEqual(result.contentOrigin["repos"][0].repoid, "rhel-9-baseos-rpms")
        self.assertEqual(result.packages, ["nfs-utils", "jq"])

    def test_arch_specific_packages(self):
        repos = [
            RepoEntry(
                repoid="rhel-9-baseos-rpms",
                baseurl="https://example.com/baseos/$basearch/os/",
            ),
        ]
        result = build_rpms_in_yaml(
            repos=repos,
            arches=["x86_64", "ppc64le"],
            packages=["nfs-utils"],
            arch_specific_packages={"ppc64le": ["librtas"]},
        )
        self.assertIn("nfs-utils", result.packages)
        arch_entries = [p for p in result.packages if not isinstance(p, str)]
        self.assertEqual(len(arch_entries), 1)
        self.assertEqual(arch_entries[0].name, "librtas")
        self.assertEqual(arch_entries[0].arches["only"], "ppc64le")

    def test_arch_specific_upgrade_packages(self):
        repos = [
            RepoEntry(
                repoid="rhel-9-baseos-rpms",
                baseurl="https://example.com/baseos/$basearch/os/",
            ),
        ]
        result = build_rpms_in_yaml(
            repos=repos,
            arches=["x86_64", "ppc64le"],
            packages=[],
            upgrade_packages=[ArchSpecificPackage(name="dmidecode", arches={"only": "ppc64le"})],
        )

        self.assertEqual(
            result.upgradePackages,
            [ArchSpecificPackage(name="dmidecode", arches={"only": "ppc64le"})],
        )
        self.assertEqual(
            result.model_dump()["upgradePackages"],
            [{"name": "dmidecode", "arches": {"only": "ppc64le"}}],
        )

    def test_multiple_repos(self):
        repos = [
            RepoEntry(
                repoid="rhel-9-baseos-rpms",
                baseurl="https://example.com/baseos/$basearch/os/",
            ),
            RepoEntry(
                repoid="rhel-9-appstream-rpms",
                baseurl="https://example.com/appstream/$basearch/os/",
            ),
        ]
        result = build_rpms_in_yaml(
            repos=repos,
            arches=["x86_64"],
            packages=["httpd"],
        )
        self.assertEqual(len(result.contentOrigin["repos"]), 2)
        repoids = [r.repoid for r in result.contentOrigin["repos"]]
        self.assertEqual(repoids, ["rhel-9-baseos-rpms", "rhel-9-appstream-rpms"])

    def test_repo_options_flattened_in_serialization(self):
        """
        RepoEntry options must be flattened into the top-level dict
        during serialization so rpm-lockfile-prototype receives them
        as direct repo attributes (e.g. includepkgs, module_hotfixes).
        """
        repos = [
            RepoEntry(
                repoid="rhel-9-golang-rpms",
                baseurl="https://example.com/golang/$basearch/os/",
                options={"includepkgs": "golang*", "module_hotfixes": 1},
            ),
        ]
        result = build_rpms_in_yaml(
            repos=repos,
            arches=["x86_64"],
            packages=["golang"],
        )
        dumped = result.model_dump(exclude_none=True)
        repo_dict = dumped["contentOrigin"]["repos"][0]
        self.assertEqual(repo_dict["repoid"], "rhel-9-golang-rpms")
        self.assertEqual(repo_dict["includepkgs"], "golang*")
        self.assertEqual(repo_dict["module_hotfixes"], 1)
        self.assertNotIn("options", repo_dict)


class TestIsLocalRpm(unittest.TestCase):
    def test_explicit_rpm_file(self):
        self.assertTrue(_is_local_rpm("foo.rpm"))
        self.assertTrue(_is_local_rpm("/tmp/bar-1.0.x86_64.rpm"))

    def test_path_glob(self):
        self.assertTrue(_is_local_rpm("/path/to/*.rpm"))
        self.assertTrue(_is_local_rpm("/opt/rpms/*"))

    def test_normal_packages(self):
        self.assertFalse(_is_local_rpm("nfs-utils"))
        self.assertFalse(_is_local_rpm("golang-*1.23*"))
        self.assertFalse(_is_local_rpm("python3-six"))

    def test_build_rpms_in_yaml_filters_local_rpms(self):
        """
        Local RPM file tokens extracted by the parser must be filtered
        out before reaching rpm-lockfile-prototype.
        """
        repos = [RepoEntry(repoid="baseos", baseurl="https://example.com/$basearch/")]
        result = build_rpms_in_yaml(
            repos=repos,
            arches=["x86_64"],
            packages=["nfs-utils", "/tmp/extras/*.rpm", "jq", "local.rpm"],
            arch_specific_packages={"x86_64": ["librtas", "/opt/rpms/*"]},
        )
        pkg_names = [p if isinstance(p, str) else p.name for p in result.packages]
        self.assertEqual(pkg_names, ["nfs-utils", "jq", "librtas"])

    def test_build_rpms_in_yaml_filters_local_rpms_from_reinstall_and_upgrade(self):
        """
        Local RPM tokens must also be filtered from reinstallPackages and
        upgradePackages, not just from packages and arch_specific_packages.
        """
        repos = [RepoEntry(repoid="baseos", baseurl="https://example.com/$basearch/")]
        result = build_rpms_in_yaml(
            repos=repos,
            arches=["x86_64"],
            packages=["curl"],
            reinstall_packages=["curl", "/tmp/extras/foo.rpm", "glibc"],
            upgrade_packages=["bash", "/opt/rpms/*", "openssl"],
        )
        self.assertEqual(result.reinstallPackages, ["curl", "glibc"])
        self.assertEqual(result.upgradePackages, ["bash", "openssl"])


FAKE_LOCKFILE_DATA = LockfileData(
    lockfileVersion=1,
    lockfileVendor="redhat",
    arches=[
        ArchResult(
            arch="x86_64",
            packages=[
                PackageEntry(
                    url="https://example.com/nfs-utils-2.5.4-1.el9.x86_64.rpm",
                    repoid="rhel-9-baseos-rpms",
                    name="nfs-utils",
                    evr="2.5.4-1.el9",
                )
            ],
            source=[],
            module_metadata=[],
        )
    ],
)


class TestRpmLockfilePrototypeGenerator(unittest.TestCase):
    def _make_mock_repo(self, name: str, baseurl: str, content_set_name: str | None = None) -> MagicMock:
        repo = MagicMock()
        repo.name = name
        repo.baseurl.return_value = baseurl
        repo.content_set.return_value = content_set_name
        return repo

    def _make_mock_repos(self) -> MagicMock:
        repos = MagicMock()
        baseos = self._make_mock_repo(
            "rhel-9-baseos-rpms",
            "https://example.com/baseos/x86_64/os/",
            content_set_name="rhel-9-for-x86_64-baseos-rpms",
        )
        appstream = self._make_mock_repo(
            "rhel-9-appstream-rpms",
            "https://example.com/appstream/x86_64/os/",
            content_set_name="rhel-9-for-x86_64-appstream-rpms",
        )
        repo_map = {
            "rhel-9-baseos-rpms": baseos,
            "rhel-9-appstream-rpms": appstream,
        }
        repos.__getitem__ = lambda self_repos, key: repo_map[key]
        return repos

    def _make_mock_image_meta(self) -> MagicMock:
        meta = MagicMock()
        meta.distgit_key = "csi-driver-nfs"
        meta.get_arches.return_value = ["x86_64", "ppc64le"]
        meta.get_enabled_repos.return_value = {"rhel-9-baseos-rpms", "rhel-9-appstream-rpms"}
        meta.is_lockfile_generation_enabled.return_value = True
        lockfile_config = MagicMock()
        lockfile_config.get.return_value = ["keyutils"]
        meta.config.konflux.cachi2.lockfile = lockfile_config

        return meta

    def _make_mock_container(self) -> MagicMock:
        container = MagicMock(spec=ContainerImageHelper)
        container.resolve_to_digest = AsyncMock(side_effect=lambda p: p)
        container.get_installed_packages = AsyncMock(return_value=[])
        container.read_file_from_image = AsyncMock(return_value="")
        return container

    def _make_mock_resolver(self) -> MagicMock:
        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(return_value=FAKE_LOCKFILE_DATA.model_copy(deep=True))
        resolver.get_installed_evrs.return_value = {}
        return resolver

    def _make_generator(self) -> RpmLockfilePrototypeGenerator:
        return RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=self._make_mock_container(),
            resolver=self._make_mock_resolver(),
        )

    def test_base_image_packages_are_scoped_to_each_architecture(self):
        container = self._make_mock_container()

        async def get_installed_packages(image_pullspec: str, arch: str) -> list[str]:
            return {
                "x86_64": ["glibc", "x86-only"],
                "ppc64le": ["glibc", "ppc-only"],
            }[arch]

        container.get_installed_packages = AsyncMock(side_effect=get_installed_packages)
        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=self._make_mock_resolver(),
        )

        result = asyncio.run(
            generator._get_base_image_packages(
                0,
                "quay.io/test/base@sha256:abc123",
                "test-image",
                ["x86_64", "ppc64le"],
            )
        )

        self.assertEqual(
            [(package.name, package.arches) for package in result],
            [
                ("glibc", {"only": "x86_64"}),
                ("x86-only", {"only": "x86_64"}),
                ("glibc", {"only": "ppc64le"}),
                ("ppc-only", {"only": "ppc64le"}),
            ],
        )

    def test_generate_lockfile_writes_result(self):
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text("FROM base\nRUN yum -y install nfs-utils jq\n")

            asyncio.run(generator.generate_lockfile(meta, dest_dir))

            self.assertTrue((dest_dir / "rpms.lock.yaml").exists())
        generator._resolver.resolve.assert_called_once()

    def test_generate_lockfile_no_temp_files_in_dest(self):
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text("FROM base\nRUN yum -y install nfs-utils\n")

            asyncio.run(generator.generate_lockfile(meta, dest_dir))

            in_files = list(dest_dir.glob("*.in.yaml"))
            stage_lock_files = list(dest_dir.glob("*.stage*.lock.yaml"))
            self.assertEqual(in_files, [])
            self.assertEqual(stage_lock_files, [])

    def test_generate_lockfile_fails_on_resolution_error(self):
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]
        generator._resolver.resolve = AsyncMock(side_effect=RuntimeError("DNF dependency resolution failed"))

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text("FROM base\nRUN yum -y install nfs-utils\n")

            with self.assertRaises(RuntimeError):
                asyncio.run(generator.generate_lockfile(meta, dest_dir))

    def test_generate_lockfile_skips_when_disabled(self):
        meta = self._make_mock_image_meta()
        meta.is_lockfile_generation_enabled.return_value = False
        generator = self._make_generator()

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            asyncio.run(generator.generate_lockfile(meta, dest_dir))
            self.assertFalse((dest_dir / "rpms.lock.yaml").exists())

    def test_generate_lockfile_writes_empty_when_no_stages(self):
        """
        When the Dockerfile has no FROM instructions (total_stages == 0),
        an empty lockfile is written.
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            # Dockerfile with no FROM → total_stages == 0
            (dest_dir / "Dockerfile").write_text("# No stages in this Dockerfile\n")
            asyncio.run(generator.generate_lockfile(meta, dest_dir))
            lockfile_path = dest_dir / "rpms.lock.yaml"
            self.assertTrue(lockfile_path.exists())
            with open(lockfile_path) as f:
                data = yaml.safe_load(f)
            self.assertEqual(data["lockfileVersion"], 1)
            self.assertEqual(data["arches"], [])
        generator._resolver.resolve.assert_not_called()

    def test_stage_alias_uses_bare_mode(self):
        """
        When a stage references an alias (no "/"), resolution must
        use bare mode (image_pullspec=None).
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = [
            "quay.io/test/builder@sha256:abc123",
            "build",
        ]

        captured_pullspecs: list[str | None] = []

        async def capture_resolve(config, image_pullspec=None, **kwargs):
            captured_pullspecs.append(image_pullspec)
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=capture_resolve)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM quay.io/test/builder AS build\n"
                "RUN dnf install -y gcc\n"
                "\n"
                "FROM build\n"
                "RUN dnf install -y nfs-utils\n"
            )
            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        self.assertEqual(len(captured_pullspecs), 2)
        self.assertEqual(captured_pullspecs[0], "quay.io/test/builder@sha256:abc123")
        self.assertIsNone(captured_pullspecs[1])

    def test_resolve_cat_packages_from_base_image(self):
        """
        When $(cat /filepath) patterns appear in Dockerfile RUN commands,
        the extra packages resolved from the base image are passed in
        the packages field of rpms.in.yaml.
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]

        async def mock_read_file(pullspec, filepath):
            if filepath == "/more-pkgs":
                return '"openvswitch3.5-devel" "openvswitch3.5-ipsec" "ovn25.09-vtep"'
            return ""

        generator._container.read_file_from_image = AsyncMock(side_effect=mock_read_file)
        captured_configs: list[RpmsInConfig] = []

        async def capture_resolve(config, image_pullspec=None, **kwargs):
            captured_configs.append(config)
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=capture_resolve)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM base\nRUN dnf install -y openssl && \\\n    eval \"dnf install -y $(cat /more-pkgs)\"\n"
            )
            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        generator._container.read_file_from_image.assert_called_once()
        self.assertEqual(len(captured_configs), 1)
        pkg_names = [p if isinstance(p, str) else p.name for p in captured_configs[0].packages]
        # Cat-resolved packages are passed as extra packages
        self.assertIn("openvswitch3.5-devel", pkg_names)
        self.assertIn("openvswitch3.5-ipsec", pkg_names)
        self.assertIn("ovn25.09-vtep", pkg_names)

    def test_rendered_packages_are_passed_to_resolver(self):
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base:latest"]
        generator._container.read_file_from_image = AsyncMock(return_value='VERSION_ID="9.6"\n')

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM quay.io/test/base:latest\nENV PKGS_LIST=packages\nCOPY ${PKGS_LIST}* /tmp/\n"
                "COPY python-config.sh prepare-image.sh /bin/\nRUN prepare-image.sh\n"
            )
            (dest_dir / "packages").write_text("/usr/sbin/udevadm\n@PYTHON_PACKAGE_PREFIX@-flask >= 1:2.2.5\n")
            (dest_dir / "packages-x86_64").write_text("syslinux\n")
            (dest_dir / "prepare-image.sh").write_text(
                'package_list="/tmp/${PKGS_LIST}"\nrender_package_list "${package_list}" output\n'
                'arch_package_list="${package_list}-$(arch)"\nrender_package_list "${arch_package_list}" output\n'
            )
            (dest_dir / "python-config.sh").write_text("case $RHEL_MAJOR in\n9)\nPYTHON_VERSION=3.12\n;;\nesac\n")
            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        config = generator._resolver.resolve.call_args.args[0]
        self.assertIn("python3.12-flask >= 1:2.2.5", config.packages)
        self.assertIn("/usr/sbin/udevadm", config.packages)
        self.assertIn(ArchSpecificPackage(name="syslinux", arches={"only": "x86_64"}), config.packages)

    def test_rendered_installed_packages_are_pinned_per_architecture(self):
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]
        generator._container.get_installed_packages = AsyncMock(return_value=["common", "x86-only"])
        generator._pin_missing_dockerfile_packages = AsyncMock(side_effect=lambda result, *args: result)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM quay.io/test/base:latest\nENV PKGS_LIST=packages\nCOPY ${PKGS_LIST}* /tmp/\n"
                "COPY prepare-image.sh /bin/\nRUN prepare-image.sh\n"
            )
            (dest_dir / "packages").write_text("common >= 1.0\n/usr/sbin/udevadm\n")
            (dest_dir / "packages-x86_64").write_text("x86-only >= 2.0\n")
            (dest_dir / "prepare-image.sh").write_text(
                'package_list="/tmp/${PKGS_LIST}"\nrender_package_list "${package_list}" output\n'
                'arch_package_list="${package_list}-$(arch)"\nrender_package_list "${arch_package_list}" output\n'
            )
            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        calls = generator._pin_missing_dockerfile_packages.await_args_list
        candidates = {call.args[3][0]: set(call.args[1]) for call in calls}
        self.assertEqual(candidates["x86_64"], {"common", "x86-only", "/usr/sbin/udevadm"})
        self.assertEqual(candidates["ppc64le"], {"common", "/usr/sbin/udevadm"})

    def test_dockerfile_pins_must_match_across_architectures(self):
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]
        generator._container.get_installed_packages = AsyncMock(return_value=["libatomic"])

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text("FROM quay.io/test/base:latest\nRUN dnf install -y libatomic\n")
            for ppc_evr in ("0:14.3.1-4.4.el10", "14.3.1-4.5.el10_2"):
                with self.subTest(ppc_evr=ppc_evr):
                    pins = [
                        LockfileData(
                            arches=[
                                ArchResult(
                                    arch=arch,
                                    packages=[
                                        PackageEntry(
                                            name="libatomic",
                                            evr=evr,
                                            url=f"https://repo/libatomic.{arch}.rpm",
                                            repoid="baseos",
                                        )
                                    ],
                                )
                            ]
                        )
                        for arch, evr in (("x86_64", "14.3.1-4.4.el10"), ("ppc64le", ppc_evr))
                    ]
                    generator._resolver.resolve = AsyncMock(side_effect=[LockfileData(), *pins])
                    if ppc_evr.startswith("0:"):
                        asyncio.run(generator.generate_lockfile(meta, dest_dir))
                        lockfile = LockfileData.model_validate(
                            yaml.safe_load((dest_dir / "rpms.lock.yaml").read_text())
                        )
                        self.assertEqual({entry.arch for entry in lockfile.arches}, {"x86_64", "ppc64le"})
                    else:
                        with self.assertRaisesRegex(
                            RuntimeError, r"Dockerfile pin pass produced cross-arch version mismatches: libatomic"
                        ):
                            asyncio.run(generator.generate_lockfile(meta, dest_dir))

    def test_no_rpms_stage_is_not_rendered(self):
        meta = self._make_mock_image_meta()
        meta.config.get.return_value = {"builder": [{"no_rpms": True}]}
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base:latest"] * 2

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM quay.io/test/base:latest\nCOPY packages /tmp/\n"
                "RUN render_package_list /tmp/packages /tmp/out\n"
                "FROM quay.io/test/base:latest\nRUN dnf install -y curl\n"
            )
            (dest_dir / "packages").write_text("@PYTHON_PACKAGE_PREFIX@-six\n")
            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        self.assertEqual(generator._resolver.resolve.await_count, 1)

    def test_dynamic_packages_are_passed_to_resolver(self):
        """Configured dynamic packages are included in the stage input config."""
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]

        async def mock_read_file(pullspec, filepath):
            if filepath == "/etc/os-release":
                return 'ID="rhel"\nVERSION_ID="9"\n'
            return ""

        generator._container.read_file_from_image = AsyncMock(side_effect=mock_read_file)
        captured_configs: list[RpmsInConfig] = []

        async def capture_resolve(config, image_pullspec=None, **kwargs):
            captured_configs.append(config)
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=capture_resolve)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text("FROM base\nRUN --mount=type=secret extensions/build.sh\n")
            script_path = dest_dir / "extensions" / "build.sh"
            script_path.parent.mkdir()
            script_path.write_text('extensions_yaml="extensions/${ID}-${VERSION_ID}.yaml"\n')
            (dest_dir / "extensions" / "rhel-9.yaml").write_text(
                "extensions:\n"
                "  common:\n"
                "    packages: [common-package]\n"
                "  ppc-only:\n"
                "    architectures: [ppc64le]\n"
                "    packages: [ppc-package]\n"
            )

            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        self.assertEqual(len(captured_configs), 1)
        self.assertIn("common-package", captured_configs[0].packages)
        arch_packages = [package for package in captured_configs[0].packages if not isinstance(package, str)]
        self.assertEqual(
            [(package.name, package.arches) for package in arch_packages], [("ppc-package", {"only": "ppc64le"})]
        )

    def test_resolve_cat_packages_preserves_stage_indices(self):
        """
        When a Dockerfile has an empty first stage (no RUN commands),
        $(cat ...) packages in a later stage must still resolve against
        the correct parent. Previously, empty stages were skipped when
        building stage_runs, shifting later stages to wrong indices.
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = [
            "quay.io/test/builder@sha256:aaa",
            "quay.io/test/base@sha256:bbb",
        ]

        async def mock_read_file(pullspec, filepath):
            if "bbb" in pullspec and filepath == "/more-pkgs":
                return "extra-pkg"
            return ""

        generator._container.read_file_from_image = AsyncMock(side_effect=mock_read_file)

        captured_configs: list[RpmsInConfig] = []

        async def capture_resolve(config, image_pullspec=None, **kwargs):
            captured_configs.append(config)
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=capture_resolve)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM builder AS build\nCOPY --from=src /app /app\n\nFROM base\nRUN dnf install -y $(cat /more-pkgs)\n"
            )
            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        # $(cat /more-pkgs) should resolve against stage 1 (base),
        # not stage 0 (builder)
        self.assertTrue(len(captured_configs) > 0)
        all_pkg_names = []
        for config in captured_configs:
            all_pkg_names.extend(p if isinstance(p, str) else p.name for p in config.packages)
        self.assertIn("extra-pkg", all_pkg_names)

    def test_final_stage_uses_image_mode_when_pullspec_available(self):
        """
        For the final stage with a base image pullspec, resolution uses
        --image mode so DNF sees the base image's rpmdb. This ensures
        lockfile versions match build-time behavior.
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]

        captured_pullspecs: list[str | None] = []

        async def capture_resolve(config, image_pullspec=None, **kwargs):
            captured_pullspecs.append(image_pullspec)
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=capture_resolve)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text("FROM base\nRUN dnf install -y libreswan openssl\n")
            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        self.assertEqual(len(captured_pullspecs), 1)
        # --image mode: pullspec is preserved (not forced to None)
        self.assertIsNotNone(captured_pullspecs[0])

    def test_retries_missing_containerfile_install_as_normal_package(self):
        """
        A package explicitly installed by the Containerfile may also appear
        in the base image package list. If it is missing from the base image
        RPMDB, retry it as a normal install instead of excluding it.
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]
        generator._container.get_installed_packages = AsyncMock(return_value=["python3-dateutil"])

        captured_configs: list[RpmsInConfig] = []

        async def capture_resolve(config, image_pullspec=None, **kwargs):
            captured_configs.append(config)
            if len(captured_configs) == 1:
                raise RuntimeError("No match for argument: python3-dateutil")
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=capture_resolve)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text("FROM base\nRUN dnf install -y python3-dateutil\n")
            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        self.assertGreaterEqual(len(captured_configs), 2)
        for config in captured_configs[1:]:
            upgrade_names = [
                package if isinstance(package, str) else package.name for package in config.upgradePackages
            ]
            self.assertNotIn("python3-dateutil", upgrade_names)
            self.assertNotIn("python3-dateutil", config.excludePackages)

    def test_installroot_only_stage_uses_bare_context(self):
        """
        An image-backed stage that only installs into an alternate root
        must resolve with a bare context for that stage.
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]

        captured: list[tuple[RpmsInConfig, str | None]] = []

        async def capture_resolve(config, image_pullspec=None, **kwargs):
            captured.append((config, image_pullspec))
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=capture_resolve)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM base\nRUN dnf --installroot=/mnt/rootfs install -y test-installroot-only\n"
            )
            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        self.assertEqual(len(captured), 1)
        config, image_pullspec = captured[0]
        self.assertIsNone(image_pullspec)
        self.assertEqual(config.context, {"bare": True})

    def test_literal_normal_root_retains_image_context(self):
        """
        An explicit --installroot=/ still operates on the builder's RPMDB.
        """
        generator = self._make_generator()
        image = "quay.io/test/base@sha256:abc123"
        generator.downstream_parents = [image]
        with TemporaryDirectory() as tmpdir:
            dest = Path(tmpdir)
            (dest / "Dockerfile").write_text("FROM base\nRUN dnf --installroot=/ install nfs-utils\n")
            asyncio.run(generator.generate_lockfile(self._make_mock_image_meta(), dest))
        call = generator._resolver.resolve.await_args
        self.assertEqual(call.kwargs["image_pullspec"], image)
        self.assertIsNone(call.args[0].context)

    def test_mixed_install_stage_resolves_each_root_independently(self):
        """
        Normal installs retain the image RPM database while alternate roots
        resolve independently without inheriting the builder's packages.
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]

        captured: list[tuple[RpmsInConfig, str | None, str]] = []

        async def capture_resolve(config, image_pullspec=None, **kwargs):
            captured.append((config, image_pullspec, Path(kwargs["containerfile_path"]).read_text()))
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=capture_resolve)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM base\n"
                "RUN dnf install -y normal-package && \\\n    dnf --installroot=/mnt/rootfs install -y test-installroot-only\n"
            )
            asyncio.run(generator.generate_lockfile(meta, dest_dir))

        self.assertEqual(len(captured), 2)
        config, image_pullspec, normal_view = captured[0]
        self.assertIsNotNone(image_pullspec)
        self.assertIsNone(config.context)
        self.assertIn("normal-package", normal_view)
        self.assertNotIn("test-installroot-only", normal_view)
        config, image_pullspec, root_view = captured[1]
        self.assertIsNone(image_pullspec)
        self.assertEqual(config.context, {"bare": True})
        self.assertIn("test-installroot-only", root_view)
        self.assertNotIn("normal-package", root_view)

    def test_mixed_stage_alternate_root_reinstall_fails_before_writing_a_lockfile(self):
        """
        A bare solver has no populated alternate RPMDB, so a reinstall must
        fail instead of silently dropping required RPMs from the lockfile.
        """
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123", "scratch"]
        content = (
            "FROM base AS builder\n"
            "COPY --from=populated / /rootfs\n"
            "RUN dnf install jq && dnf -x install --installroot=/rootfs reinstall systemd\n"
            "FROM scratch\nCOPY --from=builder /rootfs/ /\n"
        )
        with TemporaryDirectory() as tmpdir:
            dest = Path(tmpdir)
            (dest / "Dockerfile").write_text(content)
            with self.assertRaisesRegex(ValueError, "Cannot resolve alternate-root reinstall in stage 0"):
                asyncio.run(generator.generate_lockfile(self._make_mock_image_meta(), dest))
            self.assertEqual((dest / "Dockerfile").read_text(), content)
            self.assertEqual({path.name for path in dest.iterdir()}, {"Dockerfile"})
        generator._resolver.resolve.assert_not_awaited()

    def test_collector_mixed_roots_lock_required_packages_and_dependencies_on_all_arches(self):
        """
        An RPM installed in the builder cannot satisfy an installroot request.
        Keep its dependency closure even when the normal-root pass is a no-op.
        """
        meta = self._make_mock_image_meta()
        arches = ["x86_64", "aarch64", "ppc64le", "s390x"]
        meta.get_arches.return_value = arches
        generator = self._make_generator()
        image = "quay.io/test/ubi@sha256:abc123"
        generator.downstream_parents = [image, "scratch"]
        generator._container.get_installed_packages = AsyncMock(return_value=["systemd", "crypto-policies-scripts"])
        captured = []

        async def resolve(config, image_pullspec=None, containerfile_path=None, **kwargs):
            content = Path(containerfile_path).read_text() if containerfile_path else ""
            captured.append((config, image_pullspec, content))
            names = []
            if config.context == {"bare": True}:
                self.assertIsNone(image_pullspec)
                self.assertIn("--installroot=/mnt/rootfs", content)
                self.assertNotIn("crypto-policies-scripts", content)
                names = ["systemd", "systemd-libs", "libcap"]
            elif config.reinstallPackages:
                self.assertEqual(config.reinstallPackages, ["crypto-policies-scripts"])
                self.assertEqual(image_pullspec, image)
                names = ["crypto-policies-scripts"]
            return LockfileData(
                arches=[
                    ArchResult(
                        arch=arch,
                        packages=[
                            PackageEntry(
                                name=name, evr="1.0-1.el9", repoid="baseos", url=f"https://repo/{arch}/{name}.rpm"
                            )
                            for name in names
                        ],
                    )
                    for arch in config.arches
                ]
            )

        generator._resolver.resolve = AsyncMock(side_effect=resolve)
        content = (
            "FROM ubi AS install\nCOPY --from=micro / /mnt/rootfs\n"
            "RUN dnf install --installroot=/mnt/rootfs --releasever=9 "
            "--setopt=install_weak_deps=false --setopt=reposdir=/etc/yum.repos.d --nodocs -y systemd\n"
            "RUN dnf install --nodocs -y crypto-policies-scripts && "
            "update-crypto-policies --set DEFAULT:PQ\n"
            "FROM scratch\nCOPY --from=install /mnt/rootfs/ /\n"
        )
        with TemporaryDirectory() as tmpdir:
            dest = Path(tmpdir)
            (dest / "Dockerfile").write_text(content)
            asyncio.run(generator.generate_lockfile(meta, dest))
            lock = yaml.safe_load((dest / "rpms.lock.yaml").read_text())
            self.assertEqual((dest / "Dockerfile").read_text(), content)
            self.assertEqual({p.name for p in dest.iterdir()}, {"Dockerfile", "rpms.lock.yaml"})
        self.assertEqual({a["arch"] for a in lock["arches"]}, set(arches))
        for arch in lock["arches"]:
            self.assertEqual(
                {p["name"] for p in arch["packages"]}, {"systemd", "systemd-libs", "libcap", "crypto-policies-scripts"}
            )
        self.assertTrue(any(config.context == {"bare": True} for config, _, _ in captured))

    def test_installroot_resolution_failure_does_not_exclude_required_package(self):
        """
        Unavailable installroot RPMs must fail rebase rather than disappear
        through the normal retry path's excludePackages fallback.
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]
        generator._resolver.resolve = AsyncMock(side_effect=RuntimeError("No match for argument: systemd"))
        with TemporaryDirectory() as tmpdir:
            dest = Path(tmpdir)
            (dest / "Dockerfile").write_text("FROM base\nRUN dnf --installroot=/rootfs install systemd\n")
            with self.assertRaisesRegex(RuntimeError, "required installroot RPM resolution failed.*systemd"):
                asyncio.run(generator.generate_lockfile(meta, dest))
            self.assertFalse((dest / "rpms.lock.yaml").exists())
            self.assertEqual({p.name for p in dest.iterdir()}, {"Dockerfile"})
        generator._resolver.resolve.assert_awaited_once()

    def test_unavailable_normal_root_pin_uses_verified_rpmdb_and_retries_remaining_pins(self):
        """
        A missing inherited NEVRA does not discard unrelated packages from
        the pin transaction; only a verified installed package can be omitted.
        """
        generator = self._make_generator()
        image = "quay.io/test/base@sha256:abc123"
        generator._resolver.get_installed_evrs = AsyncMock(
            return_value={"x86_64": {"crypto-policies-scripts": {"20260714-1.el9"}}}
        )
        remaining = FAKE_LOCKFILE_DATA.model_copy(deep=True)
        generator._resolver.resolve = AsyncMock(
            side_effect=[
                RuntimeError("dnf.exceptions.PackagesNotAvailableError: no package matched: crypto-policies-scripts"),
                remaining,
            ]
        )
        result = asyncio.run(
            generator._pin_missing_dockerfile_packages(
                LockfileData(),
                ["crypto-policies-scripts", "nfs-utils"],
                [],
                ["x86_64"],
                image,
                "collector",
                3,
            )
        )
        configs = [call.args[0] for call in generator._resolver.resolve.await_args_list]
        self.assertEqual(configs[0].reinstallPackages, ["crypto-policies-scripts", "nfs-utils"])
        self.assertEqual(configs[1].reinstallPackages, ["nfs-utils"])
        self.assertEqual({p.name for arch in result.arches for p in arch.packages}, {"nfs-utils"})
        generator._resolver.get_installed_evrs.assert_awaited_once_with(image, ["x86_64"])

    def test_unavailable_normal_root_pin_requires_inventory_for_the_failing_arch(self):
        """
        SBOM discovery, another architecture, and unavailable inventories
        cannot establish that the failing architecture inherits an RPM.
        """
        for inventory in ({}, {"ppc64le": {"crypto-policies-scripts": {"1-1"}}}, {"x86_64": {}}):
            with self.subTest(inventory=inventory):
                generator = self._make_generator()
                generator._resolver.get_installed_evrs = AsyncMock(return_value=inventory)
                generator._resolver.resolve = AsyncMock(
                    side_effect=RuntimeError(
                        "dnf.exceptions.PackagesNotAvailableError: no package matched: crypto-policies-scripts"
                    )
                )
                with self.assertRaisesRegex(RuntimeError, "required Dockerfile RPM pinning failed on x86_64"):
                    asyncio.run(
                        generator._pin_missing_dockerfile_packages(
                            LockfileData(),
                            ["crypto-policies-scripts"],
                            [],
                            ["x86_64"],
                            "quay.io/test/base@sha256:abc123",
                            "collector",
                            3,
                        )
                    )
                generator._resolver.resolve.assert_awaited_once()

    def test_inherited_normal_root_package_does_not_block_installroot_dependency_resolution(self):
        """
        Reproduce the tested build: crypto policy scripts already exist in
        the builder, while systemd and its dependencies need prefetched RPMs.
        """
        generator = self._make_generator()
        meta = self._make_mock_image_meta()
        arches = ["x86_64", "aarch64", "ppc64le", "s390x"]
        meta.get_arches.return_value = arches
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123", "scratch"]
        generator._container.get_installed_packages = AsyncMock(return_value=["systemd", "crypto-policies-scripts"])
        generator._resolver.get_installed_evrs = AsyncMock(
            return_value={arch: {"crypto-policies-scripts": {"20260714-1.el9"}} for arch in arches}
        )

        async def resolve(config, image_pullspec=None, **kwargs):
            if config.reinstallPackages:
                self.assertEqual(config.reinstallPackages, ["crypto-policies-scripts"])
                raise RuntimeError(
                    "dnf.exceptions.PackagesNotAvailableError: no package matched: crypto-policies-scripts"
                )
            names = ["systemd", "systemd-libs"] if config.context == {"bare": True} else []
            return LockfileData(
                arches=[
                    ArchResult(
                        arch=arch,
                        packages=[
                            PackageEntry(name=name, evr="1-1", repoid="baseos", url=f"https://repo/{arch}/{name}.rpm")
                            for name in names
                        ],
                    )
                    for arch in config.arches
                ]
            )

        generator._resolver.resolve = AsyncMock(side_effect=resolve)
        with TemporaryDirectory() as tmpdir:
            dest = Path(tmpdir)
            (dest / "Dockerfile").write_text(
                "FROM base\nRUN dnf --installroot=/mnt/rootfs install systemd\n"
                "RUN dnf install crypto-policies-scripts\nFROM scratch\nCOPY --from=0 /mnt/rootfs/ /\n"
            )
            asyncio.run(generator.generate_lockfile(meta, dest))
            lock = yaml.safe_load((dest / "rpms.lock.yaml").read_text())
        self.assertEqual({arch["arch"] for arch in lock["arches"]}, set(arches))
        for arch in lock["arches"]:
            self.assertEqual({pkg["name"] for pkg in arch["packages"]}, {"systemd", "systemd-libs"})

    def test_installroot_only_stage_preserves_versionlocked_normal_inventory(self):
        """
        Skipping the normal-root solver must still propagate a versionlocked
        image or same-run parent's inventory through unchanged child stages.
        """
        for image in ("parent", "quay.io/test/base@sha256:abc123"):
            with self.subTest(image=image):
                generator = self._make_generator()
                generator.downstream_parents = [image, "installed"]
                inventory = {arch: {"glibc": {"2.34-1.el9"}} for arch in ["x86_64", "ppc64le"]}
                generator._resolver.get_installed_evrs = AsyncMock(return_value=inventory)
                meta = self._make_mock_image_meta()
                with TemporaryDirectory() as tmpdir:
                    dest = Path(tmpdir)
                    (dest / "Dockerfile").write_text(
                        "FROM parent AS installed\nRUN dnf versionlock add '*'\n"
                        "RUN dnf --installroot=/rootfs install systemd\nFROM installed\nCMD true\n"
                    )
                    asyncio.run(generator.generate_lockfile(meta, dest, parent_inherited_rpms={0: inventory}))
                self.assertEqual(generator.inherited_rpms, inventory)
                stage_zero_calls = [
                    call for call in generator._resolver.resolve.await_args_list if call.kwargs.get("stage_num") == 1
                ]
                self.assertTrue(stage_zero_calls)
                for call in stage_zero_calls:
                    self.assertIsNone(call.kwargs.get("image_pullspec"))
                    self.assertEqual(call.args[0].context, {"bare": True})

    def test_installroot_cannot_use_builder_inventory_after_unavailable_error(self):
        """
        The inherited-RPM fallback is restricted to image-backed pinning.
        """
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]
        generator._resolver.get_installed_evrs = AsyncMock(return_value={"x86_64": {"systemd": {"252-1"}}})
        generator._resolver.resolve = AsyncMock(
            side_effect=RuntimeError("dnf.exceptions.PackagesNotAvailableError: no package matched: systemd")
        )
        with TemporaryDirectory() as tmpdir:
            dest = Path(tmpdir)
            (dest / "Dockerfile").write_text("FROM base\nRUN dnf --installroot=/rootfs install systemd\n")
            with self.assertRaisesRegex(RuntimeError, "required installroot RPM resolution failed"):
                asyncio.run(generator.generate_lockfile(self._make_mock_image_meta(), dest))
        generator._resolver.get_installed_evrs.assert_not_awaited()

    def test_pin_failure_does_not_write_incomplete_lockfile(self):
        """
        A failed reinstall of an inherited Dockerfile package is a rebase
        failure, including the architecture, packages, and original error.
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]
        generator._container.get_installed_packages = AsyncMock(return_value=["crypto-policies-scripts"])
        generator._resolver.resolve = AsyncMock(
            side_effect=[LockfileData(), RuntimeError("no package matched: crypto-policies-scripts")]
        )
        with TemporaryDirectory() as tmpdir:
            dest = Path(tmpdir)
            (dest / "Dockerfile").write_text("FROM base\nRUN dnf install crypto-policies-scripts\n")
            with self.assertRaisesRegex(
                RuntimeError,
                "required Dockerfile RPM pinning failed on x86_64.*crypto-policies-scripts.*no package matched",
            ):
                asyncio.run(generator.generate_lockfile(meta, dest))
            self.assertFalse((dest / "rpms.lock.yaml").exists())

    def test_cat_file_resolved_from_parent_dockerfile_heredoc(self):
        """
        When base image is unreachable and $(cat /filepath) can't read
        from the image, fall back to parsing the parent's Dockerfile
        for RUN commands that generate the file via here-string + sed.
        """
        meta = self._make_mock_image_meta()
        generator = self._make_generator()
        # Image unreachable
        generator._container.resolve_to_digest = AsyncMock(return_value="registry.redhat.io/base:unreachable-tag")
        generator._container.read_file_from_image = AsyncMock(return_value="")

        captured_configs: list[RpmsInConfig] = []

        async def capture_resolve(config, image_pullspec=None, **kwargs):
            captured_configs.append(config)
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=capture_resolve)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            # Child Dockerfile uses $(cat /more-pkgs)
            (dest_dir / "Dockerfile").write_text(
                "FROM base\nRUN dnf install -y openssl && eval \"dnf install -y $(cat /more-pkgs)\"\n"
            )
            # Parent build dir with Dockerfile.base that generates /more-pkgs
            parent_dir = Path(tmpdir) / "parent"
            parent_dir.mkdir()
            (parent_dir / "Dockerfile.base").write_text(
                "FROM ubi9\n"
                "ARG ovsver=3.5\n"
                "ARG ovnver=25.09\n"
                'RUN dnf install -y "openvswitch$ovsver" && \\\n'
                '    sed \'s/%/"/g\' <<<"%openvswitch$ovsver-devel% %ovn$ovnver-vtep%" > /more-pkgs\n'
            )

            asyncio.run(
                generator.generate_lockfile(
                    meta,
                    dest_dir,
                    downstream_parents=["registry.redhat.io/base:unreachable-tag"],
                    parent_source_dirs={0: parent_dir},
                )
            )

        self.assertEqual(len(captured_configs), 1)
        pkg_names = [p if isinstance(p, str) else p.name for p in captured_configs[0].packages]
        # Cat-resolved packages from parent source
        self.assertIn("openvswitch3.5-devel", pkg_names)
        self.assertIn("ovn25.09-vtep", pkg_names)

    def test_retry_on_missing_packages(self):
        """
        When the resolver reports a missing package in the extra packages
        list, the retry loop strips it and retries.
        """
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]

        async def mock_resolve(config, image_pullspec=None, **kwargs):
            pkg_names = [p if isinstance(p, str) else p.name for p in (config.packages or [])]
            if "dmidecode" in pkg_names:
                raise RuntimeError("No match for argument: dmidecode")
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=mock_resolve)

        repos = [
            RepoEntry(
                repoid="rhel-9-baseos-rpms",
                baseurl="https://example.com/baseos/$basearch/os/",
            )
        ]

        result = asyncio.run(
            generator._resolve_stage_with_retry(
                repo_list=repos,
                arches=["x86_64"],
                packages=["nfs-utils", "dmidecode"],
                image_pullspec="quay.io/test/base@sha256:abc123",
                distgit_key="test-image",
                stage_num=0,
            )
        )

        # 1 failing attempt + 1 successful retry = 2
        self.assertEqual(generator._resolver.resolve.call_count, 2)
        self.assertIsNotNone(result)

    def test_exclude_packages_retry_on_containerfile_missing_packages(self):
        """
        When packagesFromContainerfile fails due to unavailable packages
        (e.g. OKD-only centos-release-* packages extracted from a
        conditional RUN block), the retry adds them to excludePackages
        so the upstream tool skips them instead of failing.
        """
        generator = self._make_generator()
        generator.downstream_parents = ["quay.io/test/base@sha256:abc123"]

        async def mock_resolve(config, image_pullspec=None, containerfile_path=None, **kwargs):
            if containerfile_path and not config.excludePackages:
                raise RuntimeError("No match for argument: centos-release-nfv-openvswitch")
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        generator._resolver.resolve = AsyncMock(side_effect=mock_resolve)

        repos = [
            RepoEntry(
                repoid="rhel-9-baseos-rpms",
                baseurl="https://example.com/baseos/$basearch/os/",
            )
        ]

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM base\nRUN dnf install -y nfs-utils centos-release-nfv-openvswitch\n"
            )

            result = asyncio.run(
                generator._resolve_stage_with_retry(
                    repo_list=repos,
                    arches=["x86_64"],
                    packages=[],
                    image_pullspec="quay.io/test/base@sha256:abc123",
                    distgit_key="test-image",
                    stage_num=0,
                    containerfile_path=str(dest_dir / "Dockerfile"),
                )
            )

            self.assertIsNotNone(result)
            # 1 failing attempt + 1 retry with excludePackages = 2
            self.assertEqual(generator._resolver.resolve.call_count, 2)
            # Second call must have the missing package in excludePackages
            second_config = generator._resolver.resolve.call_args_list[1][0][0]
            self.assertIn("centos-release-nfv-openvswitch", second_config.excludePackages)

    def test_build_repo_list_keeps_literal_url_for_single_arch_repo(self):
        rt = MagicMock()
        rt.name = "rhel-9-rt-rpms"
        rt.baseurl.return_value = "https://example.com/e4s/rhel9/9.8/x86_64/rt/os/"
        rt.content_set.return_value = "rhel-9-for-x86_64-rt-rpms"

        repo_map = {"rhel-9-rt-rpms": rt}
        repos = MagicMock()
        repos.__getitem__ = lambda self_repos, key: repo_map[key]

        generator = RpmLockfilePrototypeGenerator(repos=repos, working_dir=Path(tempfile.mkdtemp()))
        result = generator._build_repo_list(enabled_repos={"rhel-9-rt-rpms"}, arches=["x86_64", "aarch64"])
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].repoid, "rhel-9-for-$basearch-rt-rpms")
        self.assertEqual(result[0].baseurl, "https://example.com/e4s/rhel9/9.8/x86_64/rt/os/")

    def test_templatize_baseurl_replaces_known_arch(self):
        generator = self._make_generator()
        url = "https://rhsm-pulp.corp.stage.redhat.com/content/e4s/rhel9/9.8/x86_64/rt/os/"
        result = generator._templatize_baseurl(url)
        self.assertEqual(result, "https://rhsm-pulp.corp.stage.redhat.com/content/e4s/rhel9/9.8/$basearch/rt/os/")

    def test_templatize_baseurl_no_arch_in_url(self):
        generator = self._make_generator()
        result = generator._templatize_baseurl("https://example.com/content/repo/os/")
        self.assertEqual(result, "https://example.com/content/repo/os/")

    def test_templatize_baseurl_already_has_basearch(self):
        generator = self._make_generator()
        result = generator._templatize_baseurl("https://example.com/baseos/$basearch/os/")
        self.assertEqual(result, "https://example.com/baseos/$basearch/os/")

    def test_build_repo_list_passes_extra_options(self):
        golang = MagicMock()
        golang.name = "rhel-9-golang-rpms"
        golang.baseurl.return_value = (
            "https://download.devel.redhat.com/brewroot/repos/rhaos-5.0-rhel-9-build/latest/x86_64/"
        )
        golang.content_set.return_value = "rhocp-5.0-for-rhel-9-x86_64-rpms"
        golang._data.conf.get.side_effect = lambda key, default=None: (
            {"includepkgs": "module-build-macros golang* goversioninfo", "module_hotfixes": 1}
            if key == "extra_options"
            else default
        )

        repo_map = {"rhel-9-golang-rpms": golang}
        repos = MagicMock()
        repos.__getitem__ = lambda self_repos, key: repo_map[key]

        generator = RpmLockfilePrototypeGenerator(repos=repos, working_dir=Path(tempfile.mkdtemp()))
        result = generator._build_repo_list(enabled_repos={"rhel-9-golang-rpms"}, arches=["x86_64"])
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].options["includepkgs"], "module-build-macros golang* goversioninfo")
        self.assertEqual(result[0].options["module_hotfixes"], 1)

    def test_build_repo_list_no_extra_options(self):
        rt = MagicMock()
        rt.name = "rhel-9-rt-rpms"
        rt.baseurl.return_value = "https://example.com/e4s/rhel9/9.8/x86_64/rt/os/"
        rt.content_set.return_value = "rhel-9-for-x86_64-rt-rpms"
        rt.cs_optional = False
        rt._data.conf.get.side_effect = lambda key, default=None: default if key == "extra_options" else default

        repo_map = {"rhel-9-rt-rpms": rt}
        repos = MagicMock()
        repos.__getitem__ = lambda self_repos, key: repo_map[key]

        generator = RpmLockfilePrototypeGenerator(repos=repos, working_dir=Path(tempfile.mkdtemp()))
        result = generator._build_repo_list(enabled_repos={"rhel-9-rt-rpms"}, arches=["x86_64"])
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].options, {})

    def test_build_repo_list_templatizes_multi_arch_url(self):
        baseos = MagicMock()
        baseos.name = "rhel-9-baseos-rpms"
        baseos.baseurl.side_effect = lambda repotype="unsigned", arch="x86_64": f"https://example.com/baseos/{arch}/os/"
        baseos.content_set.return_value = "rhel-9-for-x86_64-baseos-rpms"

        repo_map = {"rhel-9-baseos-rpms": baseos}
        repos = MagicMock()
        repos.__getitem__ = lambda self_repos, key: repo_map[key]

        generator = RpmLockfilePrototypeGenerator(repos=repos, working_dir=Path(tempfile.mkdtemp()))
        result = generator._build_repo_list(enabled_repos={"rhel-9-baseos-rpms"}, arches=["x86_64", "aarch64"])
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].repoid, "rhel-9-for-$basearch-baseos-rpms")
        self.assertEqual(result[0].baseurl, "https://example.com/baseos/$basearch/os/")

    def test_build_repo_list_optional_repo_gets_skip_if_unavailable(self):
        openstack = MagicMock()
        openstack.name = "openstack-16-for-rhel-8-rpms"
        openstack.baseurl.side_effect = lambda repotype="unsigned", arch="x86_64": {
            "x86_64": "https://example.com/layered/rhel8/x86_64/openstack/16.2/os/",
            "ppc64le": "https://example.com/layered/rhel8/ppc64le/openstack/16.2/os/",
            "aarch64": "https://example.com/layered/rhel8/x86_64/openstack/16.2/os/",
            "s390x": "https://example.com/layered/rhel8/x86_64/openstack/16.2/os/",
        }[arch]
        openstack.content_set.return_value = "openstack-16.2-for-rhel-8-x86_64-rpms"
        openstack.cs_optional = True
        openstack._data.conf.get.side_effect = lambda key, default=None: default if key == "extra_options" else default

        repo_map = {"openstack-16-for-rhel-8-rpms": openstack}
        repos = MagicMock()
        repos.__getitem__ = lambda self_repos, key: repo_map[key]

        generator = RpmLockfilePrototypeGenerator(repos=repos, working_dir=Path(tempfile.mkdtemp()))
        result = generator._build_repo_list(
            enabled_repos={"openstack-16-for-rhel-8-rpms"},
            arches=["x86_64", "aarch64", "ppc64le", "s390x"],
        )
        self.assertEqual(len(result), 1)
        self.assertTrue(result[0].options.get("skip_if_unavailable"))

    def test_build_repo_list_non_optional_repo_no_skip_if_unavailable(self):
        baseos = MagicMock()
        baseos.name = "rhel-9-baseos-rpms"
        baseos.baseurl.side_effect = lambda repotype="unsigned", arch="x86_64": f"https://example.com/baseos/{arch}/os/"
        baseos.content_set.return_value = "rhel-9-for-x86_64-baseos-rpms"
        baseos.cs_optional = False
        baseos._data.conf.get.side_effect = lambda key, default=None: default if key == "extra_options" else default

        repo_map = {"rhel-9-baseos-rpms": baseos}
        repos = MagicMock()
        repos.__getitem__ = lambda self_repos, key: repo_map[key]

        generator = RpmLockfilePrototypeGenerator(repos=repos, working_dir=Path(tempfile.mkdtemp()))
        result = generator._build_repo_list(enabled_repos={"rhel-9-baseos-rpms"}, arches=["x86_64", "aarch64"])
        self.assertEqual(len(result), 1)
        self.assertNotIn("skip_if_unavailable", result[0].options)

    def test_build_repo_list_optional_preserves_existing_extra_options(self):
        repo = MagicMock()
        repo.name = "optional-repo"
        repo.baseurl.return_value = "https://example.com/repo/x86_64/os/"
        repo.content_set.return_value = "optional-for-x86_64-rpms"
        repo.cs_optional = True
        repo._data.conf.get.side_effect = lambda key, default=None: (
            {"module_hotfixes": 1} if key == "extra_options" else default
        )

        repo_map = {"optional-repo": repo}
        repos = MagicMock()
        repos.__getitem__ = lambda self_repos, key: repo_map[key]

        generator = RpmLockfilePrototypeGenerator(repos=repos, working_dir=Path(tempfile.mkdtemp()))
        result = generator._build_repo_list(enabled_repos={"optional-repo"}, arches=["x86_64"])
        self.assertEqual(len(result), 1)
        self.assertTrue(result[0].options.get("skip_if_unavailable"))
        self.assertEqual(result[0].options["module_hotfixes"], 1)


class TestDetermineStagePullspec(unittest.IsolatedAsyncioTestCase):
    """
    Tests for _determine_stage_pullspec fallback when base image is unreachable.
    """

    def _make_generator(self, downstream_parents: list[str]) -> RpmLockfilePrototypeGenerator:
        gen = RpmLockfilePrototypeGenerator.__new__(RpmLockfilePrototypeGenerator)
        gen.logger = MagicMock()
        gen._container = MagicMock()
        gen.downstream_parents = downstream_parents
        gen.parent_source_dirs = {}
        return gen

    async def test_reachable_image_resolves_to_digest(self):
        gen = self._make_generator(["registry.redhat.io/openshift/base:v1.0"])
        gen._container.resolve_to_digest = AsyncMock(return_value="registry.redhat.io/openshift/base@sha256:abc123")

        result = await gen._determine_stage_pullspec(0, "test-image")
        self.assertEqual(result, "registry.redhat.io/openshift/base@sha256:abc123")

    async def test_unreachable_image_falls_back_to_bare(self):
        gen = self._make_generator(["registry.redhat.io/openshift/base:v1.0-nonexistent"])
        gen._container.resolve_to_digest = AsyncMock(return_value="registry.redhat.io/openshift/base:v1.0-nonexistent")

        result = await gen._determine_stage_pullspec(0, "test-image")
        self.assertIsNone(result)
        gen.logger.warning.assert_called_once()

    async def test_already_digest_not_rechecked(self):
        pullspec = "registry.redhat.io/openshift/base@sha256:abc123"
        gen = self._make_generator([pullspec])
        gen._container.resolve_to_digest = AsyncMock(return_value=pullspec)

        result = await gen._determine_stage_pullspec(0, "test-image")
        self.assertEqual(result, pullspec)

    async def test_stage_alias_returns_none(self):
        gen = self._make_generator(["builder"])
        result = await gen._determine_stage_pullspec(0, "test-image")
        self.assertIsNone(result)

    async def test_parent_rebased_same_run_returns_bare(self):
        """When parent_source_dirs has an entry for the stage, return None (bare mode)."""
        gen = self._make_generator(["registry.redhat.io/openshift/base@sha256:abc123"])
        gen.parent_source_dirs = {0: Path("/some/parent/dir")}
        gen._container.resolve_to_digest = AsyncMock(return_value="registry.redhat.io/openshift/base@sha256:abc123")

        result = await gen._determine_stage_pullspec(0, "test-image")
        self.assertIsNone(result)
        gen.logger.info.assert_called()
        gen._container.resolve_to_digest.assert_not_called()

    async def test_parent_source_dirs_other_stage_does_not_affect(self):
        """parent_source_dirs for a different stage should not trigger bare mode."""
        gen = self._make_generator(["registry.redhat.io/openshift/base:v1.0"])
        gen.parent_source_dirs = {1: Path("/some/parent/dir")}  # stage 1, not 0
        gen._container.resolve_to_digest = AsyncMock(return_value="registry.redhat.io/openshift/base@sha256:abc123")

        result = await gen._determine_stage_pullspec(0, "test-image")
        self.assertEqual(result, "registry.redhat.io/openshift/base@sha256:abc123")


class TestCrossArchReconciliation(unittest.IsolatedAsyncioTestCase):
    """
    Tests for cross-architecture version reconciliation in
    RpmLockfilePrototypeGenerator.
    """

    def _make_lockfile(self, arch_packages: dict[str, list[tuple[str, str, str]]]) -> LockfileData:
        """
        Build a LockfileData from {arch: [(name, evr, url), ...]}.
        """
        arches = []
        for arch, pkgs in arch_packages.items():
            entries = [PackageEntry(name=name, evr=evr, url=url, repoid="test-repo") for name, evr, url in pkgs]
            arches.append(ArchResult(arch=arch, packages=entries))
        return LockfileData(arches=arches)

    def _make_generator(self) -> RpmLockfilePrototypeGenerator:
        return RpmLockfilePrototypeGenerator(
            repos=MagicMock(),
            working_dir=Path("."),
            logger=MagicMock(),
            resolver=MagicMock(),
            container_helper=MagicMock(),
        )

    def test_detect_no_mismatches(self):
        lockfile = self._make_lockfile(
            {
                "x86_64": [("curl", "7.76-1.el9", "https://x86/curl.rpm")],
                "aarch64": [("curl", "7.76-1.el9", "https://arm/curl.rpm")],
            }
        )
        result = RpmLockfilePrototypeGenerator._detect_cross_arch_mismatches(lockfile)
        self.assertEqual(result, {})

    def test_detect_mismatches(self):
        lockfile = self._make_lockfile(
            {
                "x86_64": [("libeconf", "0.4.1-7.el9_8", "https://x86/libeconf.rpm")],
                "aarch64": [("libeconf", "0.4.1-5.el9", "https://arm/libeconf.rpm")],
            }
        )
        result = RpmLockfilePrototypeGenerator._detect_cross_arch_mismatches(lockfile)
        self.assertIn("libeconf", result)
        self.assertEqual(result["libeconf"]["x86_64"], "0.4.1-7.el9_8")
        self.assertEqual(result["libeconf"]["aarch64"], "0.4.1-5.el9")

    def test_detect_ignores_single_arch(self):
        lockfile = self._make_lockfile(
            {
                "x86_64": [("x86-only-pkg", "1.0-1.el9", "https://x86/pkg.rpm")],
                "aarch64": [("arm-only-pkg", "2.0-1.el9", "https://arm/pkg.rpm")],
            }
        )
        result = RpmLockfilePrototypeGenerator._detect_cross_arch_mismatches(lockfile)
        self.assertEqual(result, {})

    def test_compute_version_pins(self):
        mismatches = {
            "libeconf": {"x86_64": "0.4.1-7.el9_8", "aarch64": "0.4.1-5.el9"},
            "curl": {"x86_64": "7.76-2.el9", "s390x": "7.76-1.el9"},
        }
        gen = self._make_generator()
        pins = gen._compute_version_pins(mismatches)
        self.assertEqual(sorted(pins), ["curl-7.76-1.el9", "libeconf-0.4.1-5.el9"])

    async def test_reconciliation_skips_when_consistent(self):
        gen = self._make_generator()
        consistent = self._make_lockfile(
            {
                "x86_64": [("curl", "7.76-1.el9", "https://x86/curl.rpm")],
                "aarch64": [("curl", "7.76-1.el9", "https://arm/curl.rpm")],
            }
        )
        gen._resolve_stage_with_retry = AsyncMock(return_value=consistent)

        result = await gen._resolve_with_reconciliation(
            [],
            ["x86_64", "aarch64"],
            ["curl"],
            None,
            "test-image",
            0,
        )
        self.assertEqual(result, consistent)
        gen._resolve_stage_with_retry.assert_awaited_once()

    async def test_reconciliation_re_resolves_on_mismatch(self):
        gen = self._make_generator()
        mismatched = self._make_lockfile(
            {
                "x86_64": [("libeconf", "0.4.1-7.el9_8", "https://x86/libeconf-7.rpm")],
                "aarch64": [("libeconf", "0.4.1-5.el9", "https://arm/libeconf-5.rpm")],
            }
        )
        reconciled = self._make_lockfile(
            {
                "x86_64": [("libeconf", "0.4.1-5.el9", "https://x86/libeconf-5.rpm")],
                "aarch64": [("libeconf", "0.4.1-5.el9", "https://arm/libeconf-5.rpm")],
            }
        )
        gen._resolve_stage_with_retry = AsyncMock(side_effect=[mismatched, reconciled])

        result = await gen._resolve_with_reconciliation(
            [],
            ["x86_64", "aarch64"],
            ["curl"],
            None,
            "test-image",
            0,
        )
        self.assertEqual(result, reconciled)
        self.assertEqual(gen._resolve_stage_with_retry.await_count, 2)

        second_call_packages = gen._resolve_stage_with_retry.call_args_list[1][0][2]
        self.assertIn("libeconf-0.4.1-5.el9", second_call_packages)

    async def test_reconciliation_excludes_unversioned_name_from_pinned_packages(self):
        """
        When the packages list contains an unversioned name that matches a
        mismatched package, the second resolution must exclude the unversioned
        name so DNF doesn't override the version pin.
        """
        gen = self._make_generator()
        mismatched = self._make_lockfile(
            {
                "x86_64": [("libeconf", "0.4.1-7.el9_8", "https://x86/libeconf-7.rpm")],
                "aarch64": [("libeconf", "0.4.1-5.el9", "https://arm/libeconf-5.rpm")],
            }
        )
        reconciled = self._make_lockfile(
            {
                "x86_64": [("libeconf", "0.4.1-5.el9", "https://x86/libeconf-5.rpm")],
                "aarch64": [("libeconf", "0.4.1-5.el9", "https://arm/libeconf-5.rpm")],
            }
        )
        gen._resolve_stage_with_retry = AsyncMock(side_effect=[mismatched, reconciled])

        result = await gen._resolve_with_reconciliation(
            [],
            ["x86_64", "aarch64"],
            ["curl", "libeconf"],
            None,
            "test-image",
            0,
        )
        self.assertEqual(result, reconciled)

        second_call_packages = gen._resolve_stage_with_retry.call_args_list[1][0][2]
        self.assertIn("libeconf-0.4.1-5.el9", second_call_packages)
        self.assertNotIn("libeconf", second_call_packages)
        self.assertIn("curl", second_call_packages)

    async def test_reconciliation_raises_on_resolution_error(self):
        gen = self._make_generator()
        mismatched = self._make_lockfile(
            {
                "x86_64": [("libeconf", "0.4.1-7.el9_8", "https://x86/libeconf.rpm")],
                "aarch64": [("libeconf", "0.4.1-5.el9", "https://arm/libeconf.rpm")],
            }
        )
        gen._resolve_stage_with_retry = AsyncMock(side_effect=[mismatched, RuntimeError("DNF depsolve error")])

        with self.assertRaises(RuntimeError) as ctx:
            await gen._resolve_with_reconciliation(
                [],
                ["x86_64", "aarch64"],
                ["curl"],
                None,
                "test-image",
                0,
            )
        self.assertIn("reconciliation failed", str(ctx.exception))
        self.assertIn("libeconf", str(ctx.exception))
        self.assertEqual(gen._resolve_stage_with_retry.await_count, 2)

    async def test_reconciliation_raises_on_persistent_mismatch(self):
        gen = self._make_generator()
        mismatched = self._make_lockfile(
            {
                "x86_64": [("libeconf", "0.4.1-7.el9_8", "https://x86/libeconf.rpm")],
                "aarch64": [("libeconf", "0.4.1-5.el9", "https://arm/libeconf.rpm")],
            }
        )
        gen._resolve_stage_with_retry = AsyncMock(return_value=mismatched)

        with self.assertRaises(RuntimeError) as ctx:
            await gen._resolve_with_reconciliation(
                [],
                ["x86_64", "aarch64"],
                ["curl"],
                None,
                "test-image",
                0,
            )
        self.assertIn("reconciliation failed", str(ctx.exception))
        self.assertIn("libeconf", str(ctx.exception))
        self.assertEqual(gen._resolve_stage_with_retry.await_count, 2)

    async def test_reconciliation_pins_dependency_to_inherited_version(self):
        gen = self._make_generator()
        gen._resolver.get_installed_evrs = AsyncMock(
            return_value={
                "aarch64": {"libatomic": {"14.3.1-4.4.el10"}},
                "ppc64le": {"libatomic": {"14.3.1-4.4.el10"}},
                "s390x": {},
                "x86_64": {},
            }
        )
        first = self._make_lockfile({"s390x": [("libatomic", "14.3.1-4.5.el10_2", "https://repo/new.rpm")]})
        pinned = self._make_lockfile({"s390x": [("libatomic", "14.3.1-4.4.el10", "https://repo/old.rpm")]})
        gen._resolve_stage_with_retry = AsyncMock(side_effect=[first, pinned, first, LockfileData()])
        args = (
            [],
            ["aarch64", "ppc64le", "s390x", "x86_64"],
            ["openvswitch3.5"],
            "registry.example.com/coreos/base@sha256:test",
            "rhcos-node-image-rhel10",
            0,
        )
        self.assertEqual(await gen._resolve_with_reconciliation(*args), pinned)
        retry = gen._resolve_stage_with_retry.await_args
        self.assertEqual(retry.args[2], ["openvswitch3.5"])
        self.assertEqual(retry.kwargs["arch_specific_packages"], {"s390x": ["libatomic-14.3.1-4.4.el10"]})

        with self.assertRaisesRegex(RuntimeError, "libatomic on s390x: expected inherited EVR"):
            await gen._resolve_with_reconciliation(*args)

    async def test_same_run_extensions_use_node_image_versions(self):
        """
        Pass base RPM versions through the node's final stage to the extensions solver.
        """
        arches = ["aarch64", "s390x"]
        base = "registry.example.com/coreos/base@sha256:test"
        promised = (
            "registry.redhat.io/openshift/art-images-base:"
            "rhcos-node-image-container-v5.1.0-202612031149.p2.g879cae9.assembly.stream.el10"
        )
        inventory = {"aarch64": {"libatomic": {"1.0-1"}}, "s390x": {}}
        initial = self._make_lockfile({arch: [("libatomic", "2.0-1", "https://repo/new.rpm")] for arch in arches})
        pinned = self._make_lockfile({arch: [("libatomic", "1.0-1", "https://repo/old.rpm")] for arch in arches})
        metadata = [
            MagicMock(distgit_key=name, qualified_key=name, config={})
            for name in ("rhcos-node-image-rhel10", "rhcos-node-extensions-rhel10")
        ]
        for image_meta in metadata:
            image_meta.get_arches.return_value = arches
            image_meta.get_enabled_repos.return_value = {"repo"}
            image_meta.is_cross_arch_enabled.return_value = False
        repo = MagicMock(cs_optional=False)
        repo.baseurl.return_value = "https://repo/"
        repo.content_set.return_value = "test-repo"
        resolver = MagicMock()
        resolver.get_installed_evrs = AsyncMock(return_value=inventory)
        resolver.resolve = AsyncMock(side_effect=[LockfileData(), LockfileData(), initial, pinned])

        with TemporaryDirectory() as temporary_dir:
            root = Path(temporary_dir)
            node_dir, extensions_dir = (root / image_meta.qualified_key for image_meta in metadata)
            node_dir.mkdir()
            (node_dir / "Dockerfile").write_text(
                f"FROM {base} AS build\n"
                "RUN go clean -cache || true\n"
                "COPY build-node-image.sh /tmp/art-build-node-image.sh\n"
                "RUN bash /tmp/art-build-node-image.sh\n"
                "FROM build\n"
                "RUN go clean -cache || true\n"
                "COPY --from=build /usr/share/buildinfo /usr/share/buildinfo\n"
            )
            (node_dir / "build-node-image.sh").write_text(
                "dnf --disablerepo=* versionlock add '*'\ndnf install -y node\ndnf versionlock clear\n"
            )
            (extensions_dir / "extensions").mkdir(parents=True)
            (extensions_dir / "Dockerfile").write_text(
                f"FROM {promised}\nWORKDIR /os\nADD . .\nRUN sed -e 's/--repo=foo//' extensions/build.sh | bash\n"
            )
            (extensions_dir / "extensions/build.sh").write_text(
                "dnf --disablerepo=* versionlock add '*'\nfor subcommand in install reinstall; do\n"
                "    dnf \"$subcommand\" --downloadonly libatomic\ndone\ndnf versionlock clear\n"
            )
            with (
                patch("doozerlib.lockfile_prototype.rebaser_hooks.RpmResolver", return_value=resolver),
                patch.object(ContainerImageHelper, "resolve_to_digest", AsyncMock(return_value=base)),
            ):
                cache = await generate_lockfile(metadata[0], node_dir, {"repo": repo}, root, root, [base, "build"])
                await generate_lockfile(
                    metadata[1], extensions_dir, {"repo": repo}, root, root, [promised], {0: metadata[0]}, cache
                )
                cache.cleanup()
            self.assertEqual(metadata[0].lockfile_inherited_rpms, inventory)
            resolver.get_installed_evrs.assert_awaited_once_with(base, arches)
            self.assertIsNone(resolver.resolve.await_args.kwargs["image_pullspec"])
            self.assertEqual(
                resolver.resolve.await_args.args[0].packages,
                [ArchSpecificPackage(name="libatomic-1.0-1", arches={"only": arch}) for arch in arches],
            )
            result = yaml.safe_load((extensions_dir / "rpms.lock.yaml").read_text())
            self.assertEqual(LockfileData.model_validate(result), pinned)

    async def test_reconciliation_rejects_conflicting_inherited_versions(self):
        gen = self._make_generator()
        gen._resolver.get_installed_evrs = AsyncMock(
            return_value={
                "aarch64": {"libatomic": {"14.3.1-4.4.el10"}},
                "ppc64le": {"libatomic": {"14.3.1-4.5.el10_2"}},
                "s390x": {},
            }
        )
        first = self._make_lockfile({"s390x": [("libatomic", "14.3.1-4.5.el10_2", "https://repo/new.rpm")]})
        gen._resolve_stage_with_retry = AsyncMock(return_value=first)

        with self.assertRaisesRegex(
            RuntimeError, "conflicting inherited RPM versions for libatomic: aarch64=.*ppc64le="
        ):
            await gen._resolve_with_reconciliation(
                [],
                ["aarch64", "ppc64le", "s390x"],
                ["openvswitch3.5"],
                "registry.example.com/coreos/base@sha256:test",
                "rhcos-node-image-rhel10",
                0,
            )
        gen._resolve_stage_with_retry.assert_awaited_once()

    async def test_reconciliation_checks_dependency_introduced_by_retry(self):
        gen = self._make_generator()
        gen._resolver.get_installed_evrs = AsyncMock(return_value={"aarch64": {"compat": {"1.0-1.el10"}}, "s390x": {}})
        first = self._make_lockfile(
            {
                "aarch64": [("libatomic", "1.0-1.el10", "https://arm/libatomic-1.rpm")],
                "s390x": [("libatomic", "2.0-1.el10", "https://z/libatomic-2.rpm")],
            }
        )
        for evr in ("1.0-1.el10", "2.0-1.el10"):
            with self.subTest(evr=evr):
                retry = self._make_lockfile(
                    {
                        "aarch64": [("libatomic", "1.0-1.el10", "https://arm/libatomic-1.rpm")],
                        "s390x": [
                            ("libatomic", "1.0-1.el10", "https://z/libatomic-1.rpm"),
                            ("compat", evr, "https://z/compat.rpm"),
                        ],
                    }
                )
                gen._resolve_stage_with_retry = AsyncMock(side_effect=[first, retry])
                result = gen._resolve_with_reconciliation(
                    [],
                    ["aarch64", "s390x"],
                    ["openvswitch3.5"],
                    "registry.example.com/coreos/base@sha256:test",
                    "test-image",
                    0,
                )
                if evr == "1.0-1.el10":
                    self.assertEqual(await result, retry)
                else:
                    with self.assertRaisesRegex(RuntimeError, r"compat \(s390x=2.0-1.el10\).*1.0-1.el10"):
                        await result

    async def test_dockerfile_pin_pass_rejects_conflicting_dependency_evr(self):
        gen = self._make_generator()
        reconciled = self._make_lockfile(
            {"s390x": [("libatomic", "14.3.1-4.4.el10", "https://repo/libatomic-4.4.rpm")]}
        )
        gen._resolver.resolve = AsyncMock(
            return_value=self._make_lockfile(
                {
                    "s390x": [
                        ("openvswitch3.5", "3.5.0-1.el10", "https://repo/openvswitch.rpm"),
                        ("libatomic", "14.3.1-4.5.el10_2", "https://repo/libatomic-4.5.rpm"),
                    ],
                }
            )
        )

        with self.assertRaisesRegex(RuntimeError, "conflicting EVRs for libatomic on s390x"):
            await gen._pin_missing_dockerfile_packages(
                reconciled,
                ["openvswitch3.5"],
                [],
                ["s390x"],
                "registry.example.com/coreos/base@sha256:test",
                "test-image",
                0,
            )

    async def test_dockerfile_pins_check_versions_inherited_on_other_arches(self):
        gen = self._make_generator()
        image = "quay.io/example/base@sha256:test"
        gen.downstream_parents = [image]
        gen._container.resolve_to_digest = AsyncMock(return_value=image)
        gen._get_base_image_packages = AsyncMock(
            return_value=[ArchSpecificPackage(name="target", arches={"only": "s390x"})]
        )
        gen._resolve_with_reconciliation = AsyncMock(return_value=LockfileData())
        gen._resolver.get_installed_evrs = AsyncMock(return_value={"aarch64": {"compat": {"1.0-1"}}, "s390x": {}})
        entries = [{"instruction": "FROM", "value": image}, {"instruction": "RUN", "value": "dnf install target"}]
        for evr in ("0:1.0-1", "2.0-1"):
            with self.subTest(evr=evr):
                gen._resolver.resolve = AsyncMock(
                    return_value=self._make_lockfile(
                        {
                            "s390x": [
                                ("compat", evr, "https://repo/compat.rpm"),
                                ("target", "3.0-1", "https://repo/target.rpm"),
                            ]
                        }
                    )
                )
                validation = gen._resolve_all_stages(
                    1, {}, {}, {0}, set(), [], ["aarch64", "s390x"], "test-image", Path("Dockerfile"), entries
                )
                if evr == "2.0-1":
                    with self.assertRaisesRegex(RuntimeError, r"compat \(s390x=2.0-1\)"):
                        await validation
                else:
                    self.assertEqual(await validation, [gen._resolver.resolve.return_value])


class TestExtractRhelVersionFromPullspec(unittest.TestCase):
    def test_rhel_8_golang_tag(self):
        ps = "registry.ci.openshift.org/ocp/builder:rhel-8-golang-1.25-openshift-4.21"
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec(ps), 8)

    def test_rhel_9_golang_tag(self):
        ps = "registry.ci.openshift.org/ocp/builder:rhel-9-golang-1.25"
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec(ps), 9)

    def test_ubi_9_in_path_with_generic_tag(self):
        # ubi9 in image name is enough to detect el9 even with a generic tag like "latest"
        ps = "registry.access.redhat.com/ubi9/ubi-minimal:latest"
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec(ps), 9)

    def test_ubi_9_digest_only(self):
        # digest-only with ubi9 in path: ubi9 detected from image name
        ps = "registry.redhat.io/ubi9/ubi@sha256:d3e61197e0f96aee94872141b429f63eadb939de95a25fe6b504843f427b7a3f"
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec(ps), 9)

    def test_ubi_9_in_tag(self):
        ps = "registry.access.redhat.com/ubi9/ubi-minimal:ubi-9-minimal"
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec(ps), 9)

    def test_nvr_el8_tag(self):
        ps = "registry.redhat.io/openshift/art-images-base:openshift-golang-builder-container-v1.25.9-202605121249.p2.g2aa6a05.el8"
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec(ps), 8)

    def test_nvr_el9_tag(self):
        ps = "registry.redhat.io/openshift/art-images-base:openshift-golang-builder-container-v1.25.9-202605121249.p2.g2aa6a05.el9"
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec(ps), 9)

    def test_digest_only_returns_none(self):
        ps = "quay.io/test/builder@sha256:abc123def456"
        self.assertIsNone(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec(ps))

    def test_no_colon_returns_none(self):
        self.assertIsNone(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec("builder_stage"))

    def test_ubi9_bare_path_no_tag_no_digest(self):
        # Bare path with no tag or digest: path-based match still works
        ps = "registry.access.redhat.com/ubi9/ubi"
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec(ps), 9)

    def test_unrecognized_tag_returns_none(self):
        ps = "quay.io/test/builder:latest"
        self.assertIsNone(RpmLockfilePrototypeGenerator._extract_rhel_version_from_pullspec(ps))


class TestExtractRhelVersionFromRepos(unittest.TestCase):
    def test_rhel9_baseos_content_set(self):
        repos = [
            RepoEntry(repoid="rhel-9-for-x86_64-baseos-e4s-rpms__9_DOT_6", baseurl="https://example.com/baseos/"),
        ]
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_repos(repos), 9)

    def test_rhel8_content_set(self):
        repos = [
            RepoEntry(repoid="rhel-8-for-x86_64-baseos-rpms", baseurl="https://example.com/baseos/"),
        ]
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_repos(repos), 8)

    def test_no_rhel_in_repoid_returns_none(self):
        repos = [
            RepoEntry(repoid="custom-repo-rpms", baseurl="https://example.com/custom/"),
        ]
        self.assertIsNone(RpmLockfilePrototypeGenerator._extract_rhel_version_from_repos(repos))

    def test_empty_repos_returns_none(self):
        self.assertIsNone(RpmLockfilePrototypeGenerator._extract_rhel_version_from_repos([]))

    def test_first_rhel_repo_wins(self):
        repos = [
            RepoEntry(repoid="custom-repo", baseurl="https://example.com/custom/"),
            RepoEntry(repoid="rhel-9-for-x86_64-appstream-rpms", baseurl="https://example.com/appstream/"),
        ]
        self.assertEqual(RpmLockfilePrototypeGenerator._extract_rhel_version_from_repos(repos), 9)


class TestHasRhelVersionMismatch(unittest.TestCase):
    def _make_generator(self) -> RpmLockfilePrototypeGenerator:
        repos = MagicMock()
        return RpmLockfilePrototypeGenerator(
            repos=repos,
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=MagicMock(spec=ContainerImageHelper),
            resolver=MagicMock(spec=RpmResolver),
        )

    def test_el8_builder_el9_repos_is_mismatch(self):
        gen = self._make_generator()
        gen.downstream_parents = [
            "registry.redhat.io/openshift/art-images-base:openshift-golang-builder-container-v1.25.9.el8",
            "quay.io/test/base:rhel-9",
        ]
        repos = [RepoEntry(repoid="rhel-9-for-x86_64-baseos-rpms", baseurl="https://example.com/")]
        self.assertTrue(gen._has_rhel_version_mismatch(0, repos, "test-img"))

    def test_el9_builder_el9_repos_no_mismatch(self):
        gen = self._make_generator()
        gen.downstream_parents = [
            "registry.ci.openshift.org/ocp/builder:rhel-9-golang-1.25",
        ]
        repos = [RepoEntry(repoid="rhel-9-for-x86_64-baseos-rpms", baseurl="https://example.com/")]
        self.assertFalse(gen._has_rhel_version_mismatch(0, repos, "test-img"))

    def test_undetectable_builder_returns_false(self):
        gen = self._make_generator()
        gen.downstream_parents = [
            "quay.io/test/builder@sha256:abc123",
        ]
        repos = [RepoEntry(repoid="rhel-9-for-x86_64-baseos-rpms", baseurl="https://example.com/")]
        self.assertFalse(gen._has_rhel_version_mismatch(0, repos, "test-img"))

    def test_undetectable_repos_returns_false(self):
        gen = self._make_generator()
        gen.downstream_parents = [
            "registry.ci.openshift.org/ocp/builder:rhel-8-golang-1.25",
        ]
        repos = [RepoEntry(repoid="custom-repo", baseurl="https://example.com/")]
        self.assertFalse(gen._has_rhel_version_mismatch(0, repos, "test-img"))

    def test_stage_alias_returns_false(self):
        gen = self._make_generator()
        gen.downstream_parents = ["builder_stage"]
        repos = [RepoEntry(repoid="rhel-9-for-x86_64-baseos-rpms", baseurl="https://example.com/")]
        self.assertFalse(gen._has_rhel_version_mismatch(0, repos, "test-img"))

    def test_out_of_range_stage_returns_false(self):
        gen = self._make_generator()
        gen.downstream_parents = []
        repos = [RepoEntry(repoid="rhel-9-for-x86_64-baseos-rpms", baseurl="https://example.com/")]
        self.assertFalse(gen._has_rhel_version_mismatch(5, repos, "test-img"))


class TestRhelMismatchEndToEnd(unittest.TestCase):
    """
    End-to-end: builder stage with el8 pullspec + el9 repos has no repos
    that can soundly resolve its packages (mixing el8 and el9 repos in
    one rpm-lockfile-prototype call breaks module resolution), so the
    whole stage's packages must be skipped rather than resolved against
    the wrong RHEL major.
    """

    def _make_mock_repos(self) -> MagicMock:
        repos = MagicMock()
        baseos = MagicMock()
        baseos.name = "rhel-9-baseos-rpms"
        baseos.baseurl.return_value = "https://example.com/baseos/x86_64/os/"
        baseos.content_set.return_value = "rhel-9-for-x86_64-baseos-rpms"
        baseos.cs_optional = False
        baseos._data.conf.get.return_value = {}
        repo_map = {"rhel-9-baseos-rpms": baseos}
        repos.__getitem__ = lambda self_repos, key: repo_map[key]
        return repos

    def _make_mock_image_meta(self) -> MagicMock:
        meta = MagicMock()
        meta.distgit_key = "hive"
        meta.get_arches.return_value = ["x86_64"]
        meta.get_enabled_repos.return_value = {"rhel-9-baseos-rpms"}
        meta.is_lockfile_generation_enabled.return_value = True
        lockfile_config = MagicMock()
        lockfile_config.get.return_value = None
        meta.config.konflux.cachi2.lockfile = lockfile_config
        return meta

    def test_el8_builder_skips_entire_stage(self):
        """
        Stage 0 (el8 builder) is skipped due to RHEL version mismatch.
        Stage 1 (final, base-rhel9) is still resolved even though it has
        no install commands — the upstream tool handles package extraction
        and the resolver is called for every non-skipped stage.
        """
        container = MagicMock(spec=ContainerImageHelper)
        container.resolve_to_digest = AsyncMock(side_effect=lambda p: p.split(":")[0] + "@sha256:abc123")
        container.get_installed_packages = AsyncMock(return_value=["gcc", "glibc", "readline"])
        container.read_file_from_image = AsyncMock(return_value="")

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(return_value=FAKE_LOCKFILE_DATA.model_copy(deep=True))

        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )
        generator.downstream_parents = [
            "registry.redhat.io/openshift/art-images-base:golang-builder-v1.25.el8",
            "quay.io/test/base:rhel-9-base",
        ]

        with tempfile.TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM golang-builder AS builder_el8\n"
                "RUN dnf install -y subscription-manager\n"
                "\n"
                "FROM base-rhel9\n"
                "COPY --from=builder_el8 /bin/app /usr/bin/app\n"
            )
            asyncio.run(generator.generate_lockfile(self._make_mock_image_meta(), dest_dir))

            # Stage 0 (el8 builder, el9-only repos) must be skipped entirely.
            # Stage 1 (final) is resolved even with no install commands.
            resolver.resolve.assert_called_once()
            self.assertTrue((dest_dir / "rpms.lock.yaml").exists())


class TestDetectStagesWithBareUpdates(unittest.TestCase):
    """
    Tests for _detect_stages_with_bare_updates.
    """

    def _entries_from_dockerfile(self, content: str) -> list[dict]:
        """
        Parse Dockerfile content into DockerfileParser structure entries.
        """
        from dockerfile_parse import DockerfileParser

        with tempfile.TemporaryDirectory() as tmpdir:
            df_path = Path(tmpdir) / "Dockerfile"
            df_path.write_text(content)
            return DockerfileParser(str(df_path)).structure

    def test_bare_dnf_update(self):
        entries = self._entries_from_dockerfile("FROM base\nRUN dnf -y update && yum clean all\n")
        result = _detect_stages_with_bare_updates(entries)
        self.assertEqual(result, {0})

    def test_bare_yum_update(self):
        entries = self._entries_from_dockerfile("FROM base\nRUN yum update -y && yum clean all\n")
        result = _detect_stages_with_bare_updates(entries)
        self.assertEqual(result, {0})

    def test_bare_microdnf_update(self):
        entries = self._entries_from_dockerfile("FROM base\nRUN microdnf update && microdnf clean all\n")
        result = _detect_stages_with_bare_updates(entries)
        self.assertEqual(result, {0})

    def test_bare_upgrade(self):
        entries = self._entries_from_dockerfile("FROM base\nRUN dnf upgrade -y && dnf clean all\n")
        result = _detect_stages_with_bare_updates(entries)
        self.assertEqual(result, {0})

    def test_named_update_not_detected(self):
        entries = self._entries_from_dockerfile("FROM base\nRUN dnf update -y openssl && dnf clean all\n")
        result = _detect_stages_with_bare_updates(entries)
        self.assertEqual(result, set())

    def test_install_only_not_detected(self):
        entries = self._entries_from_dockerfile("FROM base\nRUN dnf install -y nfs-utils\n")
        result = _detect_stages_with_bare_updates(entries)
        self.assertEqual(result, set())

    def test_multi_stage_detects_correct_stage(self):
        entries = self._entries_from_dockerfile(
            "FROM builder AS build\n"
            "RUN dnf install -y gcc\n"
            "\n"
            "FROM base\n"
            "RUN dnf -y update && yum clean all\n"
            "RUN dnf install -y nfs-utils\n"
        )
        result = _detect_stages_with_bare_updates(entries)
        self.assertEqual(result, {1})

    def test_no_run_commands(self):
        entries = self._entries_from_dockerfile("FROM base\nCOPY . /app\n")
        result = _detect_stages_with_bare_updates(entries)
        self.assertEqual(result, set())


class TestDetectStagesWithInstallrootOnly(unittest.TestCase):
    """Tests for _detect_stages_with_installroot_only."""

    def test_detects_only_installroot_stages(self):
        entries = [
            {"instruction": "FROM", "value": "base"},
            {"instruction": "RUN", "value": "dnf install -y normal-package"},
            {"instruction": "FROM", "value": "base"},
            {
                "instruction": "RUN",
                "value": "dnf --installroot=/mnt/rootfs install -y root-package",
            },
        ]

        result = _detect_stages_with_installroot_only(entries)

        self.assertEqual(result, {1})

    def test_excludes_mixed_stages(self):
        entries = [
            {"instruction": "FROM", "value": "base"},
            {
                "instruction": "RUN",
                "value": ("dnf install -y normal-package && dnf --installroot=/mnt/rootfs install -y root-package"),
            },
        ]

        result = _detect_stages_with_installroot_only(entries)

        self.assertEqual(result, set())

    def test_excludes_stages_with_normal_updates(self):
        entries = [
            {"instruction": "FROM", "value": "base"},
            {
                "instruction": "RUN",
                "value": ("dnf --installroot=/mnt/rootfs install -y root-package && dnf update -y normal-package"),
            },
        ]

        result = _detect_stages_with_installroot_only(entries)

        self.assertEqual(result, set())

    def test_excludes_stages_with_normal_fallback_commands(self):
        entries = [
            {"instruction": "FROM", "value": "base"},
            {
                "instruction": "RUN",
                "value": "dnf --installroot=/mnt/rootfs install root-pkg || dnf install fallback-pkg",
            },
        ]

        result = _detect_stages_with_installroot_only(entries)

        self.assertEqual(result, set())


class TestBareUpdateUpgradeResolution(unittest.TestCase):
    """
    Tests for bare update upgrade package resolution in generate_lockfile
    and _resolve_stage_with_retry.
    """

    def _make_mock_repos(self) -> MagicMock:
        repos = MagicMock()
        baseos = MagicMock()
        baseos.name = "rhel-9-baseos-rpms"
        baseos.baseurl.return_value = "https://example.com/baseos/x86_64/os/"
        baseos.content_set.return_value = "rhel-9-for-x86_64-baseos-rpms"
        baseos.cs_optional = False
        baseos._data.conf = {}
        repo_map = {"rhel-9-baseos-rpms": baseos}
        repos.__getitem__ = lambda self_repos, key: repo_map[key]
        return repos

    def _make_mock_image_meta(self) -> MagicMock:
        meta = MagicMock()
        meta.distgit_key = "ose-frr"
        meta.get_arches.return_value = ["x86_64"]
        meta.get_enabled_repos.return_value = {"rhel-9-baseos-rpms"}
        meta.is_lockfile_generation_enabled.return_value = True
        meta.is_cross_arch_enabled.return_value = False
        return meta

    def test_bare_update_passes_upgrade_packages(self):
        """
        When a non-final stage has a bare dnf update, base image packages
        should be passed as upgradePackages to the resolver.
        """
        container = MagicMock(spec=ContainerImageHelper)
        container.resolve_to_digest = AsyncMock(side_effect=lambda p: p + "@sha256:abc123")
        container.get_installed_packages = AsyncMock(return_value=["glibc", "openssl", "rpm"])
        container.read_file_from_image = AsyncMock(return_value="")

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(return_value=FAKE_LOCKFILE_DATA.model_copy(deep=True))

        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )
        generator.downstream_parents = [
            "quay.io/test/builder:latest",
            "quay.io/test/base:latest",
        ]

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM builder AS build\n"
                "RUN dnf -y update && yum clean all\n"
                "RUN dnf install -y gcc\n"
                "\n"
                "FROM base\n"
                "COPY --from=build /app /app\n"
            )

            asyncio.run(generator.generate_lockfile(self._make_mock_image_meta(), dest_dir))

        # Stage 0 has bare update — resolver should receive upgradePackages
        calls = resolver.resolve.call_args_list
        self.assertGreaterEqual(len(calls), 1)
        first_config = calls[0].args[0]
        upgrade_names = [
            package if isinstance(package, str) else package.name for package in first_config.upgradePackages
        ]
        self.assertIn("glibc", upgrade_names)
        self.assertIn("openssl", upgrade_names)

    def test_arch_scoped_upgrade_targets_are_not_deduplicated_by_name(self):
        """
        Architecture-scoped upgrade targets with the same name must retain each scope.
        """
        container = MagicMock(spec=ContainerImageHelper)
        container.resolve_to_digest = AsyncMock(side_effect=lambda p: p)
        container.get_installed_packages = AsyncMock(return_value=[])
        container.read_file_from_image = AsyncMock(return_value="")

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(return_value=FAKE_LOCKFILE_DATA.model_copy(deep=True))
        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )

        scoped_upgrade_targets = [
            ArchSpecificPackage(name="glibc", arches={"only": "x86_64"}),
            ArchSpecificPackage(name="glibc", arches={"only": "aarch64"}),
        ]
        repos = [RepoEntry(repoid="baseos", baseurl="https://example.com/$basearch/")]

        result = asyncio.run(
            generator._resolve_stage_with_retry(
                repo_list=repos,
                arches=["x86_64", "aarch64"],
                packages=[],
                image_pullspec="quay.io/test/base@sha256:abc123",
                distgit_key="test-image",
                stage_num=0,
                reinstall_packages=["glibc"],
                upgrade_packages=scoped_upgrade_targets,
            )
        )

        self.assertIsNotNone(result)
        config = resolver.resolve.call_args.args[0]
        self.assertEqual(config.upgradePackages, ["glibc", *scoped_upgrade_targets])

    def test_absent_arch_scoped_upgrade_targets_are_dropped_in_one_retry(self):
        """
        When RPMDB data contradicts upgrade targets, drop all absent targets
        for the failed architecture together instead of one DNF error at a time.
        """
        container = MagicMock(spec=ContainerImageHelper)
        container.get_installed_packages_from_rpmdb = AsyncMock(return_value=["installed-pkg"])

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(
            side_effect=[
                RuntimeError(
                    "Running solver for x86_64\n"
                    "Package absent-one available, but not installed.\n"
                    "No match for argument: absent-one"
                ),
                FAKE_LOCKFILE_DATA.model_copy(deep=True),
            ]
        )
        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )
        repo_list = [RepoEntry(repoid="baseos", baseurl="https://example.com/$basearch/")]
        upgrade_targets = [
            ArchSpecificPackage(name="absent-one", arches={"only": "x86_64"}),
            ArchSpecificPackage(name="absent-two", arches={"only": "x86_64"}),
            ArchSpecificPackage(name="installed-pkg", arches={"only": "x86_64"}),
            ArchSpecificPackage(name="arm-pkg", arches={"only": "aarch64"}),
        ]

        result = asyncio.run(
            generator._resolve_stage_with_retry(
                repo_list=repo_list,
                arches=["x86_64", "aarch64"],
                packages=[],
                image_pullspec="quay.io/test/base@sha256:abc123",
                distgit_key="test-image",
                stage_num=0,
                upgrade_packages=upgrade_targets,
            )
        )

        self.assertIsNotNone(result)
        self.assertEqual(resolver.resolve.await_count, 2)
        container.get_installed_packages_from_rpmdb.assert_awaited_once_with(
            "quay.io/test/base@sha256:abc123", "x86_64"
        )
        retry_config = resolver.resolve.call_args_list[1].args[0]
        self.assertEqual(
            retry_config.upgradePackages,
            [
                ArchSpecificPackage(name="installed-pkg", arches={"only": "x86_64"}),
                ArchSpecificPackage(name="arm-pkg", arches={"only": "aarch64"}),
            ],
        )

    def test_rpmdb_is_not_queried_for_unscoped_upgrade_targets(self):
        """
        Plain upgrade targets use the existing bulk-drop path without an RPMDB query.
        """
        container = MagicMock(spec=ContainerImageHelper)
        container.get_installed_packages_from_rpmdb = AsyncMock(return_value=["installed-pkg"])

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(
            side_effect=[
                RuntimeError(
                    "Running solver for x86_64\n"
                    "Package absent-one available, but not installed.\n"
                    "No match for argument: absent-one"
                ),
                FAKE_LOCKFILE_DATA.model_copy(deep=True),
            ]
        )
        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )
        repo_list = [RepoEntry(repoid="baseos", baseurl="https://example.com/$basearch/")]

        result = asyncio.run(
            generator._resolve_stage_with_retry(
                repo_list=repo_list,
                arches=["x86_64"],
                packages=[],
                image_pullspec="quay.io/test/base@sha256:abc123",
                distgit_key="test-image",
                stage_num=0,
                upgrade_packages=["absent-one"],
            )
        )

        self.assertIsNotNone(result)
        self.assertTrue(generator.upgrades_dropped)
        container.get_installed_packages_from_rpmdb.assert_not_awaited()
        self.assertEqual(resolver.resolve.await_count, 2)
        retry_config = resolver.resolve.call_args_list[1].args[0]
        self.assertEqual(retry_config.upgradePackages, [])

    def test_upgrade_packages_dropped_on_failure(self):
        """
        When upgrade packages from bare updates cause resolution failure,
        they are all dropped and upgrades_dropped is set to True.
        """
        call_count = 0

        async def mock_resolve(config, image_pullspec=None, **kwargs):
            nonlocal call_count
            call_count += 1
            if config.upgradePackages and "glibc" in config.upgradePackages:
                raise RuntimeError("No match for argument: glibc")
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        container = MagicMock(spec=ContainerImageHelper)
        container.resolve_to_digest = AsyncMock(side_effect=lambda p: p)
        container.get_installed_packages = AsyncMock(return_value=[])
        container.read_file_from_image = AsyncMock(return_value="")

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(side_effect=mock_resolve)

        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )

        repos = [RepoEntry(repoid="baseos", baseurl="https://example.com/$basearch/")]

        result = asyncio.run(
            generator._resolve_stage_with_retry(
                repo_list=repos,
                arches=["x86_64"],
                packages=[],
                image_pullspec="quay.io/test/base@sha256:abc123",
                distgit_key="test-image",
                stage_num=0,
                upgrade_packages=["glibc", "openssl", "rpm"],
            )
        )

        self.assertIsNotNone(result)
        self.assertTrue(generator.upgrades_dropped)
        # First call fails (glibc in upgradePackages), second succeeds without them
        self.assertEqual(call_count, 2)

    def test_bare_update_final_stage_disables_reinstall(self):
        """
        When the final stage has a bare dnf update, reinstallPackages
        must be cleared to avoid pinning installed EVRs which would
        silently suppress the upgrade.
        """
        container = MagicMock(spec=ContainerImageHelper)
        container.resolve_to_digest = AsyncMock(side_effect=lambda p: p + "@sha256:abc123")
        container.get_installed_packages = AsyncMock(return_value=["glibc", "openssl"])
        container.read_file_from_image = AsyncMock(return_value="")

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(return_value=FAKE_LOCKFILE_DATA.model_copy(deep=True))

        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )
        generator.downstream_parents = ["quay.io/test/base:latest"]

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM base\nRUN dnf install -y gcc\nRUN dnf -y update && yum clean all\n"
            )

            asyncio.run(generator.generate_lockfile(self._make_mock_image_meta(), dest_dir))

        # Final stage has bare update — resolver should receive
        # upgradePackages but NOT reinstallPackages
        calls = resolver.resolve.call_args_list
        self.assertGreaterEqual(len(calls), 1)
        config = calls[0].args[0]
        upgrade_names = [package if isinstance(package, str) else package.name for package in config.upgradePackages]
        self.assertIn("glibc", upgrade_names)
        self.assertEqual(config.reinstallPackages, [])

    def test_bare_update_stage_alias_drops_upgrades(self):
        """
        When a stage with a bare update uses a stage alias (no pullspec),
        upgrades_dropped must be set so the bare update is stripped.
        """
        container = MagicMock(spec=ContainerImageHelper)
        container.resolve_to_digest = AsyncMock(side_effect=lambda p: p + "@sha256:abc123")
        container.get_installed_packages = AsyncMock(return_value=[])
        container.read_file_from_image = AsyncMock(return_value="")

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(return_value=FAKE_LOCKFILE_DATA.model_copy(deep=True))

        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )
        # Stage 0 is a stage alias (no "/"), stage 1 is real
        generator.downstream_parents = ["build", "quay.io/test/base:latest"]

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM scratch AS build\nRUN dnf -y update && yum clean all\n\nFROM base\nCOPY --from=build /app /app\n"
            )

            asyncio.run(generator.generate_lockfile(self._make_mock_image_meta(), dest_dir))

        self.assertTrue(generator.upgrades_dropped)

    def test_bare_update_non_final_stage_uses_fallback_as_extra_packages(self):
        """
        When a non-final stage has a bare dnf update and the parent was rebased
        in the same run (parent_source_dirs entry exists), _determine_stage_pullspec
        returns None. Instead of dropping upgrades, fallback_installed data should
        be used as extra_packages for resolution.
        """
        container = MagicMock(spec=ContainerImageHelper)
        container.resolve_to_digest = AsyncMock(side_effect=lambda p: p + "@sha256:abc123")
        container.get_installed_packages = AsyncMock(return_value=[])
        container.read_file_from_image = AsyncMock(return_value="")

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(return_value=FAKE_LOCKFILE_DATA.model_copy(deep=True))

        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )
        generator.downstream_parents = [
            "quay.io/test/builder:latest",
            "quay.io/test/base:latest",
        ]
        # Stage 0 parent was rebased in the same run → bare mode
        generator.parent_source_dirs = {0: Path("/some/parent/dir")}
        generator.fallback_installed = {0: ["glibc", "openssl", "rpm"]}

        captured_configs: list[RpmsInConfig] = []

        async def capture_resolve(config, image_pullspec=None, **kwargs):
            captured_configs.append(config)
            return FAKE_LOCKFILE_DATA.model_copy(deep=True)

        resolver.resolve = AsyncMock(side_effect=capture_resolve)

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM builder AS build\n"
                "RUN dnf -y update && yum clean all\n"
                "RUN dnf install -y gcc\n"
                "\n"
                "FROM base\n"
                "COPY --from=build /app /app\n"
            )

            asyncio.run(generator.generate_lockfile(self._make_mock_image_meta(), dest_dir))

        # Stage 0 should NOT have upgrades_dropped — fallback data was available
        self.assertFalse(generator.upgrades_dropped)

        # Fallback packages should appear in extra packages for stage 0
        self.assertGreaterEqual(len(captured_configs), 1)
        stage0_config = captured_configs[0]
        pkg_names = [p if isinstance(p, str) else p.name for p in stage0_config.packages]
        self.assertIn("glibc", pkg_names)
        self.assertIn("openssl", pkg_names)
        self.assertIn("rpm", pkg_names)

    def test_base_image_package_uses_upgrade_not_reinstall(self):
        """
        Base image packages must go to upgradePackages, NOT reinstallPackages.

        reinstallPackages pins to the installed EVR and overrides DNF's upgrade
        intent — e.g. python3-setuptools 53.0.0 from e4s wins over 67.6.1 in
        the ironic plashet, causing prepare-image.sh's >= 64.0.0 requirement to
        fail at build time.

        Regression: ART-21309 rewrite (612950052) lost the fix from ART-21515
        (055086c65 / PR #3126) that kept base image packages out of reinstall.
        """
        container = MagicMock(spec=ContainerImageHelper)
        container.resolve_to_digest = AsyncMock(side_effect=lambda p: p + "@sha256:abc123")
        container.get_installed_packages = AsyncMock(return_value=["glibc", "python3-setuptools"])
        container.read_file_from_image = AsyncMock(return_value="")

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(return_value=FAKE_LOCKFILE_DATA.model_copy(deep=True))

        generator = RpmLockfilePrototypeGenerator(
            repos=self._make_mock_repos(),
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )
        generator.downstream_parents = ["quay.io/test/base:latest"]

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text("FROM base\nRUN dnf install -y python3-setuptools gcc\n")
            asyncio.run(generator.generate_lockfile(self._make_mock_image_meta(), dest_dir))

        calls = resolver.resolve.call_args_list
        self.assertGreaterEqual(len(calls), 1)
        config = calls[0].args[0]
        # Base image packages must go to upgradePackages so repos can provide
        # newer versions. reinstallPackages pins to the installed EVR and wins
        # over the upgrade request, silently keeping the old version.
        self.assertNotIn("python3-setuptools", config.reinstallPackages)
        upgrade_names = [package if isinstance(package, str) else package.name for package in config.upgradePackages]
        self.assertIn("python3-setuptools", upgrade_names)


class TestExtractInstallPackages(unittest.TestCase):
    """Tests for _extract_install_packages with shell variable resolution."""

    def _entries_from_dockerfile(self, content: str) -> list[dict]:
        from dockerfile_parse import DockerfileParser

        with tempfile.TemporaryDirectory() as tmpdir:
            df_path = Path(tmpdir) / "Dockerfile"
            df_path.write_text(content)
            return DockerfileParser(str(df_path)).structure

    def test_extract_install_direct_package_names(self):
        """Direct package names: yum install -y git gzip → {"git", "gzip"}"""
        entries = self._entries_from_dockerfile("FROM base\nRUN yum install -y git gzip\n")
        result = _extract_install_packages(entries, 0)
        self.assertEqual(result, {"git", "gzip"})

    def test_extract_install_shell_variable_resolution(self):
        """Shell variable: PACKAGES="git gzip" && yum install -y $PACKAGES → {"git", "gzip"}"""
        entries = self._entries_from_dockerfile('FROM base\nRUN PACKAGES="git gzip" && yum install -y $PACKAGES\n')
        result = _extract_install_packages(entries, 0)
        self.assertEqual(result, {"git", "gzip"})

    def test_extract_install_variable_with_appended_values(self):
        """Appended variable: PACKAGES="git" && PACKAGES="$PACKAGES vim" → {"git", "vim"}"""
        entries = self._entries_from_dockerfile(
            'FROM base\nRUN PACKAGES="git" && PACKAGES="$PACKAGES vim" && yum install -y $PACKAGES\n'
        )
        result = _extract_install_packages(entries, 0)
        self.assertEqual(result, {"git", "vim"})

    def test_extract_install_conditional_variable_assignment(self):
        """Conditional assignment (openshift-enterprise-tests pattern): all values accumulated."""
        entries = self._entries_from_dockerfile(
            "FROM base\n"
            'RUN PACKAGES="git gzip util-linux" && \\\n'
            '    if [ $HOSTTYPE = x86_64 ]; then PACKAGES="$PACKAGES python3-cinderclient"; fi && \\\n'
            "    yum install -y $PACKAGES\n"
        )
        result = _extract_install_packages(entries, 0)
        self.assertEqual(result, {"git", "gzip", "util-linux", "python3-cinderclient"})

    def test_extract_install_mixed_direct_and_variable(self):
        """Mixed direct and variable: yum install -y curl $PACKAGES"""
        entries = self._entries_from_dockerfile('FROM base\nRUN PACKAGES="git vim" && yum install -y curl $PACKAGES\n')
        result = _extract_install_packages(entries, 0)
        self.assertEqual(result, {"curl", "git", "vim"})

    def test_extract_install_unknown_variable_skipped(self):
        """Unknown variable (not assigned in same RUN): gracefully skipped."""
        entries = self._entries_from_dockerfile("FROM base\nRUN yum install -y curl $UNKNOWN_VAR\n")
        result = _extract_install_packages(entries, 0)
        self.assertEqual(result, {"curl"})

    def test_extract_install_variables_do_not_leak_across_run_instructions(self):
        """Variables from one RUN should NOT leak into another."""
        entries = self._entries_from_dockerfile(
            "FROM base\nRUN PACKAGES=\"git vim\" && yum install -y $PACKAGES\nRUN yum install -y $PACKAGES curl\n"
        )
        result = _extract_install_packages(entries, 0)
        # First RUN resolves $PACKAGES → {"git", "vim"}.
        # Second RUN has no assignment for PACKAGES → $PACKAGES is skipped,
        # only "curl" is extracted from the second RUN.
        self.assertEqual(result, {"git", "vim", "curl"})


class TestNoRpmsConfig(unittest.IsolatedAsyncioTestCase):
    """
    Tests for no_rpms config flag support in generate_lockfile /
    _resolve_all_stages — stages with no_rpms=true in builder config
    are skipped unconditionally.
    """

    def _make_generator(self, rpmdb_packages: set[str] | None = None) -> RpmLockfilePrototypeGenerator:
        repos = MagicMock()
        baseos = MagicMock()
        baseos.name = "rhel-9-baseos-rpms"
        baseos.baseurl.return_value = "https://example.com/baseos/x86_64/os/"
        baseos.content_set.return_value = "rhel-9-for-x86_64-baseos-rpms"
        baseos.cs_optional = False
        baseos._data.conf.get.return_value = {}
        repo_map = {"rhel-9-baseos-rpms": baseos}
        repos.__getitem__ = lambda self_repos, key: repo_map[key]

        container = MagicMock(spec=ContainerImageHelper)
        container.resolve_to_digest = AsyncMock(
            side_effect=lambda p: p.split(":")[0] + "@sha256:abc123" if ":" in p and "/" in p else p
        )
        container.get_installed_packages = AsyncMock(return_value=[])
        container.get_installed_packages_from_rpmdb = AsyncMock(return_value=rpmdb_packages)
        container.read_file_from_image = AsyncMock(return_value="")

        resolver = MagicMock(spec=RpmResolver)
        resolver.resolve = AsyncMock(return_value=FAKE_LOCKFILE_DATA.model_copy(deep=True))

        gen = RpmLockfilePrototypeGenerator(
            repos=repos,
            working_dir=Path(tempfile.mkdtemp()),
            container_helper=container,
            resolver=resolver,
        )
        gen.logger = MagicMock()
        return gen

    def _make_meta(self, builders: list) -> MagicMock:
        meta = MagicMock()
        meta.distgit_key = "mirror-gui"
        meta.get_arches.return_value = ["x86_64"]
        meta.get_enabled_repos.return_value = {"rhel-9-baseos-rpms"}
        meta.is_lockfile_generation_enabled.return_value = True
        meta.is_cross_arch_enabled.return_value = False
        # Simulate config.get('from', {}).get('builder', [])
        from_config = MagicMock()
        from_config.get.side_effect = lambda key, default=None: builders if key == 'builder' else default
        meta.config.get.side_effect = lambda key, default=None: from_config if key == 'from' else default
        return meta

    async def test_no_rpms_stage_skipped(self):
        """Stage with no_rpms=true in builder config is skipped unconditionally."""
        gen = self._make_generator()
        gen.downstream_parents = [
            "registry.redhat.io/redhat/redhat-operator-index:v4.16",
            "quay.io/test/real-base:latest",
        ]
        meta = self._make_meta(
            [
                {"image": "registry.redhat.io/redhat/redhat-operator-index:v4.16", "no_rpms": True},
            ]
        )

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM redhat-operator-index:v4.16 AS builder\n"
                "RUN dnf install -y gcc\n"
                "\n"
                "FROM real-base\n"
                "COPY --from=builder /app /app\n"
            )
            await gen.generate_lockfile(meta, dest_dir)

        # Stage 0 (no_rpms=true) should be skipped — only stage 1 (final) resolved
        self.assertEqual(gen._resolver.resolve.call_count, 1)
        gen.logger.info.assert_any_call("mirror-gui: stage 0: no_rpms=true in config, skipping RPM resolution")

    async def test_non_final_stage_resolved_regardless_of_rpmdb_probe(self):
        for rpmdb_result in (None, set(), {"glibc", "rpm"}, RuntimeError("RPMDB query failed")):
            with self.subTest(rpmdb_result=rpmdb_result):
                gen = self._make_generator()
                if isinstance(rpmdb_result, Exception):
                    gen._container.get_installed_packages_from_rpmdb.side_effect = rpmdb_result
                else:
                    gen._container.get_installed_packages_from_rpmdb.return_value = rpmdb_result
                gen.downstream_parents = ["quay.io/test/base:latest", "build", "build"]
                meta = self._make_meta([])

                with TemporaryDirectory() as tmpdir:
                    dest_dir = Path(tmpdir)
                    (dest_dir / "Dockerfile").write_text(
                        "FROM base AS build\n"
                        "COPY install.sh /tmp/install.sh\n"
                        "RUN bash /tmp/install.sh\n"
                        "FROM build AS metadata\n"
                        "RUN generate-metadata\n"
                        "FROM build\n"
                        "COPY --from=metadata /metadata /metadata\n"
                    )
                    (dest_dir / "install.sh").write_text("dnf install -y test-package\n")
                    await gen.generate_lockfile(meta, dest_dir)
                    lockfile = yaml.safe_load((dest_dir / "rpms.lock.yaml").read_text())

                resolved_stages = [call.kwargs["stage_num"] for call in gen._resolver.resolve.call_args_list]
                self.assertEqual(resolved_stages, [1, 2, 3])
                self.assertIn(
                    "quay.io/test/base@sha256:", gen._resolver.resolve.call_args_list[0].kwargs["image_pullspec"]
                )
                self.assertTrue(lockfile["arches"])
                gen._container.get_installed_packages_from_rpmdb.assert_not_awaited()

    async def test_literal_scratch_stage_without_runs_not_resolved(self):
        gen = self._make_generator()
        gen.downstream_parents = ["scratch", "quay.io/test/base:latest"]
        meta = self._make_meta([])

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM scratch AS empty\nCOPY artifact /artifact\nFROM base\nCOPY --from=empty /artifact /artifact\n"
            )
            await gen.generate_lockfile(meta, dest_dir)

        self.assertEqual(gen._resolver.resolve.await_count, 1)
        self.assertEqual(gen._resolver.resolve.call_args.kwargs["stage_num"], 2)
        gen._container.get_installed_packages_from_rpmdb.assert_not_awaited()

    async def test_non_final_stage_with_extra_packages_resolved(self):
        gen = self._make_generator()
        gen.downstream_parents = ["quay.io/test/base:latest", "build"]
        gen._container.read_file_from_image.return_value = "extra-pkg"
        meta = self._make_meta([])

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM base AS build\n"
                "RUN dnf install -y $(cat /packages.txt)\n"
                "FROM build\n"
                "COPY --from=build /artifact /artifact\n"
            )
            await gen.generate_lockfile(meta, dest_dir)

        self.assertEqual([call.kwargs["stage_num"] for call in gen._resolver.resolve.call_args_list], [1, 2])
        self.assertIn("extra-pkg", gen._resolver.resolve.call_args_list[0].args[0].packages)
        gen._container.get_installed_packages_from_rpmdb.assert_not_awaited()

    async def test_rpmdb_package_lookup_caches_inconclusive_result(self):
        gen = self._make_generator()
        pullspec = "quay.io/test/base@sha256:cached"

        self.assertIsNone(await gen._get_base_image_rpmdb_packages(pullspec, "x86_64"))
        self.assertIsNone(await gen._get_base_image_rpmdb_packages(pullspec, "x86_64"))

        gen._container.get_installed_packages_from_rpmdb.assert_awaited_once_with(pullspec, "x86_64")

    async def test_no_rpms_false_not_skipped(self):
        """Stage with no_rpms=false in builder config proceeds normally."""
        gen = self._make_generator(rpmdb_packages={"glibc", "openssl"})
        gen.downstream_parents = [
            "quay.io/test/builder:latest",
            "quay.io/test/real-base:latest",
        ]
        meta = self._make_meta(
            [
                {"image": "quay.io/test/builder:latest", "no_rpms": False},
            ]
        )

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM builder AS build\nRUN dnf install -y gcc\n\nFROM real-base\nCOPY --from=build /app /app\n"
            )
            await gen.generate_lockfile(meta, dest_dir)

        # Both stages should be resolved (no_rpms=false does not skip)
        self.assertGreaterEqual(gen._resolver.resolve.call_count, 2)

    async def test_no_rpms_missing_not_skipped(self):
        """Stage without no_rpms key in builder config proceeds normally (backward compat)."""
        gen = self._make_generator(rpmdb_packages={"glibc", "openssl"})
        gen.downstream_parents = [
            "quay.io/test/builder:latest",
            "quay.io/test/real-base:latest",
        ]
        meta = self._make_meta(
            [
                {"image": "quay.io/test/builder:latest"},
            ]
        )

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM builder AS build\nRUN dnf install -y gcc\n\nFROM real-base\nCOPY --from=build /app /app\n"
            )
            await gen.generate_lockfile(meta, dest_dir)

        # Both stages should be resolved (no no_rpms key = not skipped)
        self.assertGreaterEqual(gen._resolver.resolve.call_count, 2)

    async def test_no_rpms_with_packages_still_skipped(self):
        """Stage with no_rpms=true AND extra install packages IS still skipped (config override)."""
        gen = self._make_generator()
        gen.downstream_parents = [
            "quay.io/test/scratch-base:latest",
            "quay.io/test/real-base:latest",
        ]
        meta = self._make_meta(
            [
                {"image": "quay.io/test/scratch-base:latest", "no_rpms": True},
            ]
        )

        with TemporaryDirectory() as tmpdir:
            dest_dir = Path(tmpdir)
            (dest_dir / "Dockerfile").write_text(
                "FROM scratch-base AS builder\n"
                "RUN dnf install -y gcc make cmake\n"
                "\n"
                "FROM real-base\n"
                "COPY --from=builder /app /app\n"
            )
            await gen.generate_lockfile(meta, dest_dir)

        # Stage 0 must be skipped despite having RUN with install packages
        # because no_rpms=true is a config-level override
        self.assertEqual(gen._resolver.resolve.call_count, 1)
        gen.logger.info.assert_any_call("mirror-gui: stage 0: no_rpms=true in config, skipping RPM resolution")
