import asyncio
import gzip
import hashlib
import lzma
import threading
import weakref
from io import BytesIO, StringIO
from tempfile import TemporaryDirectory
from typing import Optional
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import ANY, AsyncMock, MagicMock, Mock, patch

import defusedxml.ElementTree as ET
from aiohttp import ClientResponseError, RequestInfo
from doozerlib import repodata_cache
from doozerlib.assembly_inspector import AssemblyInspector
from doozerlib.repodata import (
    OutdatedRPMFinder,
    Repodata,
    RepodataLoader,
    Rpm,
    RpmModule,
    _is_retryable_repodata_error,
)
from doozerlib.repos import Repo
from multidict import CIMultiDict, CIMultiDictProxy
from ruamel.yaml import YAML
from tenacity import wait_none
from yarl import URL


class TestRpm(TestCase):
    def test_nevra(self):
        rpm = Rpm(
            name="foo",
            epoch=1,
            version="1.2.3",
            release="1.el9",
            arch="x86_64",
            checksum="dummy",
            size=123,
            location="foo.rpm",
            sourcerpm="foo-1.2.3-1.el9.src.rpm",
        )
        self.assertEqual(rpm.nevra, "foo-1:1.2.3-1.el9.x86_64")

    def test_nvr(self):
        rpm = Rpm(
            name="foo",
            epoch=1,
            version="1.2.3",
            release="1.el9",
            arch="x86_64",
            checksum="dummy",
            size=123,
            location="foo.rpm",
            sourcerpm="foo-1.2.3-1.el9.src.rpm",
        )
        self.assertEqual(rpm.nvr, "foo-1.2.3-1.el9")

    def test_compare(self):
        a = Rpm(
            name="foo",
            epoch=1,
            version="1.2.3",
            release="1.el9",
            arch="x86_64",
            checksum="dummy",
            size=123,
            location="foo.rpm",
            sourcerpm="foo-1.2.3-1.el9.src.rpm",
        )
        b = Rpm(
            name="foo",
            epoch=1,
            version="1.10.3",
            release="1.el9",
            arch="x86_64",
            checksum="dummy",
            size=123,
            location="foo.rpm",
            sourcerpm="foo-1.10.3-1.el9.src.rpm",
        )
        self.assertTrue(a.compare(b) < 0)
        a = Rpm(
            name="foo",
            epoch=2,
            version="1.2.3",
            release="1.el9",
            arch="x86_64",
            checksum="dummy",
            size=123,
            location="foo.rpm",
            sourcerpm="foo-1.2.3-1.el9.src.rpm",
        )
        b = Rpm(
            name="foo",
            epoch=1,
            version="1.10.3",
            release="1.el9",
            arch="x86_64",
            checksum="dummy",
            size=123,
            location="foo.rpm",
            sourcerpm="foo-1.10.3-1.el9.src.rpm",
        )
        self.assertTrue(a.compare(b) > 0)
        a = Rpm(
            name="foo",
            epoch=0,
            version="1.2.3",
            release="1.el9",
            arch="x86_64",
            checksum="dummy",
            size=123,
            location="foo.rpm",
            sourcerpm="foo-1.2.3-1.el9.src.rpm",
        )
        b = Rpm(
            name="foo",
            epoch=0,
            version="1.2.3",
            release="1.el9",
            arch="aarch64",
            checksum="dummy",
            size=123,
            location="foo.rpm",
            sourcerpm="foo-1.2.3-1.el9.src.rpm",
        )
        self.assertTrue(a.compare(b) == 0)

    def test_to_dict(self):
        rpm = Rpm(
            name="foo",
            epoch=1,
            version="1.2.3",
            release="1.el9",
            arch="x86_64",
            checksum="dummy",
            size=123,
            location="foo.rpm",
            sourcerpm="foo-1.2.3-1.el9.src.rpm",
        )
        expected = {
            "name": "foo",
            "epoch": "1",
            "version": "1.2.3",
            "release": "1.el9",
            "arch": "x86_64",
            "checksum": "dummy",
            "size": "123",
            "location": "foo.rpm",
            "sourcerpm": "foo-1.2.3-1.el9.src.rpm",
            "nvr": "foo-1.2.3-1.el9",
            "nevra": "foo-1:1.2.3-1.el9.x86_64",
        }
        self.assertEqual(rpm.to_dict(), expected)

    def test_from_nevra(self):
        rpm = Rpm.from_nevra("foo-1:1.2.3-1.el9.x86_64")
        self.assertEqual(rpm.nevra, "foo-1:1.2.3-1.el9.x86_64")

    def test_from_dict(self):
        rpm = Rpm.from_dict(
            {
                "name": "foo",
                "epoch": "1",
                "version": "1.2.3",
                "release": "1.el9",
                "arch": "x86_64",
            }
        )
        self.assertEqual(rpm.nevra, "foo-1:1.2.3-1.el9.x86_64")

    def test_from_metadata(self):
        xml = """
        <package type="rpm" xmlns="http://linux.duke.edu/metadata/common" xmlns:rpm="http://linux.duke.edu/metadata/rpm">
            <name>foo</name>
            <checksum pkgid="YES" type="sha256">b67e2b</checksum>
            <arch>x86_64</arch>
            <size archive="67404" installed="60614" package="80204" />
            <location href="Packages/l/foo-2.3.1-4.el9.aarch64.rpm" />
            <version epoch="1" rel="1.el9" ver="1.2.3" />
            <format>
                <rpm:sourcerpm>foo-2.3.1-4.el9.src.rpm</rpm:sourcerpm>
            </format>
        </package>
        """
        metadata = ET.fromstring(xml)
        rpm = Rpm.from_metadata(metadata)
        self.assertEqual(rpm.nevra, "foo-1:1.2.3-1.el9.x86_64")
        self.assertEqual(rpm.size, 80204)
        self.assertEqual(rpm.location, "Packages/l/foo-2.3.1-4.el9.aarch64.rpm")
        self.assertEqual(rpm.version, "1.2.3")
        self.assertEqual(rpm.sourcerpm, "foo-2.3.1-4.el9.src.rpm")


class TestRpmModule(TestCase):
    def test_from_metadata(self):
        yaml_str = """
        document: modulemd
        version: 2
        data:
            name: container-tools
            stream: rhel8
            version: 8030020201124131330
            context: 830d479e
            arch: x86_64
        """
        metadata = YAML(typ="safe").load(StringIO(yaml_str))
        module = RpmModule.from_metadata(metadata)
        self.assertEqual(module.nsvca, "container-tools:rhel8:8030020201124131330:830d479e:x86_64")
        self.assertEqual(module.requires, {})

    def test_from_metadata_with_dependencies(self):
        yaml_str = """
        document: modulemd
        version: 2
        data:
            name: perl-IO-Socket-SSL
            stream: "2.066"
            version: 8060020220623
            context: 6b8485cb
            arch: x86_64
            dependencies:
                - buildrequires:
                    perl: [5.32]
                    platform: [el8.6.0]
                  requires:
                    perl: [5.32]
                    platform: [el8]
            artifacts:
                rpms:
                    - perl-IO-Socket-SSL-0:2.066-4.module+el8.6.0+13392+6b8485cb.noarch
                    - perl-Net-SSLeay-0:1.88-2.module+el8.6.0+13392+30f09725.x86_64
        """
        metadata = YAML(typ="safe").load(StringIO(yaml_str))
        module = RpmModule.from_metadata(metadata)
        self.assertEqual(module.requires, {"perl": ["5.32"], "platform": ["el8"]})
        self.assertEqual(len(module.rpms), 2)


class TestRepodata(TestCase):
    def setUp(self):
        # Setup for get_rpms tests
        self.rpms = [
            Rpm(
                name="foo",
                epoch=1,
                version="1.2.3",
                checksum="abc",
                size=123,
                location="foo.rpm",
                sourcerpm="foo-1.2.3-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
            Rpm(
                name="bar",
                epoch=0,
                version="2.0.0",
                checksum="def",
                size=456,
                location="bar.rpm",
                sourcerpm="bar-2.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
        ]
        self.repodata = Repodata(name="testrepo", primary_rpms=self.rpms, modules=[])

    def test_from_metadatas(self):
        repo_name = "test-x86_64"
        primary_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <metadata packages="2" xmlns="http://linux.duke.edu/metadata/common" xmlns:rpm="http://linux.duke.edu/metadata/rpm">
        <package type="rpm">
            <name>foo</name>
            <checksum pkgid="YES" type="sha256">sfy8dfa</checksum>
            <size archive="3" installed="4" package="6" />
            <location href="Packages/l/foo-1.2.3-1.el9.x86_64.rpm" />
            <arch>x86_64</arch>
            <version epoch="1" rel="1.el9" ver="1.2.3" />
            <format>
                <rpm:sourcerpm>foo-1.2.3-1.el9.src.rpm</rpm:sourcerpm>
            </format>
        </package>
        <package type="rpm">
            <name>bar</name>
            <checksum pkgid="YES" type="sha256">barcsum</checksum>
            <size archive="10" installed="20" package="30" />
            <location href="Packages/l/bar-2.2.3-1.el9.x86_64.rpm" />
            <arch>x86_64</arch>
            <version epoch="1" rel="1.el9" ver="2.2.3" />
            <format>
                <rpm:sourcerpm>bar-2.2.3-1.el9.src.rpm</rpm:sourcerpm>
            </format>
        </package>
    </metadata>
    """
        modules_yaml = """
---
document: modulemd
version: 2
data:
    name: aaa
    stream: rhel8
    version: 1
    context: deadbeef
    arch: x86_64
---
document: modulemd
version: 2
data:
    name: bbb
    stream: rhel9
    version: 2
    context: beefdead
    arch: x86_64
"""
        repodata = Repodata.from_metadatas(
            repo_name, ET.fromstring(primary_xml), YAML(typ="safe").load_all(StringIO(modules_yaml))
        )
        self.assertEqual(repodata.name, repo_name)
        self.assertEqual(
            [rpm.nevra for rpm in repodata.primary_rpms], ["foo-1:1.2.3-1.el9.x86_64", "bar-1:2.2.3-1.el9.x86_64"]
        )
        self.assertEqual(
            [m.nsvca for m in repodata.modules], ['aaa:rhel8:1:deadbeef:x86_64', 'bbb:rhel9:2:beefdead:x86_64']
        )

    def test_get_rpms_by_name_found(self):
        found, not_found = self.repodata.get_rpms("foo", arch="x86_64")
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].name, "foo")
        self.assertEqual(not_found, [])

    def test_get_rpms_by_name_not_found(self):
        found, not_found = self.repodata.get_rpms("baz", arch="x86_64")
        self.assertEqual(found, [])
        self.assertEqual(not_found, ["baz"])

    def test_get_rpms_by_nvr_found(self):
        nvr = self.rpms[1].nvr
        found, not_found = self.repodata.get_rpms(nvr, arch="x86_64")
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].name, "bar")
        self.assertEqual(not_found, [])

    def test_get_rpms_multiple_items(self):
        items = ["foo", self.rpms[1].nvr, "baz"]
        found, not_found = self.repodata.get_rpms(items, arch="x86_64")
        self.assertEqual({rpm.name for rpm in found}, {"foo", "bar"})
        self.assertEqual(not_found, ["baz"])

    def test_get_rpms_duplicates(self):
        items = ["foo", "foo"]
        found, not_found = self.repodata.get_rpms(items, arch="x86_64")
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].name, "foo")
        self.assertEqual(not_found, [])

    def test_get_rpms_with_arch_matching(self):
        # Add RPMs with different architectures for testing
        rpms_with_arch = [
            Rpm(
                name="multiarch",
                epoch=1,
                version="1.0.0",
                checksum="abc1",
                size=100,
                location="multiarch-x86_64.rpm",
                sourcerpm="multiarch-1.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
            Rpm(
                name="multiarch",
                epoch=1,
                version="1.0.0",
                checksum="abc2",
                size=100,
                location="multiarch-aarch64.rpm",
                sourcerpm="multiarch-1.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="aarch64",
            ),
            Rpm(
                name="multiarch",
                epoch=1,
                version="1.0.0",
                checksum="abc4",
                size=100,
                location="multiarch-noarch.rpm",
                sourcerpm="multiarch-1.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="noarch",
            ),
            Rpm(
                name="noarch-pkg",
                epoch=1,
                version="1.0.0",
                checksum="abc3",
                size=100,
                location="noarch-pkg.rpm",
                sourcerpm="noarch-pkg-1.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="noarch",
            ),
        ]
        repodata_with_arch = Repodata(name="testrepo", primary_rpms=self.rpms + rpms_with_arch, modules=[])

        # Test exact architecture match - should return only latest version (all are 1.0.0, so any one)
        found, not_found = repodata_with_arch.get_rpms("multiarch", arch="x86_64")
        self.assertEqual(len(found), 1)  # Only latest version
        # Should be one of x86_64 or noarch (both are available for this arch, all same version)
        self.assertIn(found[0].arch, {"x86_64", "noarch"})
        self.assertEqual(not_found, [])

        # Test arch with only noarch available
        found, not_found = repodata_with_arch.get_rpms("noarch-pkg", arch="x86_64")
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].arch, "noarch")
        self.assertEqual(not_found, [])

        # Test another arch - should return only latest version (all are 1.0.0, so any one)
        found, not_found = repodata_with_arch.get_rpms("multiarch", arch="aarch64")
        self.assertEqual(len(found), 1)  # Only latest version
        # Should be one of aarch64 or noarch (both are available for this arch, all same version)
        self.assertIn(found[0].arch, {"aarch64", "noarch"})
        self.assertEqual(not_found, [])

        # Test arch with no matches - should return only noarch (no fallback to other arches)
        found, not_found = repodata_with_arch.get_rpms("multiarch", arch="s390x")
        self.assertEqual(len(found), 1)  # only noarch
        self.assertEqual(found[0].arch, "noarch")
        self.assertEqual(not_found, [])

    def test_get_rpms_with_arch_no_match(self):
        # Test when no RPM matches the requested architecture and no noarch exists
        found, not_found = self.repodata.get_rpms("foo", arch="s390x")
        self.assertEqual(len(found), 0)  # No arch-specific or noarch match
        self.assertEqual(not_found, ["foo"])  # Should be marked as not found for this arch

    def test_get_rpms_exists_different_arch_only(self):
        # Test when package exists for different arch but not requested arch or noarch
        rpm_different_arch = Rpm(
            name="other-arch-only",
            epoch=1,
            version="1.0.0",
            checksum="xyz",
            size=100,
            location="other-arch-only.rpm",
            sourcerpm="other-arch-only-1.0.0-1.el9.src.rpm",
            release="1.el9",
            arch="ppc64le",
        )
        repodata_other_arch = Repodata(name="testrepo", primary_rpms=[rpm_different_arch], modules=[])

        # Request x86_64 for package that only exists as ppc64le
        found, not_found = repodata_other_arch.get_rpms("other-arch-only", arch="x86_64")
        self.assertEqual(len(found), 0)
        self.assertEqual(not_found, ["other-arch-only"])  # Should be not_found for x86_64

    def test_get_rpms_returns_latest_version_for_arch(self):
        # Test that get_rpms returns only the latest version for a specific architecture
        rpms_multiple_versions = [
            Rpm(
                name="multi-version",
                epoch=1,
                version="1.0.0",
                checksum="v1",
                size=100,
                location="multi-version-1.0.0.x86_64.rpm",
                sourcerpm="multi-version-1.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
            Rpm(
                name="multi-version",
                epoch=1,
                version="2.0.0",
                checksum="v2",
                size=200,
                location="multi-version-2.0.0.x86_64.rpm",
                sourcerpm="multi-version-2.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
            Rpm(
                name="multi-version",
                epoch=1,
                version="1.0.0",
                checksum="v1a",
                size=100,
                location="multi-version-1.0.0.aarch64.rpm",
                sourcerpm="multi-version-1.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="aarch64",
            ),
            Rpm(
                name="multi-version",
                epoch=1,
                version="3.0.0",
                checksum="v3n",
                size=300,
                location="multi-version-3.0.0.noarch.rpm",
                sourcerpm="multi-version-3.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="noarch",
            ),
        ]
        repodata_multi = Repodata(name="testrepo", primary_rpms=rpms_multiple_versions, modules=[])

        # Should return only the latest version available for x86_64 (considering both x86_64 and noarch)
        found, not_found = repodata_multi.get_rpms("multi-version", arch="x86_64")
        self.assertEqual(len(found), 1)  # Only latest version

        # Should be the noarch 3.0.0 since it's the latest overall
        self.assertEqual(found[0].version, "3.0.0")
        self.assertEqual(found[0].arch, "noarch")
        self.assertEqual(not_found, [])

    def test_get_rpms_nvr_latest_filtering_same_version(self):
        # Test NVR input where specific version IS the latest version
        # Setup: Create RPMs where the NVR we request is already the latest
        rpms_single_version = [
            Rpm(
                name="single-ver",
                epoch=1,
                version="1.0.0",
                checksum="sv1",
                size=100,
                location="single-ver-1.0.0.rpm",
                sourcerpm="single-ver-1.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            )
        ]
        repodata_single = Repodata(name="testrepo", primary_rpms=rpms_single_version, modules=[])

        # Request the specific NVR - should only return that one RPM (not duplicated)
        found, not_found = repodata_single.get_rpms("single-ver-1.0.0-1.el9", arch="x86_64")
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].nvr, "single-ver-1.0.0-1.el9")
        self.assertEqual(not_found, [])

    def test_get_rpms_nvr_latest_filtering_different_versions(self):
        # Test NVR input where specific version is NOT the latest version
        # Setup: Create multiple versions where requested NVR is not the latest
        rpms_multi_versions = [
            Rpm(
                name="multi-ver",
                epoch=1,
                version="1.0.0",
                checksum="mv1",
                size=100,
                location="multi-ver-1.0.0.rpm",
                sourcerpm="multi-ver-1.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
            Rpm(
                name="multi-ver",
                epoch=1,
                version="2.0.0",
                checksum="mv2",
                size=200,
                location="multi-ver-2.0.0.rpm",
                sourcerpm="multi-ver-2.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
            Rpm(
                name="multi-ver",
                epoch=1,
                version="1.5.0",
                checksum="mv3",
                size=150,
                location="multi-ver-1.5.0.rpm",
                sourcerpm="multi-ver-1.5.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
        ]
        repodata_multi = Repodata(name="testrepo", primary_rpms=rpms_multi_versions, modules=[])

        # Request older version 1.0.0 - should return both 1.0.0 (specific) and 2.0.0 (latest)
        found, not_found = repodata_multi.get_rpms("multi-ver-1.0.0-1.el9", arch="x86_64")
        self.assertEqual(len(found), 2)
        found_nvrs = {rpm.nvr for rpm in found}
        self.assertEqual(found_nvrs, {"multi-ver-1.0.0-1.el9", "multi-ver-2.0.0-1.el9"})
        self.assertEqual(not_found, [])

    def test_get_rpms_nvr_latest_filtering_with_noarch(self):
        # Test NVR filtering with noarch packages included
        rpms_with_noarch = [
            Rpm(
                name="with-noarch",
                epoch=1,
                version="1.0.0",
                checksum="wn1",
                size=100,
                location="with-noarch-1.0.0-x86_64.rpm",
                sourcerpm="with-noarch-1.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
            Rpm(
                name="with-noarch",
                epoch=1,
                version="2.0.0",
                checksum="wn2",
                size=200,
                location="with-noarch-2.0.0-noarch.rpm",
                sourcerpm="with-noarch-2.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="noarch",
            ),
        ]
        repodata_noarch = Repodata(name="testrepo", primary_rpms=rpms_with_noarch, modules=[])

        # Request x86_64 version 1.0.0 - should return 1.0.0 (specific) and 2.0.0 (latest, noarch)
        found, not_found = repodata_noarch.get_rpms("with-noarch-1.0.0-1.el9", arch="x86_64")
        self.assertEqual(len(found), 2)
        found_nvrs = {rpm.nvr for rpm in found}
        self.assertEqual(found_nvrs, {"with-noarch-1.0.0-1.el9", "with-noarch-2.0.0-1.el9"})
        self.assertEqual(not_found, [])

    def test_get_rpms_nvr_not_found(self):
        # Test NVR input where the specific version doesn't exist
        found, not_found = self.repodata.get_rpms("foo-9.9.9-1.el9", arch="x86_64")
        # Should return empty list when specific version not available (no arbitrary latest selection)
        self.assertEqual(len(found), 0)
        self.assertEqual(not_found, ["foo-9.9.9-1.el9"])

    def test_get_rpms_mixed_nvr_and_names(self):
        # Test mixed input: some NVRs, some package names
        # Add an extra version of foo for testing
        extra_foo = Rpm(
            name="foo",
            epoch=1,
            version="1.5.0",
            checksum="abc2",
            size=150,
            location="foo-1.5.0.rpm",
            sourcerpm="foo-1.5.0-1.el9.src.rpm",
            release="1.el9",
            arch="x86_64",
        )
        rpms_with_extra = self.rpms + [extra_foo]
        repodata_mixed = Repodata(name="testrepo", primary_rpms=rpms_with_extra, modules=[])

        items = [
            "foo-1.2.3-1.el9",  # NVR: should return 1.2.3 (specific) + 1.5.0 (latest)
            "bar",  # Name: should return only latest version (2.0.0)
            "nonexistent",  # Should be not found
        ]
        found, not_found = repodata_mixed.get_rpms(items, arch="x86_64")

        # Should find: foo 1.2.3, foo 1.5.0, bar 2.0.0
        self.assertEqual(len(found), 3)
        found_nvrs = {rpm.nvr for rpm in found}
        self.assertEqual(found_nvrs, {"foo-1.2.3-1.el9", "foo-1.5.0-1.el9", "bar-2.0.0-1.el9"})
        self.assertEqual(not_found, ["nonexistent"])

    def test_get_rpms_name_returns_latest_version_only(self):
        # Test that package name inputs return only the LATEST version
        rpms_multiple_foo = [
            Rpm(
                name="foo",
                epoch=1,
                version="1.0.0",
                checksum="f1",
                size=100,
                location="foo-1.0.0.rpm",
                sourcerpm="foo-1.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
            Rpm(
                name="foo",
                epoch=1,
                version="2.0.0",
                checksum="f2",
                size=200,
                location="foo-2.0.0.rpm",
                sourcerpm="foo-2.0.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
            Rpm(
                name="foo",
                epoch=1,
                version="1.5.0",
                checksum="f3",
                size=150,
                location="foo-1.5.0.rpm",
                sourcerpm="foo-1.5.0-1.el9.src.rpm",
                release="1.el9",
                arch="x86_64",
            ),
        ]
        repodata_multiple = Repodata(name="testrepo", primary_rpms=rpms_multiple_foo, modules=[])

        # Request by name - should return ONLY the latest version (2.0.0)
        found, not_found = repodata_multiple.get_rpms("foo", arch="x86_64")
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].version, "2.0.0")  # Latest version
        self.assertEqual(not_found, [])

    def test_get_rpms_invalid_nvr_fallback(self):
        # Test that invalid NVR strings gracefully fall back to name-based behavior
        found, not_found = self.repodata.get_rpms("foo-invalid-nvr-format", arch="x86_64")
        # Should treat as package name and return not found (since no package named "foo-invalid-nvr-format")
        self.assertEqual(found, [])
        self.assertEqual(not_found, ["foo-invalid-nvr-format"])

    def test_get_rpms_nvr_false_positive_fallback(self):
        # When NVR detection false-positives on a package name like
        # xorg-x11-fonts-ISO8859-1-100dpi, get_rpms should fall back
        # to treating the full string as a plain package name.
        font_rpm = Rpm(
            name="xorg-x11-fonts-ISO8859-1-100dpi",
            epoch=0,
            version="7.5",
            release="21.el8",
            arch="noarch",
            checksum="fff",
            size=1000,
            location="xorg-x11-fonts-ISO8859-1-100dpi-7.5-21.el8.noarch.rpm",
            sourcerpm="xorg-x11-fonts-ISO8859-1-100dpi-7.5-21.el8.src.rpm",
        )
        repodata = Repodata(name="testrepo", primary_rpms=[font_rpm], modules=[])
        found, not_found = repodata.get_rpms("xorg-x11-fonts-ISO8859-1-100dpi", arch="x86_64")
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].name, "xorg-x11-fonts-ISO8859-1-100dpi")
        self.assertEqual(not_found, [])

    def test_detect_nvr_vs_name_package_names(self):
        # Test package names that should NOT be identified as NVRs
        test_cases = [
            "elfutils-debuginfod-client",  # The original issue case
            "python3-devel",
            "systemd-networkd",
            "container-selinux",
            "libxml2-python3",
            "ovn25.03",  # Package name with dots and numbers (Brew package ID 86705)
            "python3",  # Package name ending with digit (Brew package ID 34040)
            # Additional variations to test diverse patterns
            "lib2.5-devel",  # Another package name with dots and numbers
            "python3-libs",  # Package name with digit and suffix
            # Package names with digit-heavy suffixes that look like NVRs
            "xorg-x11-fonts-ISO8859-1-100dpi",  # rsplit yields version="1", release="100dpi"
            "xorg-x11-fonts-ISO8859-1-75dpi",  # Same pattern, different resolution
        ]

        for package_name in test_cases:
            with self.subTest(package_name=package_name):
                is_nvr, extracted_name = self.repodata._detect_nvr_vs_name(package_name)
                self.assertFalse(is_nvr, f"{package_name} should be detected as package name, not NVR")
                self.assertEqual(extracted_name, package_name, "Package name should be returned unchanged")

    def test_detect_nvr_vs_name_actual_nvrs(self):
        # Test actual NVR strings that should be identified as NVRs
        test_cases = [
            ("elfutils-debuginfod-client-0.188-3.el9", "elfutils-debuginfod-client"),
            ("python3-devel-3.9.16-1.el9_2.1", "python3-devel"),
            ("systemd-networkd-252-14.el9_2.3", "systemd-networkd"),
            ("container-selinux-2.205.0-2.el9", "container-selinux"),
            ("foo-1.2.3-4.el9", "foo"),
            ("bar-2.0-1.fc38", "bar"),
            ("ovn25.03-25.03.1-63.el10fdp", "ovn25.03"),  # Real Brew package with dots in name
            ("ovn25.03-25.03.0-73.el9fdp", "ovn25.03"),  # Different version and el9 distro
            ("python3-3.6.8-51.el8_8.11", "python3"),  # Real Brew package ending with digit
            ("python3-3.6.8-21.el7_9.2", "python3"),  # Different release and el7 distro
            # Releases with dots, underscores, and mixed patterns
            ("python3-netifaces-0.10.9-9.el8ost.1", "python3-netifaces"),  # Release with ost dist variant
            ("baz-3.1-42", "baz"),  # Bare numeric release
            ("qux-2.0-1", "qux"),  # Single-digit release
        ]

        for nvr, expected_name in test_cases:
            with self.subTest(nvr=nvr):
                is_nvr, extracted_name = self.repodata._detect_nvr_vs_name(nvr)
                self.assertTrue(is_nvr, f"{nvr} should be detected as NVR")
                self.assertEqual(extracted_name, expected_name, "Package name should be extracted correctly")

    def test_detect_nvr_vs_name_edge_cases(self):
        # Test edge cases and ambiguous strings
        test_cases = [
            # These look like NVRs but have non-version/release components
            ("foo-bar-baz", False, "foo-bar-baz"),  # No digits in version/release
            ("test-alpha-beta", False, "test-alpha-beta"),  # Alphabetic components
            ("package-name-only", False, "package-name-only"),  # Just a package name
            # Package names with dots and numbers that should NOT be NVRs
            ("package2.5-name", False, "package2.5-name"),  # Similar to ovn25.03 pattern
            ("lib1.2-dev", False, "lib1.2-dev"),  # Another versioned package name
            # Release-like segments that are actually part of the package name
            ("xorg-x11-fonts-ISO8859-1-100dpi", False, "xorg-x11-fonts-ISO8859-1-100dpi"),
            ("some-pkg-2-300abc", False, "some-pkg-2-300abc"),  # digits-then-letters release
            # These should be detected as NVRs
            ("test-1.0-alpha1", True, "test"),  # Version has digit, release has digit
            ("package-2.5.1-1.20230101", True, "package"),  # Valid version/release
            ("versioned2.1-1.0.0-1.el9", True, "versioned2.1"),  # Package with dots, valid NVR
            # Additional real-world patterns from Brew packages
            ("python3-3.6.8-15.1.el8_1.2", True, "python3"),  # Complex release with dots
            ("ovn25.03-25.03.0-51.el10fdp", True, "ovn25.03"),  # Different variant of ovn NVR
            # Bare numeric releases (no dist tag) — still valid NVRs
            ("thing-1.0-42", True, "thing"),  # Pure numeric release
            ("thing-1.0-1", True, "thing"),  # Single-digit release
            # Mixed numeric-alpha releases with dots — valid NVRs
            ("gadget-3.1-9.el8ost.1", True, "gadget"),  # Release with ost dist variant
        ]

        for input_str, expected_is_nvr, expected_name in test_cases:
            with self.subTest(input=input_str):
                is_nvr, extracted_name = self.repodata._detect_nvr_vs_name(input_str)
                self.assertEqual(is_nvr, expected_is_nvr, f"NVR detection failed for {input_str}")
                self.assertEqual(extracted_name, expected_name, f"Name extraction failed for {input_str}")

    def test_filter_nvr_versions_current_missing(self):
        rpms = []
        result = self.repodata._filter_nvr_versions('python3-netifaces-0.10.9-9.el8ost.1', rpms, 'python3-netifaces')
        self.assertEqual(result, [])

    def test_filter_nvr_versions_downgrade_prevention(self):
        rpms = [
            Rpm(
                name="python3-netifaces",
                epoch=0,
                version="0.10.9",
                release="9.el8ost.1",
                arch="x86_64",
                checksum="abc",
                size=100,
                location="pkg.rpm",
                sourcerpm="src.rpm",
            ),
            Rpm(
                name="python3-netifaces",
                epoch=0,
                version="0.10.6",
                release="4.el8",
                arch="x86_64",
                checksum="def",
                size=100,
                location="pkg2.rpm",
                sourcerpm="src2.rpm",
            ),
        ]
        result = self.repodata._filter_nvr_versions('python3-netifaces-0.10.9-9.el8ost.1', rpms, 'python3-netifaces')
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].nvr, 'python3-netifaces-0.10.9-9.el8ost.1')

    def test_filter_nvr_versions_valid_upgrade(self):
        rpms = [
            Rpm(
                name="python3-netifaces",
                epoch=0,
                version="0.10.6",
                release="4.el8",
                arch="x86_64",
                checksum="abc",
                size=100,
                location="pkg.rpm",
                sourcerpm="src.rpm",
            ),
            Rpm(
                name="python3-netifaces",
                epoch=0,
                version="0.10.9",
                release="9.el8ost.1",
                arch="x86_64",
                checksum="def",
                size=100,
                location="pkg2.rpm",
                sourcerpm="src2.rpm",
            ),
        ]
        result = self.repodata._filter_nvr_versions('python3-netifaces-0.10.6-4.el8', rpms, 'python3-netifaces')
        self.assertEqual(len(result), 2)
        result_nvrs = {rpm.nvr for rpm in result}
        self.assertEqual(result_nvrs, {'python3-netifaces-0.10.6-4.el8', 'python3-netifaces-0.10.9-9.el8ost.1'})

    def test_filter_nvr_versions_only_specific(self):
        rpms = [
            Rpm(
                name="python3-netifaces",
                epoch=0,
                version="0.10.9",
                release="9.el8ost.1",
                arch="x86_64",
                checksum="abc",
                size=100,
                location="pkg.rpm",
                sourcerpm="src.rpm",
            )
        ]
        result = self.repodata._filter_nvr_versions('python3-netifaces-0.10.9-9.el8ost.1', rpms, 'python3-netifaces')
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].nvr, 'python3-netifaces-0.10.9-9.el8ost.1')

    def test_filter_nvr_versions_real_world_mismatch(self):
        rpms = [
            Rpm(
                name="python3-netifaces",
                epoch=0,
                version="0.10.6",
                release="4.el8",
                arch="x86_64",
                checksum="def",
                size=100,
                location="pkg2.rpm",
                sourcerpm="src2.rpm",
            )
        ]
        result = self.repodata._filter_nvr_versions('python3-netifaces-0.10.9-9.el8ost.1', rpms, 'python3-netifaces')
        self.assertEqual(result, [])


class TestRepodataLoader(IsolatedAsyncioTestCase):
    def test_shared_index_round_trip_and_invalidation(self):
        rpm = Rpm.from_nevra('pkg-0:1.2.3-4.el9.x86_64')
        rpm.requires.append('libcrypto')
        module = RpmModule('app', 'stable', 1, 'ctx', 'x86_64', {rpm.nevra})
        with TemporaryDirectory() as directory:
            path = repodata_cache.cache_path(directory, 'https://example.com/repo', 'sha256:primary', 'sha256:modules')
            repodata_cache.write_index(path, {'rpm': rpm, 'module': module})
            saved = repodata_cache.read_index(path)
            self.assertEqual(saved['rpm']['requires'], ['libcrypto'])
            self.assertEqual(saved['module']['rpms'], [rpm.nevra])
            for inputs in (
                ('https://example.com/other', 'sha256:primary', 'sha256:modules'),
                ('https://example.com/repo', 'sha256:new-primary', 'sha256:modules'),
                ('https://example.com/repo', 'sha256:primary', 'sha256:new-modules'),
            ):
                self.assertFalse(repodata_cache.cache_path(directory, *inputs).exists())

    def test_shared_index_verifies_download(self):
        body = b'compressed metadata'
        digest = hashlib.sha256(body).hexdigest()
        stream = BytesIO(body)
        repodata_cache.verify_checksum(stream, f'sha256:{digest}')
        self.assertEqual(stream.read(), body)
        with self.assertRaisesRegex(ValueError, 'checksum mismatch'):
            repodata_cache.verify_checksum(BytesIO(b'wrong'), f'sha256:{digest}')

    PRIMARY_XML = b'''<metadata xmlns="http://linux.duke.edu/metadata/common"
        xmlns:rpm="http://linux.duke.edu/metadata/rpm">
        <package type="rpm"><name>example</name><arch>x86_64</arch>
        <version epoch="0" ver="1.2" rel="3"/>
        <checksum type="sha256">abc</checksum><size package="42"/>
        <location href="example.rpm"/>
        <format><rpm:sourcerpm>example.src.rpm</rpm:sourcerpm>
        <rpm:requires><rpm:entry name="libexample"/></rpm:requires></format>
        </package></metadata>'''

    async def test_primary_download_streams_gzip_and_xz(self):
        for extension, compress in [('gz', gzip.compress), ('xz', lzma.compress)]:
            with self.subTest(extension=extension):
                payload = compress(self.PRIMARY_XML)

                async def chunks(size):
                    for start in range(0, len(payload), 13):
                        yield payload[start : start + 13]

                response = Mock()
                response.read = AsyncMock(side_effect=AssertionError('Primary download must be streamed'))
                response.content.iter_chunked.side_effect = chunks
                session = Mock()
                session.get.return_value = AsyncMock()
                session.get.return_value.__aenter__.return_value = response
                rpms = await RepodataLoader._fetch_primary_rpms(
                    session, f'https://example.invalid/primary.xml.{extension}'
                )
                self.assertEqual([rpm.nevra for rpm in rpms], ['example-0:1.2-3.x86_64'])
                self.assertEqual(rpms[0].requires, ['libexample'])
                self.assertEqual(rpms[0].sourcerpm, 'example.src.rpm')
                self.assertEqual(rpms[0].size, 42)
                response.read.assert_not_awaited()
                response.raise_for_status.assert_called_once()

    async def test_primary_parse_does_not_block_other_downloads(self):
        payload = gzip.compress(self.PRIMARY_XML)
        parse_started = asyncio.Event()
        release_parse = threading.Event()
        parser_timed_out = False
        loop = asyncio.get_running_loop()
        parse_primary = RepodataLoader._parse_primary

        def slow_parse(stream):
            nonlocal parser_timed_out
            loop.call_soon_threadsafe(parse_started.set)
            parser_timed_out = not release_parse.wait(1)
            return parse_primary(stream)

        async def chunks(size):
            yield payload

        response = Mock()
        response.content.iter_chunked.side_effect = chunks
        session = Mock()
        session.get.return_value = AsyncMock()
        session.get.return_value.__aenter__.return_value = response

        with patch.object(RepodataLoader, '_parse_primary', new=slow_parse):
            task = asyncio.create_task(
                RepodataLoader._fetch_primary_rpms(session, 'https://example.invalid/primary.xml.gz')
            )
            try:
                await asyncio.wait_for(parse_started.wait(), 2)
            finally:
                release_parse.set()
            rpms = await task

        self.assertFalse(parser_timed_out)
        self.assertEqual([rpm.nevra for rpm in rpms], ['example-0:1.2-3.x86_64'])

    def test_primary_parser_releases_completed_packages(self):
        package = self.PRIMARY_XML.split(b'<package', 1)[1].split(b'</package>', 1)[0]
        xml = (
            self.PRIMARY_XML.split(b'<package', 1)[0] + (b'<package' + package + b'</package>') * 1000 + b'</metadata>'
        )
        references = []
        convert = Rpm.from_metadata

        def record_package(element):
            references.append(weakref.ref(element))
            if len(references) % 100 == 0:
                self.assertLess(sum(reference() is not None for reference in references), 10)
            return convert(element)

        class BoundedReader(BytesIO):
            def read(self, size=-1):
                if not 0 < size <= 64 * 1024:
                    raise AssertionError('Primary XML must be read in bounded chunks')
                return super().read(size)

        with patch.object(Rpm, 'from_metadata', new=record_package):
            rpms = RepodataLoader._parse_primary(BoundedReader(xml))
        self.assertEqual(len(rpms), 1000)
        self.assertTrue(all(reference() is None for reference in references))

    def test_primary_parser_rejects_entities_and_truncated_xml(self):
        for xml in [
            b'<!DOCTYPE metadata [<!ENTITY example "expanded">]><metadata>&example;</metadata>',
            self.PRIMARY_XML[:-8],
        ]:
            with self.subTest(xml=xml[:40]), self.assertRaises((ET.ParseError, ET.EntitiesForbidden)):
                RepodataLoader._parse_primary(BytesIO(xml))

    def test_cancelled_error_is_not_retryable(self):
        self.assertFalse(_is_retryable_repodata_error(asyncio.CancelledError()))

    async def check_optional_repo_http_failure(self, metadata_path):
        repo_url = "https://example.invalid/repo/"
        url = URL(f"{repo_url}{metadata_path}")
        request = RequestInfo(url, "GET", CIMultiDictProxy(CIMultiDict()), url)
        error = ClientResponseError(request, (), status=404, message="metadata unavailable")
        repo = Repo(
            "optional",
            {"conf": {"baseurl": repo_url}, "content_set": {"optional": True}},
            ["x86_64"],
        )
        runtime = MagicMock()
        runtime.repos = {"optional": repo}
        inspector = AssemblyInspector(runtime, MagicMock())
        inspector._external_rpm_binary_names = Mock(return_value={"x86_64": {"kernel-core"}})
        build = MagicMock()
        build.get_image_meta.return_value.get_enabled_repos.return_value = {"optional"}
        with (
            patch("aiohttp.ClientSession", autospec=True) as client_session,
            patch("doozerlib.repodata.cmd_gather_async", new_callable=AsyncMock) as diagnostic,
            patch.object(RepodataLoader.load.retry, "wait", wait_none()),
            patch("doozerlib.repodata.wait_exponential", return_value=wait_none()),
        ):
            diagnostic.return_value = (0, "", "")
            session = client_session.return_value.__aenter__.return_value = Mock()
            index_response = Mock()
            index_response.text = AsyncMock(
                return_value='''<repomd xmlns="http://linux.duke.edu/metadata/repo">
                <data type="primary"><location href="repodata/primary.xml.gz"/></data>
                </repomd>'''
            )
            missing_response = Mock()
            missing_response.raise_for_status.side_effect = error

            def get_response(request_url):
                response = AsyncMock()
                response.__aenter__.return_value = missing_response if request_url == str(url) else index_response
                return response

            session.get.side_effect = get_response
            if metadata_path == "repodata/repomd.xml":
                self.assertTrue(await inspector._external_rpm_is_unavailable(build, {}, "kernel-2-1", None))
                runtime.logger.info.assert_called_once_with(
                    "Skipping absent optional repository %s for %s (HTTP 404)", "optional", "x86_64"
                )
                diagnostic.assert_not_awaited()
            else:
                with self.assertRaises(ClientResponseError) as raised:
                    await inspector._external_rpm_is_unavailable(build, {}, "kernel-2-1", None)
                self.assertIs(raised.exception, error)
                self.assertEqual(index_response.raise_for_status.call_count, 1)
                self.assertEqual(index_response.text.await_count, 1)
                runtime.logger.info.assert_not_called()
                diagnostic.assert_not_awaited()
            self.assertEqual(missing_response.raise_for_status.call_count, 1)
            session.get.assert_any_call(str(url))

    async def test_optional_repo_repomd_404_is_skipped(self):
        await self.check_optional_repo_http_failure("repodata/repomd.xml")

    async def test_optional_repo_primary_metadata_404_propagates(self):
        await self.check_optional_repo_http_failure("repodata/primary.xml.gz")

    @patch("doozerlib.repodata.cmd_gather_async", new_callable=AsyncMock)
    @patch("aiohttp.ClientSession", autospec=True)
    async def test_load_does_not_retry_http_404(self, ClientSession: Mock, cmd_gather_async: AsyncMock):
        """HTTP 404 responses propagate immediately without curl diagnostics."""
        repo_url = "https://example.invalid/repo/"
        url = URL(f"{repo_url}repodata/repomd.xml")
        request = RequestInfo(url, "GET", CIMultiDictProxy(CIMultiDict()), url)
        error = ClientResponseError(request, (), status=404, message="metadata unavailable")
        session = ClientSession.return_value.__aenter__.return_value = Mock(name="session")
        response = Mock(name="response")
        session.get.return_value = AsyncMock()
        session.get.return_value.__aenter__.return_value = response
        response.raise_for_status.side_effect = error
        cmd_gather_async.return_value = (0, "", "")
        with patch.object(RepodataLoader.load.retry, "wait", wait_none()):
            with self.assertRaises(ClientResponseError) as raised:
                await RepodataLoader().load("test-x86_64", repo_url)
        self.assertIs(raised.exception, error)
        self.assertEqual(raised.exception.status, 404)
        self.assertEqual(session.get.call_count, 1)
        session.get.assert_called_with(str(url))
        self.assertEqual(response.raise_for_status.call_count, 1)
        cmd_gather_async.assert_not_awaited()

    @patch("doozerlib.repodata.RepodataLoader._fetch_primary_rpms", autospec=True)
    @patch("doozerlib.repodata.RepodataLoader._fetch_remote_compressed", autospec=True)
    @patch("aiohttp.ClientSession", autospec=True)
    async def test_load(self, ClientSession: Mock, _fetch_remote_compressed: AsyncMock, _fetch_primary_rpms: AsyncMock):
        repo_name = "test-x86_64"
        repo_url = "https://example.com/repos/test/x86_64/os"
        loader = RepodataLoader()
        session = ClientSession.return_value.__aenter__.return_value = Mock(name="session")
        resp = session.get.return_value = AsyncMock(name="get")
        resp.__aenter__.return_value.text.return_value = """<?xml version="1.0" encoding="UTF-8"?>
<repomd xmlns="http://linux.duke.edu/metadata/repo" xmlns:rpm="http://linux.duke.edu/metadata/rpm">
  <revision>1689150070</revision>
  <data type="primary">
    <checksum type="sha256">06ed3172b751202671416050ea432945e54a36ee1ab8ef2cc71307234343f1ef</checksum>
    <open-checksum type="sha256">eae43283481de984a39dd093044889efd72d9ff0501f22f9e0a269e0483b596f</open-checksum>
    <location href="repodata/06ed3172b751202671416050ea432945e54a36ee1ab8ef2cc71307234343f1ef-primary.xml.gz"/>
    <timestamp>1689149943</timestamp>
    <size>11771165</size>
    <open-size>89221590</open-size>
  </data>
  <data type="modules">
    <checksum type="sha256">454ea63462df316e80d93b60ce07e4f523bc06dd1989e878cf2df6ee2a762a34</checksum>
    <open-checksum type="sha256">3fec7e44b17d04eb9cedaeb2ed5292dbdc12e3baf631eb43c1e24ed3a25b1b54</open-checksum>
    <location href="repodata/454ea63462df316e80d93b60ce07e4f523bc06dd1989e878cf2df6ee2a762a34-modules.yaml.gz"/>
    <timestamp>1689150030</timestamp>
    <size>471210</size>
    <open-size>3707575</open-size>
  </data>
</repomd>
"""
        resp.__aenter__.return_value.raise_for_status = Mock()

        def _fake_fetch_remote_compressed(_, url: Optional[str]):
            primary_xml = """<?xml version="1.0" encoding="UTF-8"?>
<metadata packages="2" xmlns="http://linux.duke.edu/metadata/common" xmlns:rpm="http://linux.duke.edu/metadata/rpm">
    <package type="rpm">
        <name>foo</name>
        <checksum pkgid="YES" type="sha256">sfy8dfa</checksum>
        <size archive="3" installed="4" package="6" />
        <location href="Packages/l/foo-1.2.3-1.el9.x86_64.rpm" />
        <arch>x86_64</arch>
        <version epoch="1" rel="1.el9" ver="1.2.3" />
        <format>
            <rpm:sourcerpm>foo-1.2.3-1.el9.src.rpm</rpm:sourcerpm>
        </format>
    </package>
    <package type="rpm">
        <name>bar</name>
        <checksum pkgid="YES" type="sha256">barcsum</checksum>
        <size archive="10" installed="20" package="30" />
        <location href="Packages/l/bar-2.2.3-1.el9.x86_64.rpm" />
        <arch>x86_64</arch>
        <version epoch="1" rel="1.el9" ver="2.2.3" />
        <format>
            <rpm:sourcerpm>bar-2.2.3-1.el9.src.rpm</rpm:sourcerpm>
        </format>
    </package>
</metadata>
"""
            modules_yaml = """
---
document: modulemd
version: 2
data:
    name: aaa
    stream: rhel8
    version: 1
    context: deadbeef
    arch: x86_64
---
document: modulemd
version: 2
data:
    name: bbb
    stream: rhel9
    version: 2
    context: beefdead
    arch: x86_64
"""
            if not url:
                return b''
            if url.endswith("primary.xml.gz"):
                return primary_xml.encode()
            if url.endswith("modules.yaml.gz"):
                return modules_yaml.encode()
            raise ValueError("url")

        _fetch_remote_compressed.side_effect = _fake_fetch_remote_compressed
        _fetch_primary_rpms.side_effect = lambda session, url, name: RepodataLoader._parse_primary(
            BytesIO(_fake_fetch_remote_compressed(session, url))
        )
        repodata = await loader.load(repo_name, repo_url)
        _fetch_primary_rpms.assert_awaited_once_with(
            ANY,
            "https://example.com/repos/test/x86_64/os/repodata/06ed3172b751202671416050ea432945e54a36ee1ab8ef2cc71307234343f1ef-primary.xml.gz",
            repo_name,
        )
        _fetch_remote_compressed.assert_any_await(
            ANY,
            "https://example.com/repos/test/x86_64/os/repodata/454ea63462df316e80d93b60ce07e4f523bc06dd1989e878cf2df6ee2a762a34-modules.yaml.gz",
        )
        self.assertEqual(repodata.name, repo_name)
        self.assertEqual(
            [rpm.nevra for rpm in repodata.primary_rpms], ["foo-1:1.2.3-1.el9.x86_64", "bar-1:2.2.3-1.el9.x86_64"]
        )
        self.assertEqual(
            [m.nsvca for m in repodata.modules], ['aaa:rhel8:1:deadbeef:x86_64', 'bbb:rhel9:2:beefdead:x86_64']
        )


class TestOutdatedRPMFinder(IsolatedAsyncioTestCase):
    def test_cached_candidates_preserve_order_and_dependency_checks(self):
        installed = [Rpm.from_nevra(nevra).to_dict() for nevra in ('pkg-0:1-1.x86_64', 'bind9.18-0:1-1.x86_64')]
        first = Rpm.from_nevra('pkg-0:2-1.x86_64')
        second = Rpm.from_nevra(first.nevra)
        second.requires.append('bind')
        repos = [Repodata('first', [first]), Repodata('second', [second])]
        finder = OutdatedRPMFinder(reuse_candidates=True)
        self.assertEqual(finder.find_non_latest_rpms(installed, repos), [])
        expected = [(installed[0]['nevra'], first.nevra, 'first')]
        self.assertEqual(finder.find_non_latest_rpms(installed, repos[::-1]), expected)
        self.assertEqual(finder.find_non_latest_rpms(installed, repos[::-1]), expected)

    async def test_find_non_latest_rpms_with_no_repos(self):
        installed_rpms = [
            "a-0:1.0.0-el8.x86_64",
            "b-0:1.0.0-el8.x86_64",
            "c-0:1.0.0-el8.x86_64",
            "d-0:1.0.0-el8.x86_64",
            "e-0:1.0.0-el8.x86_64",
            "f-0:1.0.0-el8.x86_64",
        ]
        finder = OutdatedRPMFinder()
        repodatas = []
        logger = MagicMock()
        actual = finder.find_non_latest_rpms(
            [Rpm.from_nevra(nevra).to_dict() for nevra in installed_rpms],
            repodatas,
            logger,
        )
        self.assertEqual(actual, [])

    async def test_find_non_latest_rpms_with_non_modular_repos(self):
        installed_rpms = [
            "a-0:1.0.0-el8.x86_64",
            "b-0:1.0.0-el8.x86_64",
            "c-0:1.0.0-el8.x86_64",
            "d-0:1.0.0-el8.x86_64",
            "e-0:1.0.0-el8.x86_64",
            "f-0:1.0.0-el8.x86_64",
        ]
        finder = OutdatedRPMFinder()
        repodatas = [
            Repodata(
                name="alfa-x86_64",
                primary_rpms=[
                    Rpm.from_nevra("a-0:1.0.0-el8.x86_64"),
                    Rpm.from_nevra("b-0:2.0.0-el8.x86_64"),
                    Rpm.from_nevra("c-0:2.0.0-el8.x86_64"),
                ],
                modules=[],
            ),
            Repodata(
                name="bravo-x86_64",
                primary_rpms=[
                    Rpm.from_nevra("b-0:1.1.0-el8.x86_64"),
                    Rpm.from_nevra("c-0:3.0.0-el8.x86_64"),
                    Rpm.from_nevra("d-0:2.0.0-el8.x86_64"),
                ],
                modules=[],
            ),
        ]
        logger = MagicMock()
        actual = finder.find_non_latest_rpms(
            [Rpm.from_nevra(nevra).to_dict() for nevra in installed_rpms],
            repodatas,
            logger,
        )
        expected = [
            ('b-0:1.0.0-el8.x86_64', 'b-0:2.0.0-el8.x86_64', 'alfa-x86_64'),
            ('c-0:1.0.0-el8.x86_64', 'c-0:3.0.0-el8.x86_64', 'bravo-x86_64'),
            ('d-0:1.0.0-el8.x86_64', 'd-0:2.0.0-el8.x86_64', 'bravo-x86_64'),
        ]
        self.assertEqual(actual, expected)

    async def test_find_non_latest_rpms_with_modular_repos(self):
        installed_rpms = [
            "a-0:1.0.0-el8.x86_64",
            "b-0:1.0.0-el8.x86_64",
            "c-0:1.0.0-el8.x86_64",
            "d-0:1.0.0-el8.x86_64",
            "e-0:1.0.0-el8.x86_64",
            "f-0:1.0.0-el8.x86_64",
        ]
        finder = OutdatedRPMFinder()
        repodatas = [
            Repodata(
                name="alfa-x86_64",
                primary_rpms=[
                    Rpm.from_nevra("a-0:1.0.0-el8.x86_64"),
                    Rpm.from_nevra("b-0:2.0.0-el8.x86_64"),
                    Rpm.from_nevra("c-0:2.0.0-el8.x86_64"),
                ],
                modules=[],
            ),
            Repodata(
                name="bravo-x86_64",
                primary_rpms=[
                    Rpm.from_nevra("b-0:1.1.0-el8.x86_64"),
                    Rpm.from_nevra("c-0:3.0.0-el8.x86_64"),
                    Rpm.from_nevra("d-0:2.0.0-el8.x86_64"),
                    Rpm.from_nevra("e-0:999.0.0-el8.x86_64"),
                    Rpm.from_nevra("f-0:999.0.0-el8.x86_64"),
                ],
                modules=[],
            ),
            Repodata(
                name="charlie-x86_64",
                primary_rpms=[
                    Rpm.from_nevra("e-0:1.0.0-el8.x86_64"),
                    Rpm.from_nevra("e-0:1.1.0-el8.x86_64"),
                    Rpm.from_nevra("e-0:2.0.0-el8.x86_64"),
                    Rpm.from_nevra("f-0:1.1.0-el8.x86_64"),
                    Rpm.from_nevra("f-0:2.0.0-el8.x86_64"),
                ],
                modules=[
                    RpmModule(
                        name="e",
                        stream="1",
                        version=1000,
                        context="whatever",
                        arch="x86_64",
                        rpms={
                            "e-0:1.0.0-el8.x86_64",
                        },
                    ),
                    RpmModule(
                        name="e",
                        stream="1",
                        version=1001,
                        context="whatever",
                        arch="x86_64",
                        rpms={
                            "e-0:1.1.0-el8.x86_64",
                        },
                    ),
                    RpmModule(
                        name="e",
                        stream="1",
                        version=2000,
                        context="whatever2",
                        arch="x86_64",
                        rpms={
                            "e-0:3.0.0-el8.x86_64",
                        },
                    ),
                    RpmModule(
                        name="e",
                        stream="2",
                        version=2000,
                        context="whatever",
                        arch="x86_64",
                        rpms={
                            "e-0:2.0.0-el8.x86_64",
                            "f-0:2.0.0-el8.x86_64",
                        },
                    ),
                ],
            ),
        ]
        logger = MagicMock()
        actual = finder.find_non_latest_rpms(
            [Rpm.from_nevra(nevra).to_dict() for nevra in installed_rpms],
            repodatas,
            logger,
        )
        expected = [
            ('b-0:1.0.0-el8.x86_64', 'b-0:2.0.0-el8.x86_64', 'alfa-x86_64'),
            ('c-0:1.0.0-el8.x86_64', 'c-0:3.0.0-el8.x86_64', 'bravo-x86_64'),
            ('d-0:1.0.0-el8.x86_64', 'd-0:2.0.0-el8.x86_64', 'bravo-x86_64'),
            ('e-0:1.0.0-el8.x86_64', 'e-0:1.1.0-el8.x86_64', 'charlie-x86_64'),
            ('f-0:1.0.0-el8.x86_64', 'f-0:999.0.0-el8.x86_64', 'bravo-x86_64'),
        ]
        self.assertEqual(actual, expected)

    async def test_find_non_latest_rpms_with_dependency_conflicts(self):
        """
        Test that newer RPMs with incompatible dependencies are not flagged as outdated.

        Scenario: bind-dyndb-ldap has newer version available, but:
        - Installed: bind-dyndb-ldap-11.11-2 (requires bind9.18)
        - Available: bind-dyndb-ldap-11.11-3 (requires bind)
        - System has: bind9.18 installed
        - bind and bind9.18 are mutually exclusive

        Expected: bind-dyndb-ldap-11.11-2 should NOT be flagged as outdated
        """
        # Installed RPMs include bind9.18 and bind-dyndb-ldap-11.11-2
        installed_rpms = [
            "bind9.18-32:9.18.29-14.el9_8.1.x86_64",
            "bind-dyndb-ldap-0:11.11-2.el9.x86_64",
        ]

        # Create the older version with requires for bind9.18
        old_bind_dyndb_ldap = Rpm(
            name="bind-dyndb-ldap",
            epoch=0,
            version="11.11",
            release="2.el9",
            arch="x86_64",
            checksum="sha256:old",
            size=100,
            location="bind-dyndb-ldap-11.11-2.el9.x86_64.rpm",
            sourcerpm="bind-dyndb-ldap-11.11-2.el9.src.rpm",
            requires=["bind9.18"],  # Requires bind9.18
        )

        # Create the newer version with requires for bind (incompatible)
        new_bind_dyndb_ldap = Rpm(
            name="bind-dyndb-ldap",
            epoch=0,
            version="11.11",
            release="3.el9_6",
            arch="x86_64",
            checksum="sha256:new",
            size=100,
            location="bind-dyndb-ldap-11.11-3.el9_6.x86_64.rpm",
            sourcerpm="bind-dyndb-ldap-11.11-3.el9_6.src.rpm",
            requires=["bind"],  # Requires bind (conflicts with bind9.18)
        )

        finder = OutdatedRPMFinder()
        repodatas = [
            Repodata(
                name="rhel-9-appstream-e4s",
                primary_rpms=[
                    Rpm.from_nevra("bind9.18-32:9.18.29-14.el9_8.1.x86_64"),
                    old_bind_dyndb_ldap,
                    new_bind_dyndb_ldap,
                ],
                modules=[],
            ),
        ]

        logger = MagicMock()
        actual = finder.find_non_latest_rpms(
            [Rpm.from_nevra(nevra).to_dict() for nevra in installed_rpms],
            repodatas,
            logger,
        )

        # Expected: bind-dyndb-ldap should NOT be flagged as outdated
        # because the newer version has incompatible dependencies
        expected = []
        self.assertEqual(actual, expected)

        # Verify that the logger was called to indicate skipping
        logger.info.assert_called()
        log_calls = [str(call) for call in logger.info.call_args_list]
        self.assertTrue(
            any("incompatible dependencies" in call for call in log_calls),
            f"Expected incompatible dependencies log message, got: {log_calls}",
        )

    async def test_find_non_latest_rpms_no_conflict_when_exact_match_installed(self):
        """
        Test that exact package matches don't trigger false conflicts.

        Scenario: Both bind and bind9.18 are installed, newer package requires bind.
        Expected: No conflict (bind requirement is satisfied by exact match)
        """
        installed_rpms = [
            "bind-32:9.16.23-40.el9_8.1.x86_64",
            "bind9.18-32:9.18.29-14.el9_8.1.x86_64",
            "test-pkg-0:1.0.0-1.el9.x86_64",
        ]

        # Older version requires bind (which is installed)
        old_test_pkg = Rpm(
            name="test-pkg",
            epoch=0,
            version="1.0.0",
            release="1.el9",
            arch="x86_64",
            checksum="sha256:old",
            size=100,
            location="test-pkg-1.0.0-1.el9.x86_64.rpm",
            sourcerpm="test-pkg-1.0.0-1.el9.src.rpm",
            requires=["bind"],
        )

        # Newer version also requires bind (which is installed)
        new_test_pkg = Rpm(
            name="test-pkg",
            epoch=0,
            version="2.0.0",
            release="1.el9",
            arch="x86_64",
            checksum="sha256:new",
            size=100,
            location="test-pkg-2.0.0-1.el9.x86_64.rpm",
            sourcerpm="test-pkg-2.0.0-1.el9.src.rpm",
            requires=["bind"],  # bind is installed, so no conflict
        )

        finder = OutdatedRPMFinder()
        repodatas = [
            Repodata(
                name="rhel-9-appstream",
                primary_rpms=[
                    Rpm.from_nevra("bind-32:9.16.23-40.el9_8.1.x86_64"),
                    Rpm.from_nevra("bind9.18-32:9.18.29-14.el9_8.1.x86_64"),
                    old_test_pkg,
                    new_test_pkg,
                ],
                modules=[],
            ),
        ]

        logger = MagicMock()
        actual = finder.find_non_latest_rpms(
            [Rpm.from_nevra(nevra).to_dict() for nevra in installed_rpms],
            repodatas,
            logger,
        )

        # Expected: test-pkg SHOULD be flagged as outdated because bind requirement is satisfied
        expected = [('test-pkg-0:1.0.0-1.el9.x86_64', 'test-pkg-0:2.0.0-1.el9.x86_64', 'rhel-9-appstream')]
        self.assertEqual(actual, expected)

    def test_versioned_variant_regex_true_positives(self):
        """True positives: real versioned variants should be detected by the regex"""
        regex = OutdatedRPMFinder._VERSIONED_VARIANT_RE
        # bind -> bind9.18: suffix "9.18" starts with digit, not followed by alpha
        self.assertIsNotNone(regex.match("9.18"), "bind9.18 suffix should match")
        # python -> python3.11: suffix "3.11"
        self.assertIsNotNone(regex.match("3.11"), "python3.11 suffix should match")
        # skopeo -> skopeo-2: suffix "-2" (separator + digit)
        self.assertIsNotNone(regex.match("-2"), "skopeo-2 suffix should match")
        # nodejs -> nodejs18: suffix "18"
        self.assertIsNotNone(regex.match("18"), "nodejs18 suffix should match")

    def test_versioned_variant_regex_false_positive_prevention(self):
        """False-positive prevention: functional name components should NOT match"""
        regex = OutdatedRPMFinder._VERSIONED_VARIANT_RE
        # kernel -> kernel-64k-core: suffix "-64k-core", digit "6" followed by alpha "k"
        self.assertIsNone(regex.match("-64k-core"), "kernel-64k-core suffix should NOT match")
        # kernel -> kernel-rt-core: suffix "-rt-core", no digit after separator
        self.assertIsNone(regex.match("-rt-core"), "kernel-rt-core suffix should NOT match")

    def test_has_incompatible_dependencies_true_positive_bind(self):
        """True positive: bind vs bind9.18 is correctly detected as incompatible"""
        candidate_rpm = Rpm(
            name="test-pkg",
            epoch=0,
            version="2.0.0",
            release="1.el9",
            arch="x86_64",
            checksum="sha256:new",
            size=100,
            location="test-pkg-2.0.0-1.el9.x86_64.rpm",
            sourcerpm="test-pkg-2.0.0-1.el9.src.rpm",
            requires=["bind"],  # requires "bind" base package
        )
        # bind9.18 is installed — a genuinely versioned variant of bind
        installed_rpms = {
            "bind9.18": Rpm.from_nevra("bind9.18-32:9.18.29-14.el9.x86_64").to_dict(),
            "test-pkg": Rpm.from_nevra("test-pkg-0:1.0.0-1.el9.x86_64").to_dict(),
        }
        result = OutdatedRPMFinder._has_incompatible_dependencies(candidate_rpm, installed_rpms)
        self.assertTrue(result, "Should detect bind vs bind9.18 as incompatible versioned variant")

    def test_has_incompatible_dependencies_true_positive_separator_variant(self):
        """True positive: skopeo vs skopeo-2 is correctly detected as incompatible"""
        candidate_rpm = Rpm(
            name="test-pkg",
            epoch=0,
            version="2.0.0",
            release="1.el9",
            arch="x86_64",
            checksum="sha256:new",
            size=100,
            location="test-pkg-2.0.0-1.el9.x86_64.rpm",
            sourcerpm="test-pkg-2.0.0-1.el9.src.rpm",
            requires=["skopeo"],  # requires "skopeo" base package
        )
        # skopeo-2 is installed — a versioned variant with separator
        installed_rpms = {
            "skopeo-2": Rpm.from_nevra("skopeo-2-0:1.0.0-1.el9.x86_64").to_dict(),
            "test-pkg": Rpm.from_nevra("test-pkg-0:1.0.0-1.el9.x86_64").to_dict(),
        }
        result = OutdatedRPMFinder._has_incompatible_dependencies(candidate_rpm, installed_rpms)
        self.assertTrue(result, "Should detect skopeo vs skopeo-2 as incompatible versioned variant")

    def test_has_incompatible_dependencies_no_false_positive_kernel_64k(self):
        """kernel-64k-core is NOT a versioned variant of kernel — digits followed by alpha"""
        candidate_rpm = Rpm(
            name="kernel-64k-core",
            epoch=0,
            version="5.14.0",
            release="503.el9",
            arch="aarch64",
            checksum="sha256:new",
            size=100,
            location="kernel-64k-core-5.14.0-503.el9.aarch64.rpm",
            sourcerpm="kernel-5.14.0-503.el9.src.rpm",
            requires=["kernel"],  # kernel-64k-core requires kernel
        )
        installed_rpms = {
            "kernel-64k-core": Rpm.from_nevra("kernel-64k-core-0:5.14.0-427.el9.aarch64").to_dict(),
            "kernel": Rpm.from_nevra("kernel-0:5.14.0-427.el9.aarch64").to_dict(),
        }
        result = OutdatedRPMFinder._has_incompatible_dependencies(candidate_rpm, installed_rpms)
        # kernel requirement IS satisfied by installed "kernel", so no conflict
        self.assertFalse(result, "kernel-64k-core requiring kernel should not be flagged")

    def test_has_incompatible_dependencies_no_false_positive_kernel_rt(self):
        """kernel-rt-core is NOT a versioned variant of kernel — no digit after separator"""
        candidate_rpm = Rpm(
            name="kernel-rt-core",
            epoch=0,
            version="5.14.0",
            release="503.el9",
            arch="x86_64",
            checksum="sha256:new",
            size=100,
            location="kernel-rt-core-5.14.0-503.el9.x86_64.rpm",
            sourcerpm="kernel-rt-5.14.0-503.el9.src.rpm",
            requires=["kernel"],  # kernel-rt-core requires kernel
        )
        installed_rpms = {
            "kernel-rt-core": Rpm.from_nevra("kernel-rt-core-0:5.14.0-427.el9.x86_64").to_dict(),
            "kernel": Rpm.from_nevra("kernel-0:5.14.0-427.el9.x86_64").to_dict(),
        }
        result = OutdatedRPMFinder._has_incompatible_dependencies(candidate_rpm, installed_rpms)
        self.assertFalse(result, "kernel-rt-core requiring kernel should not be flagged")

    async def test_find_non_latest_rpms_kernel_subpackage_not_skipped(self):
        """Integration: kernel-64k-core outdated RPM is correctly reported, not skipped by dep check"""
        installed_rpms = [
            "kernel-0:5.14.0-427.el9.aarch64",
            "kernel-64k-core-0:5.14.0-427.el9.aarch64",
        ]
        old_kernel_64k = Rpm(
            name="kernel-64k-core",
            epoch=0,
            version="5.14.0",
            release="427.el9",
            arch="aarch64",
            checksum="sha256:old",
            size=100,
            location="kernel-64k-core-5.14.0-427.el9.aarch64.rpm",
            sourcerpm="kernel-5.14.0-427.el9.src.rpm",
            requires=["kernel"],
        )
        new_kernel_64k = Rpm(
            name="kernel-64k-core",
            epoch=0,
            version="5.14.0",
            release="503.el9",
            arch="aarch64",
            checksum="sha256:new",
            size=100,
            location="kernel-64k-core-5.14.0-503.el9.aarch64.rpm",
            sourcerpm="kernel-5.14.0-503.el9.src.rpm",
            requires=["kernel"],
        )

        finder = OutdatedRPMFinder()
        repodatas = [
            Repodata(
                name="rhel-9-baseos",
                primary_rpms=[
                    Rpm.from_nevra("kernel-0:5.14.0-503.el9.aarch64"),
                    old_kernel_64k,
                    new_kernel_64k,
                ],
                modules=[],
            ),
        ]
        logger = MagicMock()

        actual = finder.find_non_latest_rpms(
            [Rpm.from_nevra(nevra).to_dict() for nevra in installed_rpms],
            repodatas,
            logger,
        )
        # Both kernel and kernel-64k-core should be flagged as outdated
        expected_names = {"kernel", "kernel-64k-core"}
        actual_names = {nvra.split("-0:")[0] for nvra, _, _ in actual}
        self.assertEqual(actual_names, expected_names, "Both kernel and kernel-64k-core should be outdated")
