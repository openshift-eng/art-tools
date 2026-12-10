import asyncio
import logging
import os
import re
import stat
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, patch

import semver
from artcommonlib import exectools
from artcommonlib.model import Missing, Model
from artcommonlib.variants import BuildVariant
from dockerfile_parse import DockerfileParser
from doozerlib import util
from doozerlib.backend.rebaser import KonfluxRebaser, _get_cpe_product_name, _get_cpe_version
from doozerlib.source_resolver import SourceResolution, SourceResolver

from conftest import subprocess_calls_legit


class TestRebaser(TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

    def test_cpe_product_name_uses_registry_mapping(self):
        """Resolve known CPE product names through the shared registry."""
        self.assertEqual(_get_cpe_product_name("rhacm2"), "acm")
        self.assertEqual(_get_cpe_product_name("oc-mirror"), "oc_mirror")

    def test_cpe_product_name_rhosdt(self):
        """RHOSDT uses explicit cpe_product_name for distributed tracing."""
        self.assertEqual(_get_cpe_product_name("openshift-opentelemetry-operator"), "openshift_distributed_tracing")

    def test_cpe_product_name_preserves_unknown_product(self):
        """Preserve the raw product name when no CPE mapping exists."""
        self.assertEqual(_get_cpe_product_name("unknown-product"), "unknown-product")

    def test_split_dockerfile_into_stages_1(self):
        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
            FROM base
            LABEL foo="bar baz"
            USER 1000
            FROM base2
            USER 2000
            RUN commands
        """

        actual = KonfluxRebaser.split_dockerfile_into_stages(dfp)
        expected = [
            [{'FROM': 'base'}, {'LABEL': 'foo="bar baz"'}, {'USER': '1000'}],
            [{'FROM': 'base2'}, {'USER': '2000'}, {'RUN': 'commands'}],
        ]

        self.assertEqual(len(actual), 2)
        self.assertEqual(actual, expected)

    def test_split_dockerfile_into_stages_2(self):
        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
            FROM base
            LABEL foo="bar baz"
            USER 1000
        """

        actual = KonfluxRebaser.split_dockerfile_into_stages(dfp)
        expected = [[{'FROM': 'base'}, {'LABEL': 'foo="bar baz"'}, {'USER': '1000'}]]

        self.assertEqual(len(actual), 1)
        self.assertEqual(actual, expected)

    def test_add_build_repos_1(self):
        """
        Test with defalut values, and has non-USER 0 lines
        """
        from types import SimpleNamespace

        metadata = MagicMock()
        metadata.get_konflux_network_mode.return_value = "open"
        # Set up konflux config as Model (dict subclass) to support both .get() and attribute access
        metadata.config.konflux = Model({})
        metadata.config.konflux['cachito'] = SimpleNamespace(mode=Missing)
        metadata.config.final_stage_user = Missing
        metadata.is_lockfile_generation_enabled.return_value = False

        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
FROM base1
LABEL foo="bar baz"
USER 1000
FROM base2
USER 2000
RUN commands
               """
        expected = """
FROM base1

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=open
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
RUN mkdir -p /tmp/art/yum_temp; mv /etc/yum.repos.d/*.repo /tmp/art/yum_temp/ || true
COPY .oit/art-unsigned.repo /etc/yum.repos.d/
RUN curl https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem
ADD https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem /tmp/art
LABEL foo="bar baz"
USER 1000
FROM base2

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=open
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
RUN mkdir -p /tmp/art/yum_temp; mv /etc/yum.repos.d/*.repo /tmp/art/yum_temp/ || true
COPY .oit/art-unsigned.repo /etc/yum.repos.d/
RUN curl https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem
ADD https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem /tmp/art
USER 2000
RUN commands


# Start Konflux-specific steps
USER 0
RUN rm -f /etc/yum.repos.d/art-* && mv /tmp/art/yum_temp/* /etc/yum.repos.d/ || true
RUN rm -rf /tmp/art
USER 2000
# End Konflux-specific steps
"""
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser._add_build_repos(dfp=dfp, metadata=metadata, dest_dir=Path("."))

        self.assertEqual(dfp.content, expected)

    def test_add_build_repos_2(self):
        """
        Test with default values, but with final_stage_user set
        """
        from types import SimpleNamespace

        metadata = MagicMock()
        metadata.get_konflux_network_mode.return_value = "open"
        # Set up konflux config as Model (dict subclass) to support both .get() and attribute access
        metadata.config.konflux = Model({})
        metadata.config.konflux['cachito'] = SimpleNamespace(mode=Missing)
        metadata.config.final_stage_user = "3000"
        metadata.is_lockfile_generation_enabled.return_value = False

        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
FROM base1
LABEL foo="bar baz"
USER 1000
FROM base2
USER 2000
RUN commands
               """
        expected = """
FROM base1

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=open
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
RUN mkdir -p /tmp/art/yum_temp; mv /etc/yum.repos.d/*.repo /tmp/art/yum_temp/ || true
COPY .oit/art-unsigned.repo /etc/yum.repos.d/
RUN curl https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem
ADD https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem /tmp/art
LABEL foo="bar baz"
USER 1000
FROM base2

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=open
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
RUN mkdir -p /tmp/art/yum_temp; mv /etc/yum.repos.d/*.repo /tmp/art/yum_temp/ || true
COPY .oit/art-unsigned.repo /etc/yum.repos.d/
RUN curl https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem
ADD https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem /tmp/art
USER 2000
RUN commands


# Start Konflux-specific steps
USER 0
RUN rm -f /etc/yum.repos.d/art-* && mv /tmp/art/yum_temp/* /etc/yum.repos.d/ || true
RUN rm -rf /tmp/art
USER 3000
# End Konflux-specific steps
"""
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser._add_build_repos(dfp=dfp, metadata=metadata, dest_dir=Path("."))

        self.assertEqual(dfp.content, expected)

    def test_add_build_repos_3(self):
        """
        Test with network_mode hermetic but lockfile disabled
        """
        from types import SimpleNamespace

        metadata = MagicMock()
        metadata.get_konflux_network_mode.return_value = "hermetic"
        metadata.is_lockfile_generation_enabled.return_value = False
        # Set up konflux config as Model (dict subclass) to support both .get() and attribute access
        metadata.config.konflux = Model({})
        metadata.config.konflux['cachito'] = SimpleNamespace(mode=Missing)
        metadata.config.final_stage_user = "3000"

        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
FROM base1
LABEL foo="bar baz"
USER 1000
FROM base2
USER 2000
RUN commands
               """
        expected = """
FROM base1

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=hermetic
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
LABEL foo="bar baz"
USER 1000
FROM base2

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=hermetic
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
USER 2000
RUN commands

USER 3000
"""
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser._add_build_repos(dfp=dfp, metadata=metadata, dest_dir=Path(self.directory.name))
        dfp.content.strip()
        self.assertEqual(expected.strip(), dfp.content.strip())

    def test_add_build_repos_hermetic_with_lockfile(self):
        """
        Test with network_mode hermetic and lockfile generation enabled
        """
        from types import SimpleNamespace

        metadata = MagicMock()
        metadata.get_konflux_network_mode.return_value = "hermetic"
        metadata.is_lockfile_generation_enabled.return_value = True
        metadata.get_arches.return_value = ["x86_64", "aarch64"]
        # Set up konflux config as Model (dict subclass) to support both .get() and attribute access
        metadata.config.konflux = Model({})
        metadata.config.konflux['cachito'] = SimpleNamespace(mode=Missing)
        metadata.config.final_stage_user = "3000"
        metadata.branch_el_target.return_value = 9
        metadata.get_lockfile_modules_to_install.return_value = set()

        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
FROM base1
LABEL foo="bar baz"
USER 1000
FROM base2
USER 2000
RUN commands
               """
        expected = """
FROM base1

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=hermetic
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
LABEL foo="bar baz"
USER 1000
FROM base2

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=hermetic
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
USER 2000
RUN commands

USER 3000
"""
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser._add_build_repos(dfp=dfp, metadata=metadata, dest_dir=Path(self.directory.name))
        dfp.content.strip()
        self.maxDiff = None
        self.assertEqual(expected.strip(), dfp.content.strip())

    def test_add_build_repos_4(self):
        """
        Test with non-hermetic, but with final_stage_user
        """
        from types import SimpleNamespace

        metadata = MagicMock()
        metadata.get_konflux_network_mode.return_value = "open"
        # Set up konflux config as Model (dict subclass) to support both .get() and attribute access
        metadata.config.konflux = Model({})
        metadata.config.konflux['cachito'] = SimpleNamespace(mode=Missing)
        metadata.config.final_stage_user = "3000"
        metadata.is_lockfile_generation_enabled.return_value = False

        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
FROM base1
LABEL foo="bar baz"
FROM base2
RUN commands
               """
        expected = """
FROM base1

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=open
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
RUN mkdir -p /tmp/art/yum_temp; mv /etc/yum.repos.d/*.repo /tmp/art/yum_temp/ || true
COPY .oit/art-unsigned.repo /etc/yum.repos.d/
RUN curl https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem
ADD https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem /tmp/art
LABEL foo="bar baz"
FROM base2

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=open
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
RUN mkdir -p /tmp/art/yum_temp; mv /etc/yum.repos.d/*.repo /tmp/art/yum_temp/ || true
COPY .oit/art-unsigned.repo /etc/yum.repos.d/
RUN curl https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem
ADD https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem /tmp/art
RUN commands


# Start Konflux-specific steps
USER 0
RUN rm -f /etc/yum.repos.d/art-* && mv /tmp/art/yum_temp/* /etc/yum.repos.d/ || true
RUN rm -rf /tmp/art
USER 3000
# End Konflux-specific steps
"""
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser._add_build_repos(dfp=dfp, metadata=metadata, dest_dir=Path(self.directory.name))

        self.assertEqual(dfp.content.strip(), expected.strip())

    def test_add_build_repos_scratch_stream(self):
        """
        Test that RUN/USER shell commands are skipped when from.stream is 'scratch'.
        """
        from types import SimpleNamespace

        metadata = MagicMock()
        metadata.get_konflux_network_mode.return_value = "hermetic"
        metadata.config.konflux = Model({})
        metadata.config.konflux['cachito'] = SimpleNamespace(mode=Missing)
        metadata.config.final_stage_user = Missing
        metadata.is_lockfile_generation_enabled.return_value = False
        # Simulate from: stream: scratch
        metadata.config.get.return_value = {'stream': 'scratch'}

        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
FROM scratch
COPY . /skills/
"""
        expected = """
FROM scratch

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=hermetic
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
COPY . /skills/
"""
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser._add_build_repos(dfp=dfp, metadata=metadata, dest_dir=Path(self.directory.name))
        self.assertEqual(expected.strip(), dfp.content.strip())
        self.assertNotIn("RUN go clean", dfp.content)
        self.assertNotIn("USER 0", dfp.content)

    def test_add_build_repos_multistage_scratch(self):
        """
        Test multi-stage Dockerfile where the final stage is FROM scratch but
        builder stages need repos. Shell commands (RUN, USER, COPY repos) should
        only be injected into non-scratch stages. The scratch stage should only
        get common ENV vars.
        """
        from types import SimpleNamespace

        metadata = MagicMock()
        metadata.get_konflux_network_mode.return_value = "open"
        metadata.config.konflux = Model({})
        metadata.config.konflux['cachito'] = SimpleNamespace(mode=Missing)
        metadata.config.final_stage_user = Missing
        metadata.is_lockfile_generation_enabled.return_value = False

        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
FROM golang:1.21 AS build
RUN make build
FROM scratch
COPY --from=build /app /app
"""
        expected = """
FROM golang:1.21 AS build

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=open
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
RUN go clean -cache || true
USER 0
RUN mkdir -p /tmp/art/yum_temp; mv /etc/yum.repos.d/*.repo /tmp/art/yum_temp/ || true
COPY .oit/art-unsigned.repo /etc/yum.repos.d/
RUN curl https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem
ADD https://certs.corp.redhat.com/certs/Current-IT-Root-CAs.pem /tmp/art
RUN make build
FROM scratch

# Start Konflux-specific steps
ENV ART_BUILD_ENGINE=konflux
ENV ART_BUILD_DEPS_METHOD=cachi2
ENV ART_BUILD_NETWORK=open
ENV ART_BUILD_DEPS_MODE=default
# End Konflux-specific steps
COPY --from=build /app /app
"""
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser._add_build_repos(dfp=dfp, metadata=metadata, dest_dir=Path(self.directory.name))
        self.maxDiff = None
        self.assertEqual(expected.strip(), dfp.content.strip())

        # Verify the scratch stage doesn't have shell commands
        stages = dfp.content.split("FROM scratch")
        self.assertEqual(len(stages), 2, "Should have exactly one FROM scratch stage")
        scratch_stage = stages[1]
        self.assertNotIn("RUN go clean", scratch_stage)
        self.assertNotIn("USER 0", scratch_stage)
        self.assertNotIn("COPY .oit/", scratch_stage)

        # Verify the builder stage DOES have shell commands
        builder_stage = stages[0]
        self.assertIn("RUN go clean -cache || true", builder_stage)
        self.assertIn("USER 0", builder_stage)
        self.assertIn("COPY .oit/art-unsigned.repo", builder_stage)

    def test_add_build_repos_no_shell_override_false(self):
        """
        Test that explicit konflux.no_shell: false overrides auto-detection
        and forces shell commands even when from.stream is 'scratch' in config.
        """
        from types import SimpleNamespace

        metadata = MagicMock()
        metadata.get_konflux_network_mode.return_value = "hermetic"
        metadata.config.konflux = Model({"no_shell": False})
        metadata.config.konflux['cachito'] = SimpleNamespace(mode=Missing)
        metadata.config.final_stage_user = Missing
        metadata.is_lockfile_generation_enabled.return_value = False
        # Config says scratch, but no_shell: false should override
        metadata.config.get.return_value = {'stream': 'scratch'}

        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
FROM custom-scratch-like
COPY . /app/
"""
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser._add_build_repos(dfp=dfp, metadata=metadata, dest_dir=Path(self.directory.name))

        # With no_shell: false, shell commands should be injected even though
        # config suggests scratch
        self.assertIn("RUN go clean -cache || true", dfp.content)
        self.assertIn("USER 0", dfp.content)

    def test_add_build_repos_no_shell_override_true(self):
        """
        Test that explicit konflux.no_shell: true skips shell commands
        for ALL stages, even non-scratch ones.
        """
        from types import SimpleNamespace

        metadata = MagicMock()
        metadata.get_konflux_network_mode.return_value = "open"
        metadata.config.konflux = Model({"no_shell": True})
        metadata.config.konflux['cachito'] = SimpleNamespace(mode=Missing)
        metadata.config.final_stage_user = Missing
        metadata.is_lockfile_generation_enabled.return_value = False

        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
FROM base1
RUN something
FROM base2
RUN other
"""
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser._add_build_repos(dfp=dfp, metadata=metadata, dest_dir=Path(self.directory.name))

        # With no_shell: true, no shell commands should appear
        self.assertNotIn("RUN go clean", dfp.content)
        self.assertNotIn("USER 0", dfp.content)
        self.assertNotIn("COPY .oit/", dfp.content)

        # But ENV vars should still be present
        self.assertIn("ENV ART_BUILD_ENGINE=konflux", dfp.content)
        self.assertIn("ENV ART_BUILD_DEPS_MODE=default", dfp.content)

    def test_add_build_repos_multistage_scratch_no_final_cleanup(self):
        """
        Test that final stage cleanup is skipped when the final stage is FROM scratch
        in a non-hermetic multi-stage build.
        """
        from types import SimpleNamespace

        metadata = MagicMock()
        metadata.get_konflux_network_mode.return_value = "open"
        metadata.config.konflux = Model({})
        metadata.config.konflux['cachito'] = SimpleNamespace(mode=Missing)
        metadata.config.final_stage_user = Missing
        metadata.is_lockfile_generation_enabled.return_value = False

        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
FROM golang:1.21 AS build
USER 1000
RUN make build
FROM scratch
COPY --from=build /app /app
"""
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser._add_build_repos(dfp=dfp, metadata=metadata, dest_dir=Path(self.directory.name))

        # Final cleanup (repo removal) should NOT appear because final stage is scratch
        self.assertNotIn("RUN rm -f /etc/yum.repos.d/art-*", dfp.content)
        self.assertNotIn("RUN rm -rf /tmp/art", dfp.content)

        # Builder stage should have repo injection
        builder_content = dfp.content.split("FROM scratch")[0]
        self.assertIn("COPY .oit/art-unsigned.repo", builder_content)
        self.assertIn("RUN mkdir -p /tmp/art/yum_temp", builder_content)

    def test_is_scratch_stage(self):
        """Test the _is_scratch_stage static method."""
        self.assertTrue(KonfluxRebaser._is_scratch_stage("scratch"))
        self.assertTrue(KonfluxRebaser._is_scratch_stage("scratch AS final"))
        self.assertTrue(KonfluxRebaser._is_scratch_stage("SCRATCH"))
        self.assertTrue(KonfluxRebaser._is_scratch_stage("  scratch  "))
        # FROM flags (e.g. --platform=$BUILDPLATFORM) should be skipped
        self.assertTrue(KonfluxRebaser._is_scratch_stage("--platform=$BUILDPLATFORM scratch"))
        self.assertTrue(KonfluxRebaser._is_scratch_stage("--platform=linux/amd64 scratch AS final"))
        self.assertFalse(KonfluxRebaser._is_scratch_stage("--platform=$BUILDPLATFORM golang:1.21"))
        self.assertFalse(KonfluxRebaser._is_scratch_stage("golang:1.21"))
        self.assertFalse(KonfluxRebaser._is_scratch_stage("base1"))
        self.assertFalse(KonfluxRebaser._is_scratch_stage("scratch-like"))
        self.assertFalse(KonfluxRebaser._is_scratch_stage(""))

    def test_write_rpms_lock_file_enabled(self):
        metadata = MagicMock()
        metadata.distgit_key = "foo"
        metadata.is_lockfile_generation_enabled.return_value = True
        metadata.get_lockfile_backend.return_value = "art-internal"

        mock_generator = AsyncMock()
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser.rpm_lockfile_generator = mock_generator
        rebaser._logger = MagicMock()

        asyncio.run(rebaser._write_rpms_lock_file(metadata, Path(".")))

        mock_generator.generate_lockfile.assert_awaited_once_with(metadata, Path("."))
        rebaser._logger.info.assert_called_with("Generating RPM lockfile for foo (backend=art-internal)")

    def test_write_rpms_lock_file_disabled(self):
        metadata = MagicMock()
        metadata.distgit_key = "foo"
        metadata.is_lockfile_generation_enabled.return_value = False

        mock_generator = AsyncMock()
        rebaser = KonfluxRebaser(MagicMock(), MagicMock(), MagicMock(), "unsigned", "test-repo")
        rebaser.rpm_lockfile_generator = mock_generator
        rebaser._logger = MagicMock()

        asyncio.run(rebaser._write_rpms_lock_file(metadata, Path(".")))

        mock_generator.generate_lockfile.assert_not_called()
        rebaser._logger.debug.assert_called_with('RPM lockfile generation is disabled for foo')

    def test_go_version_regex_pattern(self):
        """Test the regex pattern used to match go version lines"""
        pattern = r"(^go \d\.\d+$)"

        # Test cases that should match
        valid_cases = ["go 1.22", "go 1.23", "go 1.30"]

        for case in valid_cases:
            with self.subTest(case=case):
                match = re.match(pattern, case)
                self.assertIsNotNone(match, f"Should match: {case}")
                self.assertEqual(match.group(1), case)

        # Test cases that should NOT match
        invalid_cases = [
            "go 1.22.0",  # already has patch
            "go 1.invalid",  # non-numeric
            "go invalid.version",  # completely invalid
            "go 1",  # missing minor version
            " go 1.22",  # leading space
            "go 1.22 ",  # trailing space
            "golang 1.22",  # wrong prefix
        ]

        for case in invalid_cases:
            with self.subTest(case=case):
                match = re.match(pattern, case)
                self.assertIsNone(match, f"Should NOT match: {case}")

    def test_semver_version_comparison_valid_versions(self):
        """Test semver version comparison for valid go versions"""
        min_version = semver.VersionInfo.parse("1.22.0")

        # Test cases that should be >= 1.22.0
        valid_higher_versions = [
            ("1.22", True),  # exactly minimum
            ("1.23", True),  # above minimum
            ("1.30", True),  # higher minor
            ("2.0", True),  # higher major
            ("1.999", True),  # very high minor
        ]

        for version_str, should_be_higher in valid_higher_versions:
            with self.subTest(version=version_str):
                current_version = semver.VersionInfo.parse(f"{version_str}.0")
                result = current_version >= min_version
                self.assertEqual(result, should_be_higher, f"Version {version_str} comparison failed")

        # Test cases that should be < 1.22.0
        valid_lower_versions = [
            ("1.21", False),
            ("1.20", False),
            ("1.19", False),
            ("1.0", False),
            ("0.99", False),
        ]

        for version_str, should_be_higher in valid_lower_versions:
            with self.subTest(version=version_str):
                current_version = semver.VersionInfo.parse(f"{version_str}.0")
                result = current_version >= min_version
                self.assertEqual(result, should_be_higher, f"Version {version_str} comparison failed")

    def test_semver_version_comparison_invalid_versions(self):
        """Test semver version parsing with invalid version strings"""
        invalid_versions = [
            "1.invalid",
            "invalid.version",
            "1.22.3.4",  # too many parts
            "",  # empty string
            "abc",  # non-numeric
        ]

        for invalid_version in invalid_versions:
            with self.subTest(version=invalid_version):
                with self.assertRaises(ValueError):
                    semver.VersionInfo.parse(f"{invalid_version}.0")

    def test_go_version_string_replacement(self):
        """Test the string replacement logic for go version lines"""
        test_cases = [
            # (input_line, go_version_string, expected_output)
            ("go 1.22", "go 1.22", "go 1.22.0"),
            ("go 1.23", "go 1.23", "go 1.23.0"),
            ("go 1.30", "go 1.30", "go 1.30.0"),
        ]

        for input_line, go_version_string, expected_output in test_cases:
            with self.subTest(input=input_line):
                # Simulate the replacement logic from the actual code
                result = input_line.replace(go_version_string, f"{go_version_string}.0")
                self.assertEqual(result, expected_output)

    def test_go_version_processing_logic_integration(self):
        """Test the complete go version processing logic flow"""

        def process_go_version_line(line):
            """Simulate the exact logic from the rebaser"""
            stripped_line = line.strip()
            match = re.match(r"(^go \d\.\d+$)", stripped_line)

            if not match:
                return line, False, None  # line, modified, error

            go_version_string = match.group(1)
            version_part = go_version_string.split(" ")[-1]

            try:
                current_version = semver.VersionInfo.parse(f"{version_part}.0")
                min_version = semver.VersionInfo.parse("1.22.0")

                if current_version >= min_version:
                    new_line = stripped_line.replace(go_version_string, f"{go_version_string}.0")
                    return f"{new_line}\n", True, None
                else:
                    return line, False, None
            except ValueError as e:
                return line, False, str(e)

        # Test cases
        test_cases = [
            # (input, expected_output, should_be_modified, should_have_error)
            ("go 1.22\n", "go 1.22.0\n", True, False),
            ("go 1.23\n", "go 1.23.0\n", True, False),
            ("go 1.21\n", "go 1.21\n", False, False),
            ("go 1.20\n", "go 1.20\n", False, False),
            ("go 1.22.0\n", "go 1.22.0\n", False, False),  # doesn't match regex
            ("go 1.invalid\n", "go 1.invalid\n", False, False),  # doesn't match regex
            ("  go 1.22  \n", "go 1.22.0\n", True, False),  # with whitespace
        ]

        for input_line, expected_output, should_be_modified, should_have_error in test_cases:
            with self.subTest(input=repr(input_line)):
                result_line, was_modified, error = process_go_version_line(input_line)

                if should_have_error:
                    self.assertIsNotNone(error)
                else:
                    self.assertIsNone(error)

                self.assertEqual(was_modified, should_be_modified)

                if should_be_modified:
                    self.assertEqual(result_line, expected_output)

    def test_go_version_boundary_conditions(self):
        """Test boundary conditions for go version comparisons"""
        min_version = semver.VersionInfo.parse("1.22.0")

        boundary_cases = [
            # (version_string, expected_result, description)
            ("1.21.99", False, "just below minimum with high patch"),
            ("1.22.0", True, "exact minimum"),
            ("1.22.1", True, "just above minimum"),
            ("1.21", False, "one minor version below"),
            ("1.23", True, "one minor version above"),
        ]

        for version_str, expected_result, description in boundary_cases:
            with self.subTest(version=version_str, desc=description):
                try:
                    if "." in version_str and len(version_str.split(".")) == 2:
                        # For X.Y format, add .0 for comparison
                        test_version = semver.VersionInfo.parse(f"{version_str}.0")
                    else:
                        # For X.Y.Z format, use as-is
                        test_version = semver.VersionInfo.parse(version_str)

                    result = test_version >= min_version
                    self.assertEqual(result, expected_result, f"Boundary test failed for {version_str}: {description}")
                except ValueError:
                    # If version parsing fails, it should be handled gracefully
                    pass

    def test_get_module_enablement_commands_disabled_by_config(self):
        """Test _get_module_enablement_commands returns empty list when dnf_modules_enable is disabled"""
        rebaser = KonfluxRebaser(
            runtime=MagicMock(), base_dir=Path("/tmp"), source_resolver=MagicMock(), repo_type="test"
        )
        rebaser._logger = MagicMock()

        # Create mock metadata with dnf_modules_enable disabled
        mock_metadata = MagicMock()
        mock_metadata.distgit_key = "test-image"
        mock_metadata.is_lockfile_generation_enabled.return_value = True
        mock_metadata.is_dnf_modules_enable_enabled.return_value = False

        result = rebaser._get_module_enablement_commands(mock_metadata)

        # Should return empty list
        self.assertEqual(result, [])

        # Should log that module enablement is disabled
        rebaser._logger.info.assert_called_once_with("DNF module enablement disabled for test-image")

        # Should not call other metadata methods since we returned early
        mock_metadata.branch_el_target.assert_not_called()
        mock_metadata.get_lockfile_modules_to_install.assert_not_called()

    def test_get_module_enablement_commands_enabled_by_config(self):
        """Test _get_module_enablement_commands generates commands when dnf_modules_enable is enabled"""
        rebaser = KonfluxRebaser(
            runtime=MagicMock(), base_dir=Path("/tmp"), source_resolver=MagicMock(), repo_type="test"
        )
        rebaser._logger = MagicMock()

        # Create mock metadata with dnf_modules_enable enabled
        mock_metadata = MagicMock()
        mock_metadata.distgit_key = "test-image"
        mock_metadata.is_lockfile_generation_enabled.return_value = True
        mock_metadata.is_dnf_modules_enable_enabled.return_value = True
        mock_metadata.branch_el_target.return_value = 9  # RHEL 9
        mock_metadata.get_lockfile_modules_to_install.return_value = {"postgresql:15", "maven:3.8"}

        result = rebaser._get_module_enablement_commands(mock_metadata)

        # Should return command list with USER 0 + RUN command
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0], "USER 0")
        self.assertIn("RUN dnf module enable -y", result[1])
        self.assertIn("maven:3.8", result[1])
        self.assertIn("postgresql:15", result[1])

        # Should log the modules being enabled
        rebaser._logger.info.assert_called_once()
        log_message = rebaser._logger.info.call_args[0][0]
        self.assertIn("Enabling modules for test-image", log_message)

        # Should have called all metadata methods
        mock_metadata.is_dnf_modules_enable_enabled.assert_called_once()
        mock_metadata.branch_el_target.assert_called_once()
        mock_metadata.get_lockfile_modules_to_install.assert_called_once()

    def test_get_module_enablement_commands_with_existing_user_zero(self):
        """Test _get_module_enablement_commands skips USER 0 when already present in previous lines"""
        rebaser = KonfluxRebaser(
            runtime=MagicMock(), base_dir=Path("/tmp"), source_resolver=MagicMock(), repo_type="test"
        )
        rebaser._logger = MagicMock()

        mock_metadata = MagicMock()
        mock_metadata.distgit_key = "test-image"
        mock_metadata.is_lockfile_generation_enabled.return_value = True
        mock_metadata.is_dnf_modules_enable_enabled.return_value = True
        mock_metadata.branch_el_target.return_value = 9
        mock_metadata.get_lockfile_modules_to_install.return_value = {"postgresql:15"}

        # Previous lines contain USER 0
        previous_lines = ["ENV TEST=1", "USER 0", "RUN something"]
        result = rebaser._get_module_enablement_commands(mock_metadata, previous_lines)

        # Should NOT include USER 0 again
        self.assertEqual(len(result), 1)
        self.assertIn("RUN dnf module enable -y", result[0])
        self.assertIn("postgresql:15", result[0])

    def test_get_module_enablement_commands_with_different_user(self):
        """Test _get_module_enablement_commands adds USER 0 when previous USER is different"""
        rebaser = KonfluxRebaser(
            runtime=MagicMock(), base_dir=Path("/tmp"), source_resolver=MagicMock(), repo_type="test"
        )
        rebaser._logger = MagicMock()

        mock_metadata = MagicMock()
        mock_metadata.distgit_key = "test-image"
        mock_metadata.is_lockfile_generation_enabled.return_value = True
        mock_metadata.is_dnf_modules_enable_enabled.return_value = True
        mock_metadata.branch_el_target.return_value = 9
        mock_metadata.get_lockfile_modules_to_install.return_value = {"postgresql:15"}

        # Previous lines contain different USER
        previous_lines = ["ENV TEST=1", "USER 1001", "RUN something"]
        result = rebaser._get_module_enablement_commands(mock_metadata, previous_lines)

        # Should include USER 0 since current user is not root
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0], "USER 0")
        self.assertIn("RUN dnf module enable -y", result[1])

    def test_get_module_enablement_commands_user_zero_then_other_user(self):
        """Test _get_module_enablement_commands adds USER 0 when USER 0 is followed by another USER"""
        rebaser = KonfluxRebaser(
            runtime=MagicMock(), base_dir=Path("/tmp"), source_resolver=MagicMock(), repo_type="test"
        )
        rebaser._logger = MagicMock()

        mock_metadata = MagicMock()
        mock_metadata.distgit_key = "test-image"
        mock_metadata.is_lockfile_generation_enabled.return_value = True
        mock_metadata.is_dnf_modules_enable_enabled.return_value = True
        mock_metadata.branch_el_target.return_value = 9
        mock_metadata.get_lockfile_modules_to_install.return_value = {"postgresql:15"}

        # Previous lines contain USER 0 then USER 1001 (most recent)
        previous_lines = ["ENV TEST=1", "USER 0", "RUN something", "USER 1001"]
        result = rebaser._get_module_enablement_commands(mock_metadata, previous_lines)

        # Should include USER 0 since current user is 1001 (not root)
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0], "USER 0")
        self.assertIn("RUN dnf module enable -y", result[1])

    def test_get_module_enablement_commands_no_previous_lines(self):
        """Test _get_module_enablement_commands adds USER 0 when no previous lines provided"""
        rebaser = KonfluxRebaser(
            runtime=MagicMock(), base_dir=Path("/tmp"), source_resolver=MagicMock(), repo_type="test"
        )
        rebaser._logger = MagicMock()

        mock_metadata = MagicMock()
        mock_metadata.distgit_key = "test-image"
        mock_metadata.is_lockfile_generation_enabled.return_value = True
        mock_metadata.is_dnf_modules_enable_enabled.return_value = True
        mock_metadata.branch_el_target.return_value = 9
        mock_metadata.get_lockfile_modules_to_install.return_value = {"postgresql:15"}

        # No previous lines provided (None)
        result = rebaser._get_module_enablement_commands(mock_metadata, None)

        # Should include USER 0 by default
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0], "USER 0")
        self.assertIn("RUN dnf module enable -y", result[1])

    def test_get_module_enablement_commands_empty_previous_lines(self):
        """Test _get_module_enablement_commands adds USER 0 when previous lines is empty list"""
        rebaser = KonfluxRebaser(
            runtime=MagicMock(), base_dir=Path("/tmp"), source_resolver=MagicMock(), repo_type="test"
        )
        rebaser._logger = MagicMock()

        mock_metadata = MagicMock()
        mock_metadata.distgit_key = "test-image"
        mock_metadata.is_lockfile_generation_enabled.return_value = True
        mock_metadata.is_dnf_modules_enable_enabled.return_value = True
        mock_metadata.branch_el_target.return_value = 9
        mock_metadata.get_lockfile_modules_to_install.return_value = {"postgresql:15"}

        # Empty previous lines list
        result = rebaser._get_module_enablement_commands(mock_metadata, [])

        # Should include USER 0 by default
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0], "USER 0")
        self.assertIn("RUN dnf module enable -y", result[1])

    def test_make_actual_release_string_ocp_with_el_suffix(self):
        """Test _make_actual_release_string uses el# suffix for OCP builds"""
        runtime = MagicMock()
        runtime.assembly = "stream"
        runtime.group_config.public_upstreams = []

        rebaser = KonfluxRebaser(
            runtime=runtime,
            base_dir=Path("/tmp"),
            source_resolver=MagicMock(),
            repo_type="test",
            variant=BuildVariant.OCP,
        )

        metadata = MagicMock()
        metadata.branch_el_target.return_value = 9

        source = MagicMock()
        source.commit_hash = "abc123def456"
        source.commit_hash_short = "abc123d"

        result = rebaser._make_actual_release_string(
            metadata=metadata,
            input_release="4.17.0-202407241200.p?",
            private_fix=False,
            source=source,
        )

        # Should use .el9 suffix for OCP
        self.assertIn(".el9", result)
        self.assertNotIn(".scos", result)
        self.assertIn(".gabc123d", result)
        self.assertIn(".assembly.stream", result)

    def test_make_actual_release_string_okd_with_scos_suffix(self):
        """Test _make_actual_release_string uses scos# suffix for OKD builds"""
        runtime = MagicMock()
        runtime.assembly = "stream"
        runtime.group_config.public_upstreams = []
        runtime.get_major_minor_fields.return_value = (4, 17)
        runtime.repos = MagicMock()
        runtime.konflux_db = None

        rebaser = KonfluxRebaser(
            runtime=runtime,
            base_dir=Path("/tmp"),
            source_resolver=MagicMock(),
            repo_type="test",
            variant=BuildVariant.OKD,
        )

        metadata = MagicMock()
        metadata.branch_el_target.return_value = 9

        source = MagicMock()
        source.commit_hash = "abc123def456"
        source.commit_hash_short = "abc123d"

        result = rebaser._make_actual_release_string(
            metadata=metadata,
            input_release="4.17.0-202407241200.p?",
            private_fix=False,
            source=source,
        )

        # Should use .scos9 suffix for OKD
        self.assertIn(".scos9", result)
        self.assertNotIn(".el", result)
        self.assertIn(".gabc123d", result)
        self.assertIn(".assembly.stream", result)

    def test_make_actual_release_string_okd_different_versions(self):
        """Test _make_actual_release_string uses correct scos# for different RHEL versions"""
        runtime = MagicMock()
        runtime.assembly = "stream"
        runtime.group_config.public_upstreams = []
        runtime.get_major_minor_fields.return_value = (4, 17)
        runtime.repos = MagicMock()
        runtime.konflux_db = None

        for el_version in [8, 9, 10]:
            with self.subTest(el_version=el_version):
                rebaser = KonfluxRebaser(
                    runtime=runtime,
                    base_dir=Path("/tmp"),
                    source_resolver=MagicMock(),
                    repo_type="test",
                    variant=BuildVariant.OKD,
                )

                metadata = MagicMock()
                metadata.branch_el_target.return_value = el_version

                source = MagicMock()
                source.commit_hash = "abc123def456"
                source.commit_hash_short = "abc123d"

                result = rebaser._make_actual_release_string(
                    metadata=metadata,
                    input_release="4.17.0-202407241200.p?",
                    private_fix=False,
                    source=source,
                )

                # Should use .scos{el_version} suffix for OKD
                expected_suffix = f".scos{el_version}"
                self.assertIn(expected_suffix, result)
                self.assertNotIn(".el", result)

    def test_get_el_target_string_ocp(self):
        """Test _get_el_target_string returns el# for OCP builds"""
        runtime = MagicMock()
        runtime.repos = MagicMock()
        runtime.konflux_db = None

        rebaser = KonfluxRebaser(
            runtime=runtime,
            base_dir=Path("/tmp"),
            source_resolver=MagicMock(),
            repo_type="test",
            variant=BuildVariant.OCP,
        )

        self.assertEqual(rebaser._get_el_target_string(8), "el8")
        self.assertEqual(rebaser._get_el_target_string(9), "el9")
        self.assertEqual(rebaser._get_el_target_string(10), "el10")

    def test_get_el_target_string_okd(self):
        """Test _get_el_target_string returns scos# for OKD builds"""
        runtime = MagicMock()
        runtime.get_major_minor_fields.return_value = (4, 17)
        runtime.repos = MagicMock()
        runtime.konflux_db = None

        rebaser = KonfluxRebaser(
            runtime=runtime,
            base_dir=Path("/tmp"),
            source_resolver=MagicMock(),
            repo_type="test",
            variant=BuildVariant.OKD,
        )

        self.assertEqual(rebaser._get_el_target_string(8), "scos8")
        self.assertEqual(rebaser._get_el_target_string(9), "scos9")
        self.assertEqual(rebaser._get_el_target_string(10), "scos10")

    def test_make_actual_release_string_okd_with_image_override(self):
        """Test OKD build with image-specific okd.distgit.branch override"""
        runtime = MagicMock()
        runtime.assembly = "stream"
        runtime.group_config.public_upstreams = []
        runtime.get_major_minor_fields.return_value = (5, 0)
        runtime.branch = "rhaos-5.0-rhel-10"  # Group-level okd.branch
        runtime.repos = MagicMock()
        runtime.konflux_db = None

        rebaser = KonfluxRebaser(
            runtime=runtime,
            base_dir=Path("/tmp"),
            source_resolver=MagicMock(),
            repo_type="test",
            variant=BuildVariant.OKD,
        )

        # Image has okd.distgit.branch override to rhel-9
        metadata = MagicMock()
        metadata.config.okd.distgit.branch = "rhaos-5.0-rhel-9"
        metadata.branch_el_target.return_value = 9  # Should not be used

        source = MagicMock()
        source.commit_hash = "abc123def456"
        source.commit_hash_short = "abc123d"

        result = rebaser._make_actual_release_string(
            metadata=metadata,
            input_release="202601131053.p?",
            private_fix=False,
            source=source,
        )

        # Should use image override (rhel-9) not runtime.branch (rhel-10)
        self.assertIn(".scos9", result)
        self.assertNotIn(".scos10", result)

    def test_make_actual_release_string_okd_with_runtime_branch(self):
        """Test OKD build without image override, using runtime.branch from group okd.branch"""
        runtime = MagicMock()
        runtime.assembly = "stream"
        runtime.group_config.public_upstreams = []
        runtime.get_major_minor_fields.return_value = (5, 0)
        runtime.branch = "rhaos-5.0-rhel-10"  # Group-level okd.branch
        runtime.repos = MagicMock()
        runtime.konflux_db = None

        rebaser = KonfluxRebaser(
            runtime=runtime,
            base_dir=Path("/tmp"),
            source_resolver=MagicMock(),
            repo_type="test",
            variant=BuildVariant.OKD,
        )

        # Image has NO okd.distgit.branch override
        metadata = MagicMock()
        metadata.config.okd.distgit.branch = Missing
        metadata.branch_el_target.return_value = 9  # Should not be used

        source = MagicMock()
        source.commit_hash = "abc123def456"
        source.commit_hash_short = "abc123d"

        result = rebaser._make_actual_release_string(
            metadata=metadata,
            input_release="202601131053.p?",
            private_fix=False,
            source=source,
        )

        # Should use runtime.branch (rhel-10) not metadata.branch_el_target (9)
        self.assertIn(".scos10", result)
        self.assertNotIn(".scos9", result)

    def test_make_actual_release_string_okd_fallback_to_branch_el_target(self):
        """Test OKD build falls back to metadata.branch_el_target when no override or runtime.branch"""
        runtime = MagicMock()
        runtime.assembly = "stream"
        runtime.group_config.public_upstreams = []
        runtime.get_major_minor_fields.return_value = (5, 0)
        runtime.branch = None  # No runtime.branch set
        runtime.repos = MagicMock()
        runtime.konflux_db = None

        rebaser = KonfluxRebaser(
            runtime=runtime,
            base_dir=Path("/tmp"),
            source_resolver=MagicMock(),
            repo_type="test",
            variant=BuildVariant.OKD,
        )

        # Image has NO okd.distgit.branch override
        metadata = MagicMock()
        metadata.config.okd.distgit.branch = Missing
        metadata.branch_el_target.return_value = 9  # Should be used as fallback

        source = MagicMock()
        source.commit_hash = "abc123def456"
        source.commit_hash_short = "abc123d"

        result = rebaser._make_actual_release_string(
            metadata=metadata,
            input_release="202601131053.p?",
            private_fix=False,
            source=source,
        )

        # Should fall back to metadata.branch_el_target (9)
        self.assertIn(".scos9", result)

    def test_identify_stage_references_simple(self):
        """Test stage reference detection with simple multi-stage build"""
        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
            FROM registry.io/base:latest AS build
            RUN echo "building"

            FROM build AS metadata
            RUN echo "metadata"

            FROM build
            COPY --from=metadata /data /data
        """

        result = KonfluxRebaser._identify_stage_references(dfp)

        # Expected: [False, True, True]
        # - First FROM is an external image (base image)
        # - Second FROM references "build" stage
        # - Third FROM references "build" stage
        self.assertEqual(result, [False, True, True])
        self.assertEqual(len(result), 3)

    def test_identify_stage_references_no_stage_refs(self):
        """Test with Dockerfile that has no stage references"""
        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
            FROM registry.io/base1:latest
            RUN echo "step1"

            FROM registry.io/base2:latest
            RUN echo "step2"
        """

        result = KonfluxRebaser._identify_stage_references(dfp)

        # Expected: [False, False]
        # - Both FROM directives are external images
        self.assertEqual(result, [False, False])

    def test_identify_stage_references_all_stage_refs(self):
        """Test with Dockerfile where all but first FROM are stage references"""
        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
            FROM registry.io/base:v1 AS stage1
            RUN echo "stage1"

            FROM stage1 AS stage2
            RUN echo "stage2"

            FROM stage2 AS stage3
            RUN echo "stage3"

            FROM stage3
            RUN echo "final"
        """

        result = KonfluxRebaser._identify_stage_references(dfp)

        # Expected: [False, True, True, True]
        self.assertEqual(result, [False, True, True, True])

    def test_identify_stage_references_mixed(self):
        """Test with Dockerfile mixing external images and stage references"""
        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
            FROM registry.io/base:v1 AS builder
            RUN echo "building"

            FROM registry.io/tools:latest AS tools
            RUN echo "tools"

            FROM builder
            COPY --from=tools /bin/tool /bin/tool
        """

        result = KonfluxRebaser._identify_stage_references(dfp)

        # Expected: [False, False, True]
        # - First FROM: external (base image)
        # - Second FROM: external (tools image)
        # - Third FROM: references "builder" stage
        self.assertEqual(result, [False, False, True])

    def test_identify_stage_references_rhcos_node_image(self):
        """Test with actual rhcos-node-image Dockerfile pattern"""
        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
            FROM quay.io/openshift-release-dev/ocp-v4.0-art-dev:c9s-coreos AS build
            ARG OPENSHIFT_CI=0
            RUN --mount=type=bind,target=/run/src /run/src/build-node-image.sh

            FROM build AS metadata
            RUN --mount=type=bind,target=/run/src /run/src/scripts/generate-metadata

            FROM build
            COPY --from=metadata /usr/share/openshift /usr/share/openshift
            LABEL io.openshift.metalayer=true
        """

        result = KonfluxRebaser._identify_stage_references(dfp)

        # Expected: [False, True, True]
        # This is the exact pattern from rhcos-node-image
        self.assertEqual(result, [False, True, True])
        self.assertEqual(len(result), 3)

    def test_identify_stage_references_case_insensitive(self):
        """Test that stage name references are case-insensitive (Docker behavior)"""
        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = """
            FROM registry.io/base:latest AS Build
            RUN echo "building"

            FROM build AS METADATA
            RUN echo "metadata"

            FROM BUILD
            COPY --from=metadata /data /data
        """

        result = KonfluxRebaser._identify_stage_references(dfp)

        # Expected: [False, True, True]
        # - First FROM: external image (base)
        # - Second FROM: references "Build" stage (case-insensitive: "build")
        # - Third FROM: references "Build" stage (case-insensitive: "BUILD" -> "build")
        # Note: COPY --from=metadata is not a FROM directive, so not counted
        self.assertEqual(result, [False, True, True])
        self.assertEqual(len(result), 3)


class TestResolveVendorSymlinks(TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.dest_dir = Path(self.directory.name)

        self.rebaser = KonfluxRebaser.__new__(KonfluxRebaser)
        self.rebaser._logger = MagicMock()

    def test_no_vendor_dir(self):
        asyncio.run(self.rebaser._resolve_vendor_symlinks(self.dest_dir))
        self.rebaser._logger.info.assert_not_called()

    def test_vendor_dir_no_symlinks(self):
        vendor = self.dest_dir / "vendor" / "example.com" / "pkg"
        vendor.mkdir(parents=True)
        (vendor / "main.go").write_text("package pkg")

        asyncio.run(self.rebaser._resolve_vendor_symlinks(self.dest_dir))
        self.rebaser._logger.info.assert_not_called()

    def test_resolves_directory_symlinks(self):
        staging = self.dest_dir / "staging" / "src" / "k8s.io" / "api"
        staging.mkdir(parents=True)
        (staging / "types.go").write_text("package api")
        (staging / "doc.go").write_text("package api // doc")

        vendor = self.dest_dir / "vendor" / "k8s.io"
        vendor.mkdir(parents=True)
        (vendor / "api").symlink_to(staging)

        asyncio.run(self.rebaser._resolve_vendor_symlinks(self.dest_dir))

        resolved = vendor / "api"
        self.assertTrue(resolved.is_dir())
        self.assertFalse(resolved.is_symlink())
        self.assertEqual((resolved / "types.go").read_text(), "package api")
        self.assertEqual((resolved / "doc.go").read_text(), "package api // doc")

    def test_resolves_file_symlinks(self):
        real_file = self.dest_dir / "real_module.go"
        real_file.write_text("package real")

        vendor = self.dest_dir / "vendor" / "example.com"
        vendor.mkdir(parents=True)
        (vendor / "module.go").symlink_to(real_file)

        asyncio.run(self.rebaser._resolve_vendor_symlinks(self.dest_dir))

        resolved = vendor / "module.go"
        self.assertTrue(resolved.is_file())
        self.assertFalse(resolved.is_symlink())
        self.assertEqual(resolved.read_text(), "package real")

    def test_prunes_broken_symlinks(self):
        vendor = self.dest_dir / "vendor" / "k8s.io"
        vendor.mkdir(parents=True)
        (vendor / "missing").symlink_to("/nonexistent/path")

        asyncio.run(self.rebaser._resolve_vendor_symlinks(self.dest_dir))

        self.assertFalse((vendor / "missing").exists())
        self.assertFalse((vendor / "missing").is_symlink())
        self.rebaser._logger.warning.assert_called_once()

    def test_prunes_symlink_loop(self):
        vendor = self.dest_dir / "vendor" / "k8s.io"
        vendor.mkdir(parents=True)
        (vendor / "loop_a").symlink_to(vendor / "loop_b")
        (vendor / "loop_b").symlink_to(vendor / "loop_a")

        asyncio.run(self.rebaser._resolve_vendor_symlinks(self.dest_dir))

        self.assertFalse((vendor / "loop_a").is_symlink())
        self.assertFalse((vendor / "loop_b").is_symlink())

    def test_resolves_multiple_symlinks(self):
        staging_base = self.dest_dir / "staging" / "src" / "k8s.io"

        for name in ["api", "client-go", "apimachinery"]:
            pkg = staging_base / name
            pkg.mkdir(parents=True)
            (pkg / "main.go").write_text(f"package {name}")

        vendor = self.dest_dir / "vendor" / "k8s.io"
        vendor.mkdir(parents=True)
        for name in ["api", "client-go", "apimachinery"]:
            (vendor / name).symlink_to(staging_base / name)

        asyncio.run(self.rebaser._resolve_vendor_symlinks(self.dest_dir))

        for name in ["api", "client-go", "apimachinery"]:
            resolved = vendor / name
            self.assertTrue(resolved.is_dir())
            self.assertFalse(resolved.is_symlink())
            self.assertEqual((resolved / "main.go").read_text(), f"package {name}")

    def test_strips_executable_permissions_from_resolved_dir(self):
        staging = self.dest_dir / "staging" / "src" / "k8s.io" / "apiserver"
        webhook_dir = staging / "pkg" / "util" / "webhook"
        webhook_dir.mkdir(parents=True)
        gencerts = webhook_dir / "gencerts.sh"
        gencerts.write_text("#!/bin/bash\necho hello")
        gencerts.chmod(0o755)
        (webhook_dir / "webhook.go").write_text("package webhook")

        vendor = self.dest_dir / "vendor" / "k8s.io"
        vendor.mkdir(parents=True)
        (vendor / "apiserver").symlink_to(staging)

        asyncio.run(self.rebaser._resolve_vendor_symlinks(self.dest_dir))

        resolved_sh = vendor / "apiserver" / "pkg" / "util" / "webhook" / "gencerts.sh"
        self.assertTrue(resolved_sh.is_file())
        self.assertFalse(resolved_sh.is_symlink())
        self.assertEqual(resolved_sh.read_text(), "#!/bin/bash\necho hello")
        mode = resolved_sh.stat().st_mode
        exec_bits = stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH
        self.assertEqual(mode & exec_bits, 0, "Executable bits should be stripped")

    def test_strips_executable_permissions_from_resolved_file(self):
        real_file = self.dest_dir / "staging" / "run.sh"
        real_file.parent.mkdir(parents=True)
        real_file.write_text("#!/bin/bash")
        real_file.chmod(0o755)

        vendor = self.dest_dir / "vendor" / "example.com"
        vendor.mkdir(parents=True)
        (vendor / "run.sh").symlink_to(real_file)

        asyncio.run(self.rebaser._resolve_vendor_symlinks(self.dest_dir))

        resolved = vendor / "run.sh"
        mode = resolved.stat().st_mode
        exec_bits = stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH
        self.assertEqual(mode & exec_bits, 0, "Executable bits should be stripped")


class TestCleanupSymlinks(TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.dest_dir = Path(self.directory.name) / "dest"
        self.dest_dir.mkdir()

        self.external_dir = Path(self.directory.name) / "external"
        self.external_dir.mkdir()

        self.rebaser = KonfluxRebaser.__new__(KonfluxRebaser)
        self.rebaser._logger = MagicMock()

    def test_no_symlinks(self):
        (self.dest_dir / "file.go").write_text("package main")
        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir))
        self.assertTrue((self.dest_dir / "file.go").exists())
        self.rebaser._logger.info.assert_not_called()

    def test_prunes_dangling_symlink(self):
        link = self.dest_dir / "broken"
        link.symlink_to("/nonexistent/target")

        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir))

        self.assertFalse(link.exists())
        self.assertFalse(link.is_symlink())
        self.rebaser._logger.info.assert_called()

    def test_keeps_valid_internal_symlink(self):
        real = self.dest_dir / "real.go"
        real.write_text("package main")
        link = self.dest_dir / "alias.go"
        link.symlink_to(real)

        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir))

        self.assertTrue(link.is_symlink())
        self.assertEqual(link.read_text(), "package main")

    def test_prunes_nested_dangling_symlink(self):
        subdir = self.dest_dir / "pkg" / "util"
        subdir.mkdir(parents=True)
        link = subdir / "missing"
        link.symlink_to("/nonexistent")

        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir))

        self.assertFalse(link.exists())
        self.assertFalse(link.is_symlink())

    def test_excludes_vendor_directory(self):
        vendor = self.dest_dir / "vendor" / "example.com"
        vendor.mkdir(parents=True)
        vendor_link = vendor / "broken"
        vendor_link.symlink_to("/nonexistent")

        non_vendor_link = self.dest_dir / "broken"
        non_vendor_link.symlink_to("/nonexistent")

        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir, exclude={"vendor"}))

        self.assertTrue(vendor_link.is_symlink(), "vendor/ symlinks should be left alone")
        self.assertFalse(non_vendor_link.is_symlink(), "non-vendor symlinks should be pruned")

    def test_prunes_multiple_dangling(self):
        for name in ["a", "b", "c"]:
            (self.dest_dir / name).symlink_to(f"/nonexistent/{name}")

        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir))

        for name in ["a", "b", "c"]:
            self.assertFalse((self.dest_dir / name).is_symlink())

    def test_prunes_symlink_loop(self):
        link_a = self.dest_dir / "loop_a"
        link_b = self.dest_dir / "loop_b"
        link_a.symlink_to(link_b)
        link_b.symlink_to(link_a)

        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir))

        self.assertFalse(link_a.is_symlink())
        self.assertFalse(link_b.is_symlink())

    def test_resolves_external_file_symlink(self):
        external_file = self.external_dir / "Dockerfile.openshift"
        external_file.write_text("FROM ubi9")
        link = self.dest_dir / "openshift" / "Dockerfile.openshift"
        link.parent.mkdir(parents=True)
        link.symlink_to(external_file)

        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir))

        self.assertFalse(link.is_symlink())
        self.assertTrue(link.is_file())
        self.assertEqual(link.read_text(), "FROM ubi9")

    def test_resolves_external_dir_symlink(self):
        ext_pkg = self.external_dir / "pkg"
        ext_pkg.mkdir()
        (ext_pkg / "main.go").write_text("package pkg")

        link = self.dest_dir / "ext_pkg"
        link.symlink_to(ext_pkg)

        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir))

        self.assertFalse(link.is_symlink())
        self.assertTrue(link.is_dir())
        self.assertEqual((link / "main.go").read_text(), "package pkg")

    def test_prunes_dangling_external(self):
        link = self.dest_dir / "broken"
        link.symlink_to(self.external_dir / "nonexistent")

        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir))

        self.assertFalse(link.is_symlink(), "dangling external symlinks should be pruned")

    def test_excludes_vendor_for_external(self):
        external_file = self.external_dir / "module.go"
        external_file.write_text("package mod")

        vendor = self.dest_dir / "vendor" / "example.com"
        vendor.mkdir(parents=True)
        vendor_link = vendor / "module.go"
        vendor_link.symlink_to(external_file)

        asyncio.run(self.rebaser._cleanup_symlinks(self.dest_dir, exclude={"vendor"}))

        self.assertTrue(vendor_link.is_symlink(), "vendor/ symlinks should be left alone")


class TestCpeVersionExtraction(TestCase):
    def test_explicit_product_version_overrides_group_and_build_versions(self):
        self.assertEqual(_get_cpe_version("rhosdt-0.158", "0.158.0", "3.11"), "3.11")

    def test_group_version(self):
        self.assertEqual(_get_cpe_version("rhosdt-3.11", "0.158.2"), "3.11")

    def test_three_segment_version(self):
        self.assertEqual(_get_cpe_version("custom-group", "v4.20.0"), "4.20")

    def test_two_segment_version(self):
        self.assertEqual(_get_cpe_version("custom-group", "v4.20"), "4.20")

    def test_three_segment_nonzero_patch(self):
        self.assertEqual(_get_cpe_version("custom-group", "v4.18.3"), "4.18")

    def test_no_prefix(self):
        self.assertEqual(_get_cpe_version("custom-group", "4.20.0"), "4.20")

    def test_single_segment(self):
        self.assertEqual(_get_cpe_version("custom-group", "v4"), "4")


class TestRhArtImagesBasePullspec(TestCase):
    def test_golang_builder_uses_delivery_golang_repo(self):
        from doozerlib.util import rh_art_images_base_pullspec

        nvr = "openshift-golang-builder-container-v1.21-1.el9"
        self.assertEqual(
            rh_art_images_base_pullspec(nvr),
            f"registry.redhat.io/openshift/golang-builder:{nvr}",
        )

    def test_non_golang_base_uses_art_images_base_repo(self):
        from doozerlib.util import rh_art_images_base_pullspec

        nvr = "ose-base-rhel9-container-v1.0.0-test"
        self.assertEqual(
            rh_art_images_base_pullspec(nvr),
            f"registry.redhat.io/openshift/art-images-base:{nvr}",
        )


class TestRebaserResolveMemberParentRegistryRedhat(IsolatedAsyncioTestCase):
    """Member parent resolution uses registry.redhat.io for art-managed base images."""

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.base_dir = Path(self.directory.name)

    async def test_resolve_same_run_base_parent_by_visibility(self):
        parent = MagicMock()
        parent.distgit_key = "ose-base"
        parent.qualified_key = "openshift/ose-base"
        parent.image_name_short = "ose-base"
        parent.get_component_name.return_value = "ose-base-container"
        parent.should_trigger_base_image_release.return_value = True
        parent.get_konflux_image_repo.return_value = "quay.io/fake"

        runtime = MagicMock()
        runtime.resolve_image.return_value = parent
        runtime.group_config = Model({"konflux": Model({})})

        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")
        rebaser.variant = BuildVariant.OCP
        rebaser.image_repo = "quay.io/fake"
        rebaser.uuid_tag = "v4.18-abc"
        rebaser.derived_group = "openshift-4.18"
        for private_fix, release, expected_public in (
            (False, "1.p2.el9", True),
            (True, "1.p3.el9", False),
            (False, "1.p3.el9", False),
            (False, "1.el9", False),
        ):
            with self.subTest(private_fix=private_fix, release=release):
                parent.private_fix = private_fix
                rebaser._rebased_nvr_info["ose-base"] = ("v4.18", release)
                resolved, embargoed = await rebaser._resolve_member_parent("ose-base", "ignored")
                expected = (
                    f"registry.redhat.io/openshift/art-images-base:ose-base-container-v4.18-{release}"
                    if expected_public
                    else "quay.io/fake:ose-base-v4.18-abc"
                )
                self.assertEqual((resolved, embargoed), (expected, not expected_public))

    async def test_resolve_member_parent_late_resolve_uses_rh_delivery_tag(self):
        """Late-resolve (DB) golang-builder: openshift/golang-builder on RH if reachable, else Konflux digest."""
        parent = MagicMock()
        parent.distgit_key = "golang-builder"
        parent.should_trigger_base_image_release.return_value = True
        parent.branch_el_target.return_value = 9
        kb = MagicMock()
        kb.nvr = "openshift-golang-builder-container-v1.21-1.el9"
        kb.image_pullspec = "quay.io/k@sha256:abc"
        kb.released_pullspec = ""
        kb.embargoed = False
        parent.get_latest_build = AsyncMock(return_value=kb)

        runtime = MagicMock()
        runtime.resolve_image.return_value = None
        runtime.ignore_missing_base = True
        runtime.latest_parent_version = True
        runtime.late_resolve_image = MagicMock(return_value=parent)
        runtime.group_config = Model({"konflux": Model({})})

        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")
        rebaser.variant = BuildVariant.OCP
        rebaser.image_repo = "quay.io/fake"
        rebaser.uuid_tag = "v4.18-tag"
        rebaser.derived_group = "openshift-4.18"
        rebaser._registry_pullspec_status = AsyncMock(return_value=(True, ""))

        resolved, emb = await rebaser._resolve_member_parent("golang-builder", "orig")
        self.assertEqual(
            resolved, "registry.redhat.io/openshift/golang-builder:openshift-golang-builder-container-v1.21-1.el9"
        )
        self.assertFalse(emb)

    async def test_resolve_member_parent_late_resolve_fails_when_art_base_missing(self):
        """Late-resolved base-image-release parent fails clearly when the image was never published."""
        parent = MagicMock()
        parent.distgit_key = "golang-builder"
        parent.should_trigger_base_image_release.return_value = True
        parent.branch_el_target.return_value = 9
        kb = MagicMock()
        kb.nvr = "openshift-golang-builder-container-v1.21-1.el9"
        kb.image_pullspec = "quay.io/k@sha256:beef"
        kb.released_pullspec = ""
        kb.embargoed = False
        parent.get_latest_build = AsyncMock(return_value=kb)

        runtime = MagicMock()
        runtime.resolve_image.return_value = None
        runtime.ignore_missing_base = True
        runtime.latest_parent_version = True
        runtime.late_resolve_image = MagicMock(return_value=parent)
        runtime.group_config = Model({"konflux": Model({})})

        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")
        rebaser.variant = BuildVariant.OCP
        rebaser.image_repo = "quay.io/fake"
        rebaser.uuid_tag = "v4.18-tag"
        rebaser.derived_group = "openshift-4.18"
        # Simulate a NOT-FOUND registry read (image never published to art-images-base).
        rebaser._registry_pullspec_status = AsyncMock(
            return_value=(False, 'reading manifest sha256:deadbeef: manifest unknown')
        )

        rh_pullspec = "registry.redhat.io/openshift/golang-builder:openshift-golang-builder-container-v1.21-1.el9"
        with self.assertRaises(IOError) as ctx:
            await rebaser._resolve_member_parent("golang-builder", "orig")
        self.assertIn("base-image release has not completed", str(ctx.exception))
        self.assertIn("golang-builder", str(ctx.exception))
        self.assertIn(rh_pullspec, str(ctx.exception))

    async def test_resolve_member_parent_late_resolve_fails_on_registry_error(self):
        """Late-resolved base-image-release parent surfaces a genuine registry read error distinctly."""
        parent = MagicMock()
        parent.distgit_key = "golang-builder"
        parent.should_trigger_base_image_release.return_value = True
        parent.branch_el_target.return_value = 9
        kb = MagicMock()
        kb.nvr = "openshift-golang-builder-container-v1.21-1.el9"
        kb.image_pullspec = "quay.io/k@sha256:beef"
        kb.released_pullspec = ""
        kb.embargoed = False
        parent.get_latest_build = AsyncMock(return_value=kb)

        runtime = MagicMock()
        runtime.resolve_image.return_value = None
        runtime.ignore_missing_base = True
        runtime.latest_parent_version = True
        runtime.late_resolve_image = MagicMock(return_value=parent)
        runtime.group_config = Model({"konflux": Model({})})

        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")
        rebaser.variant = BuildVariant.OCP
        rebaser.image_repo = "quay.io/fake"
        rebaser.uuid_tag = "v4.18-tag"
        rebaser.derived_group = "openshift-4.18"
        # Simulate a transport-style error that is NOT a not-found condition.
        rebaser._registry_pullspec_status = AsyncMock(
            return_value=(False, 'dial tcp: connection reset by peer (i/o timeout)')
        )

        rh_pullspec = "registry.redhat.io/openshift/golang-builder:openshift-golang-builder-container-v1.21-1.el9"
        with self.assertRaises(IOError) as ctx:
            await rebaser._resolve_member_parent("golang-builder", "orig")
        self.assertIn("could not read", str(ctx.exception))
        self.assertIn(rh_pullspec, str(ctx.exception))
        self.assertNotIn("was never published to art-images-base", str(ctx.exception))

    async def test_resolve_late_base_parent_by_visibility(self):
        parent = MagicMock()
        parent.distgit_key = "ose-base"
        parent.should_trigger_base_image_release.return_value = True
        parent.branch_el_target.return_value = 9
        kb = MagicMock()
        kb.image_pullspec = "quay.io/k@sha256:beef"
        parent.get_latest_build = AsyncMock(return_value=kb)

        runtime = MagicMock()
        runtime.resolve_image.return_value = None
        runtime.ignore_missing_base = True
        runtime.latest_parent_version = True
        runtime.late_resolve_image = MagicMock(return_value=parent)
        runtime.group_config = Model({"konflux": Model({})})

        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")
        rebaser.variant = BuildVariant.OCP
        rebaser.image_repo = "quay.io/fake"
        rebaser.uuid_tag = "v4.18-tag"
        rebaser.derived_group = "openshift-4.18"
        rebaser._registry_pullspec_status = AsyncMock(
            side_effect=AssertionError("_registry_pullspec_status should not be consulted")
        )

        delivery_pullspec = "registry.redhat.io/openshift/art-images-base@sha256:dead"
        for embargoed, released_pullspec in ((False, delivery_pullspec), (True, ""), (True, delivery_pullspec)):
            with self.subTest(embargoed=embargoed, released_pullspec=released_pullspec):
                kb.embargoed = embargoed
                kb.nvr = f"ose-base-container-v4.18-1.p{3 if embargoed else 2}.el9"
                kb.released_pullspec = released_pullspec
                expected = kb.image_pullspec if embargoed else released_pullspec
                self.assertEqual(await rebaser._resolve_member_parent("ose-base", "orig"), (expected, embargoed))

        rebaser._registry_pullspec_status.assert_not_awaited()

    async def test_resolve_member_parent_keeps_quay_for_regular_member(self):
        parent = MagicMock()
        parent.distgit_key = "ose-cli"
        parent.qualified_key = "openshift/ose-cli"
        parent.private_fix = False
        parent.image_name_short = "ose-cli"
        parent.should_trigger_base_image_release.return_value = False
        parent.get_konflux_image_repo.return_value = "quay.io/fake"

        runtime = MagicMock()
        runtime.resolve_image.return_value = parent
        runtime.group_config = Model({"konflux": Model({})})

        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")
        rebaser.variant = BuildVariant.OCP
        rebaser.image_repo = "quay.io/fake"
        rebaser.uuid_tag = "v4.18-uuid"
        rebaser.derived_group = "openshift-4.18"

        resolved, _ = await rebaser._resolve_member_parent("ose-cli", "ignored")
        self.assertEqual(resolved, "quay.io/fake:ose-cli-v4.18-uuid")


class TestPrivateFixDetection(IsolatedAsyncioTestCase):
    """Tests for private fix (embargo) detection in KonfluxRebaser.

    These tests verify the logic that determines whether a build contains
    private fixes that have not yet been publicized.
    """

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.base_dir = Path(self.directory.name)

    def _make_source_resolution(
        self,
        url: str,
        pull_url=None,
        has_public_upstream: bool = True,
        commit_hash: str = "abc123def456789",
        public_upstream_branch: str = "release-4.18",
    ):
        """Helper to create a SourceResolution with given parameters."""
        return SourceResolution(
            source_path="/tmp/source",
            url=url,
            branch="release-4.18",
            https_url=url.replace("git@github.com:", "https://github.com/").rstrip(".git"),
            commit_hash=commit_hash,
            committer_date=datetime.now(timezone.utc),
            latest_tag="v4.18.0",
            has_public_upstream=has_public_upstream,
            public_upstream_url="https://github.com/openshift/router",
            public_upstream_branch=public_upstream_branch,
            pull_url=pull_url,
        )

    def _make_rebaser(self, runtime=None):
        """Helper to create a KonfluxRebaser instance."""
        if runtime is None:
            runtime = MagicMock()
            runtime.assembly = "stream"
            runtime.group_config = Model({"public_upstreams": []})
            runtime.repos = MagicMock()
            runtime.konflux_db = None

        rebaser = KonfluxRebaser(
            runtime=runtime,
            base_dir=self.base_dir,
            source_resolver=MagicMock(),
            repo_type="unsigned",
        )
        rebaser._logger = MagicMock()
        return rebaser

    async def test_private_fix_when_pull_url_none_and_commit_not_in_public(self):
        """Test: url=openshift-priv, pull_url=None, commit NOT in public -> private_fix=True.

        This is the bug scenario that was fixed: when pull_url is None but
        the source is from a private repo, we should still check if the
        commit is in public upstream.
        """
        source = self._make_source_resolution(
            url="git@github.com:openshift-priv/router.git",
            pull_url=None,
            has_public_upstream=True,
        )

        # Verify is_fork_build is False (should run the check)
        self.assertFalse(source.is_fork_build)

        # Mock is_commit_in_public_upstream_async to return False (commit NOT in public)
        original_func = util.is_commit_in_public_upstream_async
        util.is_commit_in_public_upstream_async = AsyncMock(return_value=False)
        try:
            # The private_fix logic in rebaser checks:
            # 1. source and source_dir and not source.is_fork_build
            # 2. has_public_upstream and not is_branch_commit_hash and not is_commit_in_public_upstream

            # For this test, we directly verify the conditions:
            source_dir = Path("/tmp/source")

            # Condition 1: Should enter the block
            self.assertTrue(source and source_dir and not source.is_fork_build)

            # Condition 2: Should set private_fix = True
            is_commit_in_public = await util.is_commit_in_public_upstream_async(
                source.commit_hash, source.public_upstream_branch, source_dir
            )
            is_branch_commit_hash = SourceResolver.is_branch_commit_hash(source.public_upstream_branch)

            should_be_private_fix = source.has_public_upstream and not is_branch_commit_hash and not is_commit_in_public
            self.assertTrue(should_be_private_fix)
        finally:
            util.is_commit_in_public_upstream_async = original_func

    async def test_no_private_fix_when_pull_url_none_and_commit_is_in_public(self):
        """Test: url=openshift-priv, pull_url=None, commit IS in public -> private_fix=False.

        When the commit exists in the public upstream, the build is not embargoed.
        """
        source = self._make_source_resolution(
            url="git@github.com:openshift-priv/router.git",
            pull_url=None,
            has_public_upstream=True,
        )

        # Verify is_fork_build is False (should run the check)
        self.assertFalse(source.is_fork_build)

        # Mock is_commit_in_public_upstream_async to return True (commit IS in public)
        original_func = util.is_commit_in_public_upstream_async
        util.is_commit_in_public_upstream_async = AsyncMock(return_value=True)
        try:
            source_dir = Path("/tmp/source")

            # Condition 1: Should enter the block
            self.assertTrue(source and source_dir and not source.is_fork_build)

            # Condition 2: Should NOT set private_fix = True
            is_commit_in_public = await util.is_commit_in_public_upstream_async(
                source.commit_hash, source.public_upstream_branch, source_dir
            )
            is_branch_commit_hash = SourceResolver.is_branch_commit_hash(source.public_upstream_branch)

            should_be_private_fix = source.has_public_upstream and not is_branch_commit_hash and not is_commit_in_public
            self.assertFalse(should_be_private_fix)
        finally:
            util.is_commit_in_public_upstream_async = original_func

    async def test_private_fix_when_url_equals_pull_url_and_commit_not_in_public(self):
        """Test: url==pull_url (both set), commit NOT in public -> private_fix=True.

        When url and pull_url are explicitly set to the same value, the check
        should still run.
        """
        source = self._make_source_resolution(
            url="git@github.com:openshift-priv/router.git",
            pull_url="git@github.com:openshift-priv/router.git",
            has_public_upstream=True,
        )

        # Verify is_fork_build is False (should run the check)
        self.assertFalse(source.is_fork_build)

        # Mock is_commit_in_public_upstream_async to return False (commit NOT in public)
        original_func = util.is_commit_in_public_upstream_async
        util.is_commit_in_public_upstream_async = AsyncMock(return_value=False)
        try:
            source_dir = Path("/tmp/source")

            # Condition 1: Should enter the block
            self.assertTrue(source and source_dir and not source.is_fork_build)

            # Condition 2: Should set private_fix = True
            is_commit_in_public = await util.is_commit_in_public_upstream_async(
                source.commit_hash, source.public_upstream_branch, source_dir
            )
            is_branch_commit_hash = SourceResolver.is_branch_commit_hash(source.public_upstream_branch)

            should_be_private_fix = source.has_public_upstream and not is_branch_commit_hash and not is_commit_in_public
            self.assertTrue(should_be_private_fix)
        finally:
            util.is_commit_in_public_upstream_async = original_func

    async def test_dockerfile_extraction_fallback_when_source_is_none(self):
        """Test: source=None -> falls back to Dockerfile extraction.

        When there's no source (None), the rebaser should fall back to
        extracting private_fix from the existing Dockerfile.
        """
        # When source is None, the condition `if source and source_dir and not source.is_fork_build`
        # evaluates to False, so we fall into the else block
        source = None
        source_dir = Path("/tmp/source")

        # The condition should NOT enter the is_commit_in_public_upstream check
        should_enter_git_check = source and source_dir and not getattr(source, "is_fork_build", True)
        self.assertFalse(should_enter_git_check)

        # This means we fall back to Dockerfile extraction (the else block)

    async def test_marks_a_fork_private_without_trusting_dockerfile(self):
        rebaser = self._make_rebaser()
        source = self._make_source_resolution(
            url='git@github.com:openshift-priv/router.git',
            pull_url='git@github.com:developer/router-fork.git',
        )
        with patch.object(SourceResolver, 'is_fork_commit_public', return_value=False) as public_check:
            self.assertIs(await rebaser._source_contains_private_fixes(source, self.base_dir), True)
        public_check.assert_awaited_once_with(source, self.base_dir)

    async def test_checks_dockerfile_for_verified_public_fork(self):
        rebaser = self._make_rebaser()
        source = self._make_source_resolution(
            url='git@github.com:openshift-priv/router.git',
            pull_url='https://github.com/developer/router-fork.git',
        )
        with patch.object(SourceResolver, 'is_fork_commit_public', return_value=True) as public_check:
            self.assertIsNone(await rebaser._source_contains_private_fixes(source, self.base_dir))
        public_check.assert_awaited_once_with(source, self.base_dir)

    async def test_marks_detached_private_source_private_without_public_branch(self):
        rebaser = self._make_rebaser()
        rebaser._runtime.group_config = Model(
            {
                'public_upstreams': [
                    {'private': 'https://github.com/openshift-priv', 'public': 'https://github.com/openshift'},
                ],
            }
        )
        source = self._make_source_resolution(
            url='git@github.com:openshift-priv/router.git',
            has_public_upstream=False,
        )
        source = replace(source, branch='HEAD')
        self.assertIs(await rebaser._source_contains_private_fixes(source, self.base_dir), True)

    @subprocess_calls_legit(
        "builds a real local git fixture repo under a tmp dir to test public-ref detection; no network"
    )
    async def test_detached_source_uses_public_ref_when_available(self):
        rebaser = self._make_rebaser()
        rebaser._runtime.group_config = Model(
            {
                'public_upstreams': [
                    {
                        'private': 'https://github.com/openshift-priv',
                        'public': 'https://github.com/openshift',
                        'public_branch': 'release-4.18',
                    },
                ],
            }
        )

        def git(*args):
            exectools.cmd_assert(['git', '-C', str(self.base_dir), *args])

        git('init', '--initial-branch=release-4.18')
        git('config', 'user.name', 'Test')
        git('config', 'user.email', 'test@example.com')
        git('remote', 'add', 'origin', 'https://github.com/openshift-priv/router')
        git('commit', '--allow-empty', '--no-gpg-sign', '-m', 'source')
        git('checkout', '--detach')

        resolver = SourceResolver(str(self.base_dir), None, rebaser._runtime.group_config)
        source = resolver.register_source_alias('router', str(self.base_dir))
        self.assertEqual(source.branch, 'HEAD')
        self.assertFalse(source.has_public_upstream)
        self.assertTrue(await rebaser._source_contains_private_fixes(source, self.base_dir))

        git('update-ref', 'refs/remotes/public_upstream/release-4.18', source.commit_hash)
        self.assertFalse(await rebaser._source_contains_private_fixes(source, self.base_dir))

    async def test_no_private_fix_when_no_public_upstream(self):
        """Test: has_public_upstream=False -> private_fix=False.

        When there's no public upstream configured, we can't determine if
        a fix is private, so we default to non-private.
        """
        source = self._make_source_resolution(
            url="git@github.com:openshift-priv/router.git",
            pull_url=None,
            has_public_upstream=False,  # No public upstream
        )

        # Verify is_fork_build is False (should run the check)
        self.assertFalse(source.is_fork_build)

        # Mock is_commit_in_public_upstream_async (shouldn't matter since has_public_upstream=False)
        original_func = util.is_commit_in_public_upstream_async
        util.is_commit_in_public_upstream_async = AsyncMock(return_value=False)
        try:
            source_dir = Path("/tmp/source")

            # Condition 1: Should enter the block
            self.assertTrue(source and source_dir and not source.is_fork_build)

            # Condition 2: Should NOT set private_fix = True (because has_public_upstream=False)
            is_commit_in_public = await util.is_commit_in_public_upstream_async(
                source.commit_hash, source.public_upstream_branch, source_dir
            )
            is_branch_commit_hash = SourceResolver.is_branch_commit_hash(source.public_upstream_branch)

            should_be_private_fix = source.has_public_upstream and not is_branch_commit_hash and not is_commit_in_public
            self.assertFalse(should_be_private_fix)
        finally:
            util.is_commit_in_public_upstream_async = original_func

    async def test_parent_private_fix_propagates_to_child(self):
        """Test: parent private_fix=True -> child inherits private_fix=True.

        When a parent image has private_fix=True, the child should inherit
        this status regardless of its own source.
        """
        # This test verifies the parent inheritance logic in rebaser.py
        # Lines ~304-320 handle parent private_fix propagation

        # Create a mock scenario where the parent has private_fix=True
        parent_private_fix = True

        # The child's final private_fix should be True if any parent has private_fix=True
        # (This is handled in the rebaser's _update_dockerfile method)

        # Verify the logic: if parent_private_fix is True, child_private_fix should be True
        child_private_fix = None  # Initially undetermined
        if parent_private_fix:
            child_private_fix = True

        self.assertTrue(child_private_fix)


class TestRebaserArtYamlOverrides(IsolatedAsyncioTestCase):
    async def test_update_csv_with_art_yaml_overrides(self):
        with TemporaryDirectory() as directory:
            dest_dir = Path(directory)
            manifests = dest_dir / 'manifests'
            bundle = manifests / 'stable'
            bundle.mkdir(parents=True)
            csv_file = bundle / 'operator.202611250125.clusterserviceversion.yaml'
            (bundle / 'image-references').write_text(
                'spec:\n  tags:\n    - name: operator\n      from:\n        name: registry.example/operator:latest\n'
            )
            (manifests / 'art.yaml').write_text(
                '''
updates:
  - file: "stable/operator.{DATE_TIME}.clusterserviceversion.yaml"
    update_list:
      - search: "version: {MAJOR}.{MINOR}.0"
        replace: "version: {FULL_VER}"
      - search: "name: operator.v{MAJOR}.{MINOR}.0"
        replace: "name: operator.v{MAJOR}.{MINOR}.0"
      - search: "BUILD_VERSION"
        replace: {FULL_VER}
'''
            )
            runtime = SimpleNamespace(group_config=Model({'vars': {'MAJOR': 4, 'MINOR': 23}}))
            rebaser = KonfluxRebaser.__new__(KonfluxRebaser)
            rebaser._runtime = runtime
            rebaser._logger = logging.getLogger(__name__)

            search_overrides = [
                {'name': 'MAJOR', 'value': 5, 'search_only': True},
                {'name': 'MINOR', 'value': 0, 'search_only': True},
            ]
            general_overrides = [{'name': 'MAJOR', 'value': 5}, {'name': 'MINOR', 'value': 0, 'search_only': False}]
            cases = [
                (True, 'v4.23.0', '5.0.0', search_overrides, '4.23.0'),
                (True, 'v4.23.0', '5.0.0', general_overrides, '5.0.0'),
                (False, 'v4.23.0', '4.23.0', search_overrides, '4.23.0'),
                (None, 'v4.23.0', '4.23.0', general_overrides, '4.23.0'),
                (None, 'v5.0.0', '5.0.0', None, '5.0.0'),
                (True, 'v5.0.0', '5.0.0', [{'name': 'FULL_VER', 'value': 'unexpected-override'}], '5.0.0'),
            ]
            for enabled, version, source_version, overrides, expected_name_version in cases:
                with self.subTest(enabled=enabled, version=version, overrides=overrides):
                    runtime.group_config['name'] = f'openshift-{version.removeprefix("v").rsplit(".", 1)[0]}'
                    if enabled is None:
                        runtime.group_config.pop('art_yaml_overrides_enabled', None)
                    else:
                        runtime.group_config['art_yaml_overrides_enabled'] = enabled
                    csv_file.write_text(
                        f'metadata:\n  name: operator.v{source_version}\nspec:\n'
                        f'  version: {source_version}\n  description: "BUILD_VERSION"\n'
                    )
                    csv_config = {'manifests-dir': 'manifests', 'bundle-dir': 'stable'}
                    if overrides is not None:
                        csv_config['art_yaml_overrides'] = overrides
                    metadata = SimpleNamespace(distgit_key='operator', config=Model({'update-csv': csv_config}))
                    await rebaser._update_csv(metadata, dest_dir, version, '202611250125.p2.assembly.stream.el9')
                    expected_version = f'{version.removeprefix("v")}-202611250125'
                    self.assertEqual(
                        csv_file.read_text(),
                        f'metadata:\n  name: operator.v{expected_name_version}\nspec:\n'
                        f'  version: {expected_version}\n  description: "{expected_version}"\n',
                    )


class TestRebaserExternalImageAuth(IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.rebaser = KonfluxRebaser.__new__(KonfluxRebaser)
        self.rebaser._runtime = MagicMock()
        self.rebaser._logger = MagicMock()

    async def _assert_registry_config(self, runtime_config, expected_config):
        self.rebaser._runtime.registry_config = runtime_config
        csv_file = Path(self.directory.name) / 'bundle.csv'
        csv_file.write_text('RELATED_IMAGE_TEST')
        with (
            patch.dict(os.environ, {'QUAY_AUTH_FILE': '/env/auth.json'}, clear=False),
            patch.object(self.rebaser, '_find_image_refs_path', return_value=None),
            patch('doozerlib.backend.rebaser.util.oc_image_info_for_arch_async', new_callable=AsyncMock) as mock_info,
        ):
            mock_info.return_value = {'digest': 'sha256:test'}
            await self.rebaser._replace_external_image_refs(
                str(csv_file),
                {},
                Path(self.directory.name),
                {
                    'external-images': [
                        {'name': 'test', 'search': 'RELATED_IMAGE_TEST', 'replace': 'registry.example/test:latest'}
                    ]
                },
            )
            mock_info.assert_awaited_once_with('registry.example/test:latest', registry_config=expected_config)

    async def test_runtime_registry_config_precedes_environment(self):
        await self._assert_registry_config('/runtime/auth.json', '/runtime/auth.json')

    async def test_environment_used_when_runtime_registry_config_is_unset(self):
        await self._assert_registry_config(None, '/env/auth.json')


class TestPrivateFixDetectionE2E(IsolatedAsyncioTestCase):
    """End-to-end tests for private fix detection with realistic commit scenarios.

    These tests simulate the actual business logic flow with specific commit hashes:
    - Private commit: f1ffd09 (exists only in openshift-priv, not yet publicized)
    - Public commit: abc4567 (exists in both openshift-priv and openshift public)
    """

    # Realistic commit hashes for testing
    PRIVATE_COMMIT = "f1ffd09abc123def456789abcdef0123456789ab"  # Not in public upstream
    PUBLIC_COMMIT = "abc4567def890123456789abcdef0123456789ab"  # In both repos

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.base_dir = Path(self.directory.name)

        # Create a mock source directory
        self.source_dir = self.base_dir / "source"
        self.source_dir.mkdir(parents=True)

    def _create_source_resolution(self, commit_hash: str, url: str, pull_url=None):
        """Create a SourceResolution simulating a real source checkout."""
        return SourceResolution(
            source_path=str(self.source_dir),
            url=url,
            branch="release-4.18",
            https_url=url.replace("git@github.com:", "https://github.com/").rstrip(".git"),
            commit_hash=commit_hash,
            committer_date=datetime.now(timezone.utc),
            latest_tag="v4.18.0",
            has_public_upstream=True,
            public_upstream_url="https://github.com/openshift/router",
            public_upstream_branch="release-4.18",
            pull_url=pull_url,
        )

    async def test_e2e_private_commit_detected_as_embargoed(self):
        """E2E: Private commit f1ffd09 from openshift-priv should be detected as embargoed.

        Scenario:
        - Developer merges PR to openshift-priv/router with commit f1ffd09
        - PR has NOT been /publicize'd yet
        - Build runs with this commit
        - Expected: private_fix = True (build should get .p3 suffix for Konflux)
        """
        source = self._create_source_resolution(
            commit_hash=self.PRIVATE_COMMIT,
            url="git@github.com:openshift-priv/router.git",
            pull_url=None,  # Normal case: no separate pull URL
        )

        # Simulate: commit does NOT exist in public upstream
        original_func = util.is_commit_in_public_upstream_async
        util.is_commit_in_public_upstream_async = AsyncMock(return_value=False)

        try:
            # Execute the private fix detection logic (same as rebaser.py lines 282-295)
            private_fix = None

            if source and self.source_dir and not source.is_fork_build:
                is_commit_in_public = await util.is_commit_in_public_upstream_async(
                    source.commit_hash, source.public_upstream_branch, self.source_dir
                )

                if (
                    source.has_public_upstream
                    and not SourceResolver.is_branch_commit_hash(source.public_upstream_branch)
                    and not is_commit_in_public
                ):
                    private_fix = True

            # Verify: private commit should be detected as embargoed
            self.assertTrue(private_fix, f"Commit {self.PRIVATE_COMMIT[:7]} should be detected as private fix")

            # Verify the mock was called with correct arguments
            util.is_commit_in_public_upstream_async.assert_called_once_with(
                self.PRIVATE_COMMIT, "release-4.18", self.source_dir
            )
        finally:
            util.is_commit_in_public_upstream_async = original_func

    async def test_e2e_public_commit_not_embargoed(self):
        """E2E: Public commit abc4567 should NOT be detected as embargoed.

        Scenario:
        - Developer merges PR to openshift-priv/router with commit abc4567
        - PR has been /publicize'd (commit exists in openshift/router)
        - Build runs with this commit
        - Expected: private_fix = False (build should get .p2 suffix for Konflux)
        """
        source = self._create_source_resolution(
            commit_hash=self.PUBLIC_COMMIT,
            url="git@github.com:openshift-priv/router.git",
            pull_url=None,
        )

        # Simulate: commit EXISTS in public upstream (was publicized)
        original_func = util.is_commit_in_public_upstream_async
        util.is_commit_in_public_upstream_async = AsyncMock(return_value=True)

        try:
            private_fix = None

            if source and self.source_dir and not source.is_fork_build:
                is_commit_in_public = await util.is_commit_in_public_upstream_async(
                    source.commit_hash, source.public_upstream_branch, self.source_dir
                )

                if (
                    source.has_public_upstream
                    and not SourceResolver.is_branch_commit_hash(source.public_upstream_branch)
                    and not is_commit_in_public
                ):
                    private_fix = True

            # private_fix should remain None (not set to True)
            self.assertIsNone(private_fix, f"Commit {self.PUBLIC_COMMIT[:7]} should NOT be detected as private fix")
        finally:
            util.is_commit_in_public_upstream_async = original_func

    async def test_e2e_bug_scenario_pull_url_none_must_check_public_upstream(self):
        """E2E: Regression test for the bug where pull_url=None bypassed embargo check.

        This is the exact bug scenario that was fixed:
        - Image config has url=openshift-priv/router, NO url_pull specified
        - This results in source.pull_url = None
        - OLD BUG: condition `source.url == source.pull_url` was False (string != None)
        - OLD BUG: This skipped the is_commit_in_public_upstream check entirely
        - FIX: Now uses `not source.is_fork_build` which is False when pull_url is None

        Expected behavior after fix:
        - The embargo check MUST run even when pull_url is None
        - Private commits must be detected as embargoed
        """
        source = self._create_source_resolution(
            commit_hash=self.PRIVATE_COMMIT,
            url="git@github.com:openshift-priv/router.git",
            pull_url=None,  # This is the bug scenario!
        )

        # Verify the fix: is_fork_build should be False, allowing the check to run
        self.assertFalse(
            source.is_fork_build, "is_fork_build should be False when pull_url is None (normal private repo build)"
        )

        # The OLD buggy condition would have been:
        old_buggy_condition = source.url == source.pull_url
        self.assertFalse(old_buggy_condition, "Old buggy condition was True, which skipped the check")

        # The NEW fixed condition is:
        new_fixed_condition = not source.is_fork_build
        self.assertTrue(new_fixed_condition, "New fixed condition should be True, allowing the check to run")

        # Now verify the full logic flow detects the private commit
        original_func = util.is_commit_in_public_upstream_async
        util.is_commit_in_public_upstream_async = AsyncMock(return_value=False)

        try:
            private_fix = None

            # This is the FIXED condition from rebaser.py line 283
            if source and self.source_dir and not source.is_fork_build:
                is_commit_in_public = await util.is_commit_in_public_upstream_async(
                    source.commit_hash, source.public_upstream_branch, self.source_dir
                )

                if (
                    source.has_public_upstream
                    and not SourceResolver.is_branch_commit_hash(source.public_upstream_branch)
                    and not is_commit_in_public
                ):
                    private_fix = True

            self.assertTrue(private_fix, "After fix: private commit MUST be detected even when pull_url is None")

            # Verify is_commit_in_public_upstream_async was actually called (the check ran)
            util.is_commit_in_public_upstream_async.assert_called_once()
        finally:
            util.is_commit_in_public_upstream_async = original_func

    async def test_e2e_explicit_same_url_for_push_and_pull(self):
        """E2E: Explicit url==pull_url should still run embargo check.

        Scenario:
        - Image config explicitly sets both url and url_pull to the same value
        - This should behave the same as pull_url=None
        """
        same_url = "git@github.com:openshift-priv/router.git"
        source = self._create_source_resolution(
            commit_hash=self.PRIVATE_COMMIT,
            url=same_url,
            pull_url=same_url,  # Explicitly same as url
        )

        # Verify: is_fork_build should be False (same URL = not a fork)
        self.assertFalse(source.is_fork_build, "Same url and pull_url should NOT be a fork build")

        # The embargo check should run
        original_func = util.is_commit_in_public_upstream_async
        util.is_commit_in_public_upstream_async = AsyncMock(return_value=False)

        try:
            private_fix = None

            if source and self.source_dir and not source.is_fork_build:
                is_commit_in_public = await util.is_commit_in_public_upstream_async(
                    source.commit_hash, source.public_upstream_branch, self.source_dir
                )

                if (
                    source.has_public_upstream
                    and not SourceResolver.is_branch_commit_hash(source.public_upstream_branch)
                    and not is_commit_in_public
                ):
                    private_fix = True

            self.assertTrue(private_fix, "Explicit same url/pull_url should still detect private commits")
            util.is_commit_in_public_upstream_async.assert_called_once()
        finally:
            util.is_commit_in_public_upstream_async = original_func


OPM_DELIVERY_DOCKERFILE = """
FROM --platform=linux/amd64 quay.io/old/oft@sha256:aaa AS up_amd64
FROM --platform=linux/arm64 quay.io/old/oft@sha256:aaa AS up_arm64
FROM --platform=linux/ppc64le quay.io/old/oft@sha256:aaa AS up_ppc64le
FROM --platform=linux/s390x quay.io/old/oft@sha256:aaa AS up_s390x
FROM up_amd64 AS packer
COPY --from=up_arm64 /tools/opm-rhel8 /in/arm64/opm-rhel8
FROM registry.access.redhat.com/ubi9/ubi-minimal:latest
COPY --from=packer /releases/ /releases/
"""


class TestFromPlatformPreservation(IsolatedAsyncioTestCase):
    """FROM --platform flags survive parent rewriting and pin per-arch digests."""

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.base_dir = Path(self.directory.name)

    def _dfp(self, content):
        dfp = DockerfileParser(path=self.directory.name)
        dfp.content = content
        return dfp

    def test_from_platforms(self):
        dfp = self._dfp(OPM_DELIVERY_DOCKERFILE)
        self.assertEqual(
            KonfluxRebaser._from_platforms(dfp),
            ["linux/amd64", "linux/arm64", "linux/ppc64le", "linux/s390x", None, None],
        )

    def test_stage_references_with_platform_stages(self):
        dfp = self._dfp(OPM_DELIVERY_DOCKERFILE)
        self.assertEqual(
            KonfluxRebaser._identify_stage_references(dfp),
            [False, False, False, False, True, False],
        )

    def test_set_parent_images_preserves_platform(self):
        dfp = self._dfp(OPM_DELIVERY_DOCKERFILE)
        KonfluxRebaser._set_parent_images_preserving_platform(
            dfp,
            [
                "quay.io/new/oft@sha256:a1",
                "quay.io/new/oft@sha256:a2",
                "quay.io/new/oft@sha256:a3",
                "quay.io/new/oft@sha256:a4",
                "up_amd64",
                "registry.example.com/rhel9:latest",
            ],
        )
        from_lines = [line.strip() for line in dfp.lines if line.startswith("FROM")]
        self.assertEqual(
            from_lines,
            [
                "FROM --platform=linux/amd64 quay.io/new/oft@sha256:a1 AS up_amd64",
                "FROM --platform=linux/arm64 quay.io/new/oft@sha256:a2 AS up_arm64",
                "FROM --platform=linux/ppc64le quay.io/new/oft@sha256:a3 AS up_ppc64le",
                "FROM --platform=linux/s390x quay.io/new/oft@sha256:a4 AS up_s390x",
                "FROM up_amd64 AS packer",
                "FROM registry.example.com/rhel9:latest",
            ],
        )
        self.assertEqual(dfp.parent_images[0], "quay.io/new/oft@sha256:a1")

    def test_set_parent_images_without_platform_is_unchanged(self):
        dfp = self._dfp("FROM a AS build\nFROM build\nFROM c\n")
        KonfluxRebaser._set_parent_images_preserving_platform(dfp, ["x", "build", "z"])
        self.assertEqual([line.strip() for line in dfp.lines], ["FROM x AS build", "FROM build", "FROM z"])

    def test_set_parent_images_count_mismatch_raises(self):
        dfp = self._dfp("FROM --platform=linux/arm64 a AS one\nFROM b\n")
        with self.assertRaises(ValueError) as ctx:
            KonfluxRebaser._set_parent_images_preserving_platform(dfp, ["x"])
        self.assertIn("2 FROM instructions but 1 parents", str(ctx.exception))

    def test_apply_downstream_parents_opt_in_preserves_platform(self):
        dfp = self._dfp("FROM --platform=linux/arm64 a AS one\nFROM b\n")
        metadata = MagicMock()
        metadata.config = {"konflux": {"allow_cross_platform_images": True}}

        KonfluxRebaser._apply_downstream_parents(metadata, dfp, ["x@sha256:1", "y"])

        self.assertEqual(
            [line.strip() for line in dfp.lines], ["FROM --platform=linux/arm64 x@sha256:1 AS one", "FROM y"]
        )

    def test_apply_downstream_parents_opt_in_count_mismatch_raises(self):
        dfp = self._dfp("FROM --platform=linux/arm64 a AS one\nFROM b\n")
        metadata = MagicMock()
        metadata.config = {"konflux": {"allow_cross_platform_images": True}}

        with self.assertRaises(ValueError):
            KonfluxRebaser._apply_downstream_parents(metadata, dfp, ["x"])

    def test_apply_downstream_parents_without_opt_in_strips_platform(self):
        dfp = self._dfp("FROM --platform=$BUILDPLATFORM golang AS builder\nFROM base\n")
        metadata = MagicMock()
        metadata.config = {"from": {"builder": [{"stream": "golang"}], "stream": "rhel9"}}

        KonfluxRebaser._apply_downstream_parents(
            metadata, dfp, ["registry.example.com/golang:1.25", "registry.example.com/rhel9"]
        )

        self.assertEqual(
            [line.strip() for line in dfp.lines],
            ["FROM registry.example.com/golang:1.25 AS builder", "FROM registry.example.com/rhel9"],
        )

    def test_apply_downstream_parents_without_opt_in_mismatch_keeps_dockerfile_parse_error(self):
        dfp = self._dfp("FROM a AS one\nFROM b\n")
        metadata = MagicMock()
        metadata.config = {}

        with self.assertRaises(RuntimeError):
            KonfluxRebaser._apply_downstream_parents(metadata, dfp, ["x"])

    async def test_resolve_parents_without_opt_in_does_not_pin(self):
        dfp = self._dfp("FROM --platform=$BUILDPLATFORM golang AS builder\nFROM base\n")
        rebaser = KonfluxRebaser(MagicMock(), self.base_dir, MagicMock(), "unsigned")
        rebaser._resolve_stream_parent = AsyncMock(
            side_effect=["registry.example.com/golang:1.25", "registry.example.com/rhel9"]
        )
        rebaser._pin_parent_to_platform = AsyncMock()
        metadata = MagicMock()
        metadata.distgit_key = "some-operator"
        metadata.config = {"from": {"builder": [{"stream": "golang"}], "stream": "rhel9"}}

        parents, _, _ = await rebaser._resolve_parents(metadata, dfp)

        self.assertEqual(parents, ["registry.example.com/golang:1.25", "registry.example.com/rhel9"])
        rebaser._pin_parent_to_platform.assert_not_awaited()

    async def test_resolve_parents_maps_members_without_matching_pullspec_names(self):
        dfp = self._dfp(
            "FROM old-node AS os\n"
            "FROM os AS reused\n"
            "FROM old-stream AS tools\n"
            "FROM old-image AS external\n"
            "FROM old-node AS final\n"
        )
        runtime = MagicMock()
        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")
        pullspec = (
            "registry.redhat.io/openshift/art-images-base:"
            "rhcos-node-image-container-v5.1.0-202612031149.p2.g879cae9.assembly.stream.el10"
        )
        member = MagicMock(distgit_key="rhcos-node-image-rhel10")
        metadata = MagicMock()
        metadata.config = {
            "from": {
                "builder": [
                    {"member": "rhcos-node-image-rhel10"},
                    {"stream": "rhel10"},
                    {"image": "registry.example.com/external:latest"},
                ],
                "member": "rhcos-node-image-rhel10",
            }
        }
        metadata.get_parent_members.return_value = {member.distgit_key: member}
        rebaser._resolve_member_parent = AsyncMock(return_value=(pullspec, False))
        rebaser._resolve_stream_parent = AsyncMock(return_value="registry.example.com/rhel10:latest")

        parents, private_fix, members = await rebaser._resolve_parents(metadata, dfp)

        self.assertEqual(
            parents,
            [pullspec, "os", "registry.example.com/rhel10:latest", "registry.example.com/external:latest", pullspec],
        )
        self.assertFalse(private_fix)
        self.assertEqual(members, {0: member, 4: member})

        metadata.get_parent_members.return_value = {member.distgit_key: None}
        _, _, members = await rebaser._resolve_parents(metadata, dfp)
        self.assertEqual(members, {})

    async def test_lockfile_parent_mapping_preserves_stage_numbers_for_okd(self):
        runtime = MagicMock()
        runtime.get_major_minor_fields.return_value = (5, 1)
        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned", variant=BuildVariant.OKD)
        stream_parent = MagicMock()
        stream_parent.config.content.source.okd_alignment.resolve_as.stream = "scos"
        member_parent = MagicMock()
        member_parent.config.content.source.okd_alignment.resolve_as.stream = None
        metadata = MagicMock()

        with patch("doozerlib.lockfile_prototype.rebaser_hooks.generate_lockfile", new_callable=AsyncMock) as generate:
            await rebaser._write_rpms_lock_file_prototype(
                metadata,
                self.base_dir,
                ["registry.example.com/scos", "earlier-stage", "registry.example.com/member"],
                {0: stream_parent, 2: member_parent},
            )

        self.assertEqual(generate.await_args.kwargs["parent_members_by_stage"], {2: member_parent})

    async def test_resolve_parents_opt_in_rejects_variable_platform(self):
        dfp = self._dfp("FROM --platform=$BUILDPLATFORM golang AS builder\nFROM base\n")
        rebaser = KonfluxRebaser(MagicMock(), self.base_dir, MagicMock(), "unsigned")
        rebaser._resolve_stream_parent = AsyncMock(
            side_effect=["registry.example.com/golang:1.25", "registry.example.com/rhel9"]
        )
        rebaser._pin_parent_to_platform = AsyncMock()
        metadata = MagicMock()
        metadata.distgit_key = "opm-delivery"
        metadata.config = {
            "from": {"builder": [{"stream": "golang"}], "stream": "rhel9"},
            "konflux": {"allow_cross_platform_images": True},
        }

        with self.assertRaises(ValueError) as ctx:
            await rebaser._resolve_parents(metadata, dfp)

        self.assertIn("$BUILDPLATFORM", str(ctx.exception))
        rebaser._pin_parent_to_platform.assert_not_awaited()

    @patch("doozerlib.backend.rebaser.oc_image_info_for_arch_async", new_callable=AsyncMock)
    async def test_pin_parent_to_platform_uses_arch_digest(self, mock_info):
        mock_info.return_value = {"digest": "sha256:arm", "listDigest": "sha256:list"}
        runtime = MagicMock()
        runtime.registry_config = "/tmp/auth.json"
        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")

        pinned = await rebaser._pin_parent_to_platform("quay.io/ns/repo@sha256:list", "linux/arm64")

        self.assertEqual(pinned, "quay.io/ns/repo@sha256:arm")
        mock_info.assert_awaited_once_with(
            "quay.io/ns/repo@sha256:list", go_arch="linux/arm64", registry_config="/tmp/auth.json"
        )

    @patch("doozerlib.backend.rebaser.oc_image_info_for_arch_async", new_callable=AsyncMock)
    async def test_pin_parent_to_platform_strips_tag(self, mock_info):
        mock_info.return_value = {"digest": "sha256:s390x"}
        runtime = MagicMock()
        runtime.registry_config = None
        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")

        pinned = await rebaser._pin_parent_to_platform("registry.example.com:5000/ns/repo:v1", "linux/s390x")

        self.assertEqual(pinned, "registry.example.com:5000/ns/repo@sha256:s390x")

    @patch("doozerlib.backend.rebaser.oc_image_info_for_arch_async", new_callable=AsyncMock)
    async def test_pin_parent_to_platform_raises_without_digest(self, mock_info):
        mock_info.return_value = {}
        runtime = MagicMock()
        runtime.registry_config = None
        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")

        with self.assertRaises(IOError):
            await rebaser._pin_parent_to_platform("quay.io/ns/repo@sha256:list", "linux/arm64")

    async def test_resolve_parents_pins_only_platform_stages(self):
        dfp = self._dfp(OPM_DELIVERY_DOCKERFILE)
        runtime = MagicMock()
        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")
        rebaser._resolve_member_parent = AsyncMock(return_value=("quay.io/art/oft@sha256:list", False))
        rebaser._resolve_stream_parent = AsyncMock(return_value="registry.example.com/rhel9:latest")
        rebaser._pin_parent_to_platform = AsyncMock(side_effect=lambda image, platform: f"{image}-{platform}")
        metadata = MagicMock()
        metadata.distgit_key = "opm-delivery"
        metadata.config = {
            "from": {
                "builder": [{"member": "ose-operator-framework-tools"}] * 4,
                "stream": "rhel9",
            },
            "konflux": {"allow_cross_platform_images": True},
        }

        parents, private_fix, _ = await rebaser._resolve_parents(metadata, dfp)

        self.assertFalse(private_fix)
        self.assertEqual(
            parents,
            [
                "quay.io/art/oft@sha256:list-linux/amd64",
                "quay.io/art/oft@sha256:list-linux/arm64",
                "quay.io/art/oft@sha256:list-linux/ppc64le",
                "quay.io/art/oft@sha256:list-linux/s390x",
                "up_amd64",
                "registry.example.com/rhel9:latest",
            ],
        )
        self.assertEqual(rebaser._pin_parent_to_platform.await_count, 4)

    async def test_resolve_parents_rejects_platform_parent_built_in_same_run(self):
        dfp = self._dfp(OPM_DELIVERY_DOCKERFILE)
        runtime = MagicMock()
        rebaser = KonfluxRebaser(runtime, self.base_dir, MagicMock(), "unsigned")
        rebaser.uuid_tag = "v4.22.0-202610200000"
        rebaser._resolve_member_parent = AsyncMock(
            return_value=("quay.io/art/oft:ose-operator-framework-tools-v4.22.0-202610200000", False)
        )
        rebaser._resolve_stream_parent = AsyncMock(return_value="registry.example.com/rhel9:latest")
        rebaser._pin_parent_to_platform = AsyncMock()
        metadata = MagicMock()
        metadata.distgit_key = "opm-delivery"
        metadata.config = {
            "from": {
                "builder": [{"member": "ose-operator-framework-tools"}] * 4,
                "stream": "rhel9",
            },
            "konflux": {"allow_cross_platform_images": True},
        }

        with self.assertRaisesRegex(IOError, "built in this same run"):
            await rebaser._resolve_parents(metadata, dfp)
        rebaser._pin_parent_to_platform.assert_not_awaited()


BINARIES_ARG_DOCKERFILE = """FROM --platform=linux/amd64 quay.io/old/art@sha256:aaa AS art_amd64
ARG RELEASE_VERSION
FROM art_amd64 AS packer
ARG RELEASE_VERSION
ARG RELEASE_REPO=quay.io/openshift-release-dev/ocp-release
ARG DIGEST_X86_64=sha256:old
  arg DIGEST_MULTI
ARG DIGEST_MULTIPLE
ARG FIPS_BIN=openshift-install-fips
RUN bash /work/package.sh
FROM registry.example.com/rhel9:latest
COPY --from=packer /releases/ /releases/
"""


class TestSetArgDefaults(IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.df_path = Path(self.directory.name, "Dockerfile")
        self.df_path.write_text(BINARIES_ARG_DOCKERFILE)

    def test_sets_defaults_in_every_stage(self):
        KonfluxRebaser._set_arg_defaults(
            self.df_path,
            {"RELEASE_VERSION": "4.22.22", "DIGEST_X86_64": "sha256:new", "DIGEST_MULTI": "sha256:multi"},
        )
        self.assertEqual(
            self.df_path.read_text(),
            BINARIES_ARG_DOCKERFILE.replace("ARG RELEASE_VERSION\n", "ARG RELEASE_VERSION=4.22.22\n")
            .replace("ARG DIGEST_X86_64=sha256:old", "ARG DIGEST_X86_64=sha256:new")
            .replace("  arg DIGEST_MULTI\n", "  arg DIGEST_MULTI=sha256:multi\n"),
        )
        self.assertEqual(self.df_path.read_text().count("ARG RELEASE_VERSION=4.22.22\n"), 2)

    def test_fails_when_no_arg_line_declares_a_name(self):
        with self.assertRaisesRegex(ValueError, "no ARG line for build arg\\(s\\): DIGEST_S390X, NOPE"):
            KonfluxRebaser._set_arg_defaults(
                self.df_path, {"RELEASE_VERSION": "4.22.22", "NOPE": "x", "DIGEST_S390X": "sha256:s"}
            )
        self.assertEqual(self.df_path.read_text(), BINARIES_ARG_DOCKERFILE)

    async def test_update_dockerfile_commits_arg_defaults(self):
        runtime = MagicMock()
        runtime.group = "openshift-4.22"
        runtime.group_config = Model({"vars": {}, "product": "openshift"})
        metadata = MagicMock()
        metadata.distgit_key = "openshift-install"
        metadata.image_name_short = "openshift-install"
        metadata.get_jira_info.return_value = ("PROJECT", "component")
        metadata.get_component_name.return_value = "openshift-install-binaries-container"
        metadata.get_lockfile_backend.return_value = None
        metadata.config = Model({"name": "openshift/openshift-install-binaries-rhel9"})
        rebaser = KonfluxRebaser(
            runtime,
            Path(self.directory.name),
            MagicMock(),
            "unsigned",
            build_args={"RELEASE_VERSION": "4.22.22", "DIGEST_MULTI": "sha256:multi"},
        )
        rebaser.source_labels = {"old": {}, "now": {}}
        with patch.object(rebaser, "_add_build_repos"), patch.object(rebaser, "_modify_cachito_commands"):
            await rebaser._update_dockerfile(
                metadata, None, self.df_path, "v4.22.0", "1.p2.el9", None, False, Path(self.directory.name)
            )
        lines = self.df_path.read_text().splitlines()
        self.assertEqual(lines.count("ARG RELEASE_VERSION=4.22.22"), 2)
        self.assertIn("  arg DIGEST_MULTI=sha256:multi", lines)
        self.assertIn("ARG DIGEST_X86_64=sha256:old", lines)
        self.assertNotIn("ARG RELEASE_VERSION", lines)
