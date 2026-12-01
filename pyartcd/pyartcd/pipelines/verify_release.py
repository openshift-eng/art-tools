import asyncio
import json
import logging
import os
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

import click
from artcommonlib import exectools
from artcommonlib.constants import REGISTRY_QUAY_OCP_RELEASE_DEV, REGISTRY_REDHAT_IO
from artcommonlib.registry_config import RegistryConfig

from pyartcd import constants
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.runtime import Runtime
from pyartcd.verify_common import notify_verify_result, report_verify_job_link

LOGGER = logging.getLogger(__name__)


class StepStatus(Enum):
    PASS = "PASS"
    FAIL = "FAIL"
    SKIP = "SKIP"


@dataclass
class StepResult:
    name: str
    status: StepStatus
    message: str = ""


@dataclass
class VerifyReleaseResult:
    steps: list[StepResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(s.status in (StepStatus.PASS, StepStatus.SKIP) for s in self.steps)

    def summary(self) -> str:
        lines = []
        for s in self.steps:
            line = f"{s.name}: {s.status.value}"
            if s.message:
                line += f" — {s.message}"
            lines.append(line)
        return "\n".join(lines)


def render_result(result: VerifyReleaseResult, output: str, version: str, assembly: str) -> str:
    if output == "json":
        return json.dumps(
            {
                "version": version,
                "assembly": assembly,
                "passed": result.passed,
                "steps": [
                    {
                        "name": s.name,
                        "status": s.status.value,
                        "message": s.message,
                    }
                    for s in result.steps
                ],
            },
            indent=2,
        )

    lines = [f"Verify release {assembly}", ""]
    for s in result.steps:
        line = f"  {s.name}: {s.status.value}"
        if s.message:
            line += f" — {s.message}"
        lines.append(line)
    lines.append("")
    overall = "PASS" if result.passed else "FAIL"
    lines.append(f"Overall: {overall}")
    return "\n".join(lines)


class VerifyReleasePipeline:
    def __init__(
        self,
        runtime: Runtime,
        version: str,
        assembly: str,
        skip_steps: Optional[list[str]] = None,
    ):
        self.runtime = runtime
        self.version = version
        self.assembly = assembly
        self.group = f"openshift-{version}"
        self.data_path = constants.OCP_BUILD_DATA_URL
        self.skip_steps = set(skip_steps or [])

        self.working_dir = self.runtime.working_dir / "verify_release"
        self.working_dir.mkdir(parents=True, exist_ok=True)

        self._elliott_env: dict[str, str] = os.environ.copy()
        self._registry_auth_file: str | None = None

    @property
    def _elliott_base(self) -> list[str]:
        command = [
            "elliott",
            f"--group={self.group}",
            f"--assembly={self.assembly}",
            f"--data-path={self.data_path}",
            f"--working-dir={self.working_dir / 'elliott-working'}",
        ]
        if self._registry_auth_file:
            command.append(f"--registry-config={self._registry_auth_file}")
        return command

    async def run(self) -> VerifyReleaseResult:
        try:
            return await self._run()
        except Exception:
            # Record early/setup errors too, without masking the original error.
            if "shipment-label" not in self.skip_steps and not self.runtime.dry_run:
                try:
                    await self._mark_release_outcome(passed=False)
                except Exception:
                    LOGGER.exception("Unable to mark failed release verification for %s", self.assembly)
            raise

    async def _run(self) -> VerifyReleaseResult:
        # Unset XDG_RUNTIME_DIR to ensure we don't use default auth.json
        # All registry auth must come from explicit Jenkins credentials or oc login to temp files
        if 'XDG_RUNTIME_DIR' in os.environ:
            LOGGER.info('Unsetting XDG_RUNTIME_DIR to prevent use of default registry auth')
            del os.environ['XDG_RUNTIME_DIR']

        # Get Jenkins credentials
        quay_auth_file = os.getenv("QUAY_AUTH_FILE")
        if not quay_auth_file:
            raise ValueError(
                "QUAY_AUTH_FILE environment variable is required but not set. "
                "Ensure Jenkins credentials are properly bound."
            )

        # Build source files list
        source_files = [quay_auth_file]
        elliott_env = os.environ.copy()
        elliott_env.pop("REGISTRY_AUTH_FILE", None)

        with RegistryConfig(
            kubeconfig=os.environ.get("KUBECONFIG"),
            source_files=source_files,
            registries=[
                REGISTRY_QUAY_OCP_RELEASE_DEV,  # For: ART release images
                REGISTRY_REDHAT_IO,  # For: RHEL base images
            ],
        ) as global_auth_file:
            original_registry_auth_file = self._registry_auth_file

            try:
                elliott_env["QUAY_AUTH_FILE"] = global_auth_file
                self._elliott_env = elliott_env
                self._registry_auth_file = global_auth_file

                LOGGER.info(
                    f'Set registry auth file={global_auth_file} for pipeline operations '
                    f'(cherry-picked from {len(source_files)} source file(s))'
                )

                result = await self._run_checks()
                if "shipment-label" in self.skip_steps:
                    message = "skipped by user"
                    click.echo("[verify-release: shipment-label] SKIP (skipped by user)", err=True)
                    result.steps.append(StepResult("shipment-label", StepStatus.SKIP, message))
                else:
                    checks_passed = result.passed
                    label_result = await self._mark_release_outcome(passed=checks_passed)
                    result.steps.append(label_result)
                    if checks_passed and label_result.status == StepStatus.FAIL:
                        failure_label = await self._mark_release_outcome(passed=False)
                        failure_label.name = "shipment-failure-label"
                        result.steps.append(failure_label)
                return result
            finally:
                # RegistryConfig removes the merged file after this block.
                elliott_env["QUAY_AUTH_FILE"] = quay_auth_file
                self._elliott_env = elliott_env
                self._registry_auth_file = original_registry_auth_file

    async def _mark_release_outcome(self, *, passed: bool) -> StepResult:
        cmd = self._elliott_base + ["verify-release", "--mark" if passed else "--mark-failed"]
        if self.runtime.dry_run:
            cmd.append("--dry-run")
        return await self._run_elliott_cmd("shipment-label", cmd)

    async def _run_checks(self) -> VerifyReleaseResult:
        """
        Runs each configured release verification check and collects its result.

        Return Value(s):
            VerifyReleaseResult: Results from the release verification checks.
        """
        result = VerifyReleaseResult()

        # All steps can run in parallel
        steps = [
            ("cdn-push", self._verify_cdn_push),
            ("csv-versions", self._verify_csv_versions),
            ("signatures", self._verify_signatures),
            ("image-grades", self._verify_image_grades),
            ("payload", self._verify_payload),
            ("qe-qualifier", self._verify_qe_qualifier),
            ("security-alerts", self._verify_security_alerts),
            ("kernel-tag", self._verify_kernel_tag),
            ("cve-trackers", self._verify_cve_trackers),
            ("stage-testing", self._verify_stage_testing),
        ]

        # Build task list (skip user-requested skips)
        tasks = []
        for step_name, step_fn in steps:
            if step_name in self.skip_steps:
                result.steps.append(StepResult(step_name, StepStatus.SKIP, "skipped by user"))
                click.echo(f"[verify-release: {step_name}] SKIP (skipped by user)", err=True)
            else:
                tasks.append(self._safe_run_step(step_name, step_fn))

        # Run all tasks in parallel
        if tasks:
            click.echo(f"[verify-release] Running {len(tasks)} steps in parallel", err=True)
            step_results = await asyncio.gather(*tasks)

            # Process results (individual steps already logged their status)
            for step_result in step_results:
                result.steps.append(step_result)

        return result

    async def _safe_run_step(self, step_name: str, step_fn):
        """Wrap step execution to catch all exceptions and return FAIL instead."""
        try:
            return await step_fn()
        except Exception as e:
            click.echo(f"[verify-release: {step_name}] ✗ FAIL: {e}", err=True)
            return StepResult(step_name, StepStatus.FAIL, str(e))

    async def _run_elliott_cmd(self, step_name: str, cmd: list[str]) -> StepResult:
        """Run elliott command with live output streaming."""
        click.echo(f"[verify-release: {step_name}] Starting...", err=True)

        # Use step-specific working directory to avoid race conditions in parallel execution
        step_working_dir = self.working_dir / f"elliott-working-{step_name}"
        step_env = self._elliott_env.copy()
        step_env["ELLIOTT_WORKING_DIR"] = str(step_working_dir)

        # Replace --working-dir argument in command
        cmd_with_step_dir = []
        for i, arg in enumerate(cmd):
            if arg.startswith("--working-dir="):
                cmd_with_step_dir.append(f"--working-dir={step_working_dir}")
            else:
                cmd_with_step_dir.append(arg)

        try:
            await exectools.cmd_assert_async(cmd_with_step_dir, env=step_env)
            click.echo(f"[verify-release: {step_name}] ✓ PASS", err=True)
            return StepResult(step_name, StepStatus.PASS)
        except Exception as e:
            click.echo(f"[verify-release: {step_name}] ✗ FAIL", err=True)
            return StepResult(step_name, StepStatus.FAIL, str(e))

    async def _verify_cdn_push(self) -> StepResult:
        cmd = self._elliott_base + ["verify-cdn-push", "--no-push"]
        return await self._run_elliott_cmd("cdn-push", cmd)

    async def _verify_signatures(self) -> StepResult:
        cmd = self._elliott_base + ["verify-signatures"]
        return await self._run_elliott_cmd("signatures", cmd)

    async def _verify_image_grades(self) -> StepResult:
        cmd = self._elliott_base + ["verify-image-grades"]
        return await self._run_elliott_cmd("image-grades", cmd)

    async def _verify_payload(self) -> StepResult:
        imagestream = f"ocp/{self.version}-art-assembly-{self.assembly}"
        cmd = self._elliott_base + ["verify-payload", imagestream]
        return await self._run_elliott_cmd("payload", cmd)

    async def _verify_qe_qualifier(self) -> StepResult:
        # Nightlies receive ongoing QE review; gate the release on the stable build only.
        cmd = self._elliott_base + ["verify-qe-qualifier", "--no-nightly"]
        return await self._run_elliott_cmd("qe-qualifier", cmd)

    async def _verify_security_alerts(self) -> StepResult:
        cmd = self._elliott_base + ["verify-security-alerts"]
        return await self._run_elliott_cmd("security-alerts", cmd)

    async def _verify_kernel_tag(self) -> StepResult:
        cmd = self._elliott_base + ["verify-kernel-tag"]
        return await self._run_elliott_cmd("kernel-tag", cmd)

    async def _verify_csv_versions(self) -> StepResult:
        cmd = self._elliott_base + ["verify-csv-versions"]
        return await self._run_elliott_cmd("csv-versions", cmd)

    async def _verify_cve_trackers(self) -> StepResult:
        cmd = self._elliott_base + ["verify-cve-trackers"]
        return await self._run_elliott_cmd("cve-trackers", cmd)

    async def _verify_stage_testing(self) -> StepResult:
        cmd = self._elliott_base + ["verify-stage-testing"]
        return await self._run_elliott_cmd("stage-testing", cmd)


@cli.command("verify-release", short_help="Run post-release verification checks")
@click.option("--version", required=True, help="OCP version (e.g. 4.19)")
@click.option("--assembly", required=True, help="Assembly name (e.g. 4.19.42)")
@click.option(
    "--skip",
    "skip_steps",
    multiple=True,
    type=click.Choice(
        [
            "cdn-push",
            "csv-versions",
            "signatures",
            "image-grades",
            "payload",
            "qe-qualifier",
            "security-alerts",
            "kernel-tag",
            "cve-trackers",
            "stage-testing",
            "shipment-label",
        ]
    ),
    help="Steps to skip. Skipping shipment-label suppresses both success and failure labels.",
)
@click.option(
    "-o",
    "--output",
    type=click.Choice(["text", "json"]),
    default="text",
    show_default=True,
    help="Output format.",
)
@click.option(
    "--report-to-slack", is_flag=True, default=False, help="Post the final result to the release Slack channel."
)
@click.option("--report-to-mr", is_flag=True, default=False, help="Post this run link to the shipment MR at startup.")
@pass_runtime
@click_coroutine
async def verify_release_cli(
    runtime: Runtime,
    version: str,
    assembly: str,
    skip_steps: tuple[str, ...],
    output: str,
    report_to_slack: bool,
    report_to_mr: bool,
):
    if report_to_mr:
        await report_verify_job_link(runtime, version, assembly, job_name="verify-release")
    try:
        pipeline = VerifyReleasePipeline(
            runtime=runtime,
            version=version,
            assembly=assembly,
            skip_steps=list(skip_steps),
        )
        result = await pipeline.run()
    except Exception:
        if report_to_slack:
            await notify_verify_result(runtime, version, assembly, passed=False, job_name="verify-release")
        raise
    if report_to_slack:
        await notify_verify_result(runtime, version, assembly, passed=result.passed, job_name="verify-release")
    click.echo(render_result(result, output, version, assembly))
    if not result.passed:
        raise SystemExit(1)
