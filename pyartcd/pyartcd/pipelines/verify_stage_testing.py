import asyncio
import json
import logging

import click
from artcommonlib import exectools

from pyartcd import constants
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.runtime import Runtime
from pyartcd.verify_common import notify_verify_result, report_verify_job_link

LOGGER = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL = 300
DEFAULT_TIMEOUT = 9000


class StageTestingPipeline:
    def __init__(
        self,
        runtime: Runtime,
        version: str,
        assembly: str,
        poll_interval: int = DEFAULT_POLL_INTERVAL,
        timeout: int = DEFAULT_TIMEOUT,
    ):
        self.runtime = runtime
        self.version = version
        self.assembly = assembly
        self.group = f"openshift-{version}"
        self.data_path = constants.OCP_BUILD_DATA_URL
        self.poll_interval = poll_interval
        self.timeout = timeout

        self.working_dir = self.runtime.working_dir / "verify_stage_testing"
        self.working_dir.mkdir(parents=True, exist_ok=True)

    @property
    def _elliott_base(self) -> list[str]:
        return [
            "elliott",
            f"--group={self.group}",
            f"--assembly={self.assembly}",
            f"--data-path={self.data_path}",
            f"--working-dir={self.working_dir / 'elliott-working'}",
        ]

    async def run(self) -> dict:
        """Check label, trigger if needed, and poll until completion."""
        label_result = await self._check_label()
        state = label_result.get("state", "not_started")

        if label_result["passed"]:
            click.echo("[verify-stage-testing] Stage testing already passed — label found on MR", err=True)
            return {"passed": True, "state": "success", "already_passed": True}

        if not self.runtime.dry_run and state == "fail":
            click.echo("[verify-stage-testing] Previous run failed — re-triggering", err=True)
        elif not self.runtime.dry_run and state == "triggered":
            click.echo("[verify-stage-testing] Previous trigger found but no result — re-triggering", err=True)

        trigger_result = await self._trigger()
        if self.runtime.dry_run:
            return label_result | trigger_result

        job_id = trigger_result["job_id"]
        click.echo(f"[verify-stage-testing] Triggered Prow job: {job_id}", err=True)

        result = await self._poll_job(job_id)

        if result["passed"]:
            click.echo("[verify-stage-testing] PASS — stage testing succeeded", err=True)
        else:
            click.echo(f"[verify-stage-testing] FAIL — state: {result['state']}", err=True)

        return result

    async def _check_label(self) -> dict:
        """Call elliott verify-stage-testing (label check) and parse JSON output."""
        cmd = self._elliott_base + [
            "verify-stage-testing",
            "-o",
            "json",
        ]

        rc, stdout, stderr = await exectools.cmd_gather_async(cmd, check=False)

        if not stdout.strip():
            raise RuntimeError(f"elliott verify-stage-testing failed with rc={rc}: {stderr}")

        return json.loads(stdout)

    async def _trigger(self) -> dict:
        """Call elliott verify-stage-testing --trigger to trigger the Prow job."""
        cmd = self._elliott_base + ["verify-stage-testing", "--trigger", "-o", "json"]
        if self.runtime.dry_run:
            cmd.append("--dry-run")

        rc, stdout, stderr = await exectools.cmd_gather_async(cmd, check=False)

        if rc != 0 and not stdout.strip():
            raise RuntimeError(f"elliott verify-stage-testing --trigger failed with rc={rc}: {stderr}")

        return json.loads(stdout)

    async def _poll_job(self, job_id: str) -> dict:
        """Poll elliott verify-stage-testing --job-id until terminal state."""
        elapsed = 0

        while elapsed < self.timeout:
            try:
                result = await self._check_job(job_id)
            except RuntimeError as exc:
                error_summary = str(exc).splitlines()[-1] if str(exc) else "unknown error"
                click.echo(
                    f"[verify-stage-testing] Unable to check job {job_id}: {error_summary} "
                    f"— retrying in {self.poll_interval}s ({elapsed}s/{self.timeout}s elapsed)",
                    err=True,
                )
                await asyncio.sleep(self.poll_interval)
                elapsed += self.poll_interval
                continue

            if result["terminal"]:
                return result

            url_info = f" url: {result['url']}" if result.get("url") else ""
            click.echo(
                f"[verify-stage-testing] Job {job_id} state: {result['state']}{url_info} "
                f"— polling again in {self.poll_interval}s ({elapsed}s/{self.timeout}s elapsed)",
                err=True,
            )
            await asyncio.sleep(self.poll_interval)
            elapsed += self.poll_interval

        raise TimeoutError(f"Stage testing job {job_id} did not complete within {self.timeout}s")

    async def _check_job(self, job_id: str) -> dict:
        """Run elliott verify-stage-testing --job-id and parse JSON output."""
        cmd = self._elliott_base + [
            "verify-stage-testing",
            f"--job-id={job_id}",
            "-o",
            "json",
        ]

        rc, stdout, stderr = await exectools.cmd_gather_async(cmd, check=False)

        if rc != 0 and not stdout.strip():
            raise RuntimeError(f"elliott verify-stage-testing failed with rc={rc}: {stderr}")

        return json.loads(stdout)


@cli.command("verify-stage-testing", short_help="Trigger and poll stage testing Prow job")
@click.option("--version", required=True, help="OCP version (e.g. 4.22)")
@click.option("--assembly", required=True, help="Assembly name (e.g. 4.22.9)")
@click.option(
    "--poll-interval",
    type=int,
    default=DEFAULT_POLL_INTERVAL,
    show_default=True,
    help="Seconds between status checks.",
)
@click.option(
    "--timeout",
    type=int,
    default=DEFAULT_TIMEOUT,
    show_default=True,
    help="Maximum seconds to wait for job completion.",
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
async def verify_stage_testing_cli(
    runtime: Runtime,
    version: str,
    assembly: str,
    poll_interval: int,
    timeout: int,
    output: str,
    report_to_slack: bool,
    report_to_mr: bool,
):
    """Trigger a stage testing Prow job and poll until completion.

    Checks the stage-testing label on the shipment MR first. If
    stage-testing-success is already present, exits immediately.
    Otherwise triggers via 'elliott verify-stage-testing --trigger'
    and polls with 'elliott verify-stage-testing --job-id' until
    the job reaches a terminal state.

    Elliott manages all label transitions on the MR (triggered,
    success, fail). Each label operation is an atomic swap so that
    at most one stage-testing-* label is present at a time.

    With global --dry-run, check the shipment MR labels and preview the
    Prow trigger decision. Do not trigger or poll jobs, change labels, post
    comments or notify Slack. Exit zero only if stage testing already passed.

    Requires GITLAB_TOKEN to read labels and GANGWAY_TOKEN to trigger a job.

    \b
    Example:
        artcd verify-stage-testing --version 4.22 --assembly 4.22.9
    """
    if report_to_mr:
        await report_verify_job_link(runtime, version, assembly, job_name="verify-stage-testing")
    try:
        pipeline = StageTestingPipeline(
            runtime=runtime,
            version=version,
            assembly=assembly,
            poll_interval=poll_interval,
            timeout=timeout,
        )
        result = await pipeline.run()
    except Exception:
        if report_to_slack:
            await notify_verify_result(runtime, version, assembly, passed=False, job_name="verify-stage-testing")
        raise
    if report_to_slack and not result.get("already_passed"):
        await notify_verify_result(
            runtime, version, assembly, passed=result.get("passed", False), job_name="verify-stage-testing"
        )

    if output == "json":
        click.echo(json.dumps(result, indent=2))
    else:
        state = result.get("state", "unknown").upper()
        if result.get("already_passed"):
            click.echo("Stage testing: ALREADY PASSED (label found)")
        elif result.get("dry_run"):
            click.echo(f"[DRY-RUN] Stage testing: {state}")
            click.echo(f"Would trigger Prow job: {result['job_name']}")
            click.echo(f"  Payload: {result['payload_url']}")
        else:
            job_id = result.get("job_id", "unknown")
            click.echo(f"Stage testing: {state}")
            click.echo(f"  Job ID: {job_id}")
            if result.get("url"):
                click.echo(f"  URL: {result['url']}")
            if result.get("label_added"):
                click.echo("  Stage-testing label updated on MR")

    if not result.get("passed"):
        raise SystemExit(1)
