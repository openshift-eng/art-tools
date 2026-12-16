import asyncio
import json
import logging

import click
from artcommonlib import exectools
from artcommonlib.git_helper import validate_git_remote_url

from pyartcd import constants
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.runtime import Runtime
from pyartcd.util import split_build_data_repo_url, validate_build_data_branch
from pyartcd.verify_common import notify_verify_result, report_verify_job_link

LOGGER = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL = 120
DEFAULT_TIMEOUT = 7200


class VerifyCdnPushPipeline:
    def __init__(
        self,
        runtime: Runtime,
        version: str,
        assembly: str,
        poll_interval: int = DEFAULT_POLL_INTERVAL,
        timeout: int = DEFAULT_TIMEOUT,
        *,
        data_path: str = constants.OCP_BUILD_DATA_URL,
        data_gitref: str = "",
    ):
        if poll_interval <= 0:
            raise ValueError(f"poll_interval must be positive, got {poll_interval}")
        if timeout <= 0:
            raise ValueError(f"timeout must be positive, got {timeout}")
        self.runtime = runtime
        self.version = version
        self.assembly = assembly
        self.group = f"openshift-{version}@{data_gitref}" if data_gitref else f"openshift-{version}"
        self.data_path = data_path
        self.poll_interval = poll_interval
        self.timeout = timeout

        self.working_dir = self.runtime.working_dir / "verify_cdn_push"
        self.working_dir.mkdir(parents=True, exist_ok=True)

    @property
    def _elliott_cmd(self) -> list[str]:
        return [
            "elliott",
            f"--group={self.group}",
            f"--assembly={self.assembly}",
            f"--data-path={self.data_path}",
            f"--working-dir={self.working_dir / 'elliott-working'}",
            "verify-cdn-push",
            "--no-push" if self.runtime.dry_run else "--push",
            "-o",
            "json",
        ]

    async def run(self) -> dict:
        if self.runtime.dry_run:
            LOGGER.info("[DRY-RUN] Checking CDN staging push status once")
            return await self._run_elliott()

        elapsed = 0

        while True:
            if elapsed >= self.timeout:
                LOGGER.error("Timeout reached (%ds) waiting for CDN staging pushes", self.timeout)
                raise TimeoutError(f"CDN staging push did not complete within {self.timeout}s")

            LOGGER.info("Running elliott verify-cdn-push (elapsed %ds)", elapsed)
            result = await self._run_elliott()

            if result["passed"]:
                LOGGER.info("All CDN staging pushes complete")
                return result

            if result.get("failed"):
                LOGGER.error("CDN staging push failed")
                return result

            advisories = result.get("advisories", [])
            if not any(a.get("pending") for a in advisories):
                LOGGER.error("No pending advisories but result is not passed or failed: %s", result)
                raise RuntimeError("Unexpected state: no pending advisories")

            LOGGER.info(
                "CDN staging pushes still pending, waiting %ds before next check",
                self.poll_interval,
            )
            await asyncio.sleep(self.poll_interval)
            elapsed += self.poll_interval

    async def _run_elliott(self) -> dict:
        cmd = self._elliott_cmd
        rc, stdout, stderr = await exectools.cmd_gather_async(cmd, check=False)
        if rc != 0:
            LOGGER.warning("elliott verify-cdn-push exited with rc=%s", rc)

        if not stdout.strip():
            raise RuntimeError(f"elliott produced no output (rc={rc}): {stderr}")

        try:
            return json.loads(stdout)
        except json.JSONDecodeError:
            LOGGER.error("Failed to parse elliott output: %s", stdout[:500])
            raise


@cli.command("verify-cdn-push", short_help="Push advisories to CDN staging and poll until complete")
@click.option("--version", required=True, help="OCP version (e.g. 4.19)")
@click.option("--assembly", required=True, help="Assembly name (e.g. 4.19.42)")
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
    help="Maximum seconds to wait for all pushes to complete.",
)
@click.option(
    "--report-to-slack", is_flag=True, default=False, help="Post the final result to the release Slack channel."
)
@click.option("--report-to-mr", is_flag=True, default=False, help="Post this run link to the shipment MR at startup.")
@click.option(
    "--build-data-repo-url", help="Build-data repository, optionally as repo@branch. Defaults to the group branch."
)
@pass_runtime
@click_coroutine
async def verify_cdn_push_cli(
    runtime: Runtime,
    version: str,
    assembly: str,
    poll_interval: int,
    timeout: int,
    report_to_slack: bool,
    report_to_mr: bool,
    build_data_repo_url: str | None = None,
):
    """Push advisories to CDN staging and poll until all pushes complete.

    Wraps `elliott verify-cdn-push --push` in a polling loop. Triggers CDN
    staging push for release advisories (rpm, rhcos types) and waits until
    all push jobs reach COMPLETE status or the timeout is reached.

    With the global --dry-run option, checks existing CDN staging push status
    once using Elliott's --no-push. The exit status still reflects whether the
    pushes are complete.

    Handles blocking/dependency advisories automatically — advisories that
    depend on others being pushed first are retried on each poll iteration.
    """
    if build_data_repo_url:
        validate_git_remote_url(build_data_repo_url)
        if any(char.isspace() for char in build_data_repo_url):
            raise click.BadParameter("Build-data URL must not contain whitespace", param_hint="--build-data-repo-url")
    data_path, data_gitref = split_build_data_repo_url(build_data_repo_url or constants.OCP_BUILD_DATA_URL)
    try:
        await validate_build_data_branch(data_path, data_gitref or f"openshift-{version}")
    except ValueError as exc:
        raise click.BadParameter(str(exc), param_hint="--build-data-repo-url") from exc
    if report_to_mr:
        await report_verify_job_link(
            runtime, version, assembly, job_name="verify-cdn-push", data_path=data_path, data_gitref=data_gitref
        )
    try:
        pipeline = VerifyCdnPushPipeline(
            runtime=runtime,
            version=version,
            assembly=assembly,
            poll_interval=poll_interval,
            timeout=timeout,
            data_path=data_path,
            data_gitref=data_gitref,
        )
        result = await pipeline.run()
    except Exception:
        if report_to_slack:
            await notify_verify_result(runtime, version, assembly, passed=False, job_name="verify-cdn-push")
        raise
    if report_to_slack:
        await notify_verify_result(
            runtime, version, assembly, passed=result.get("passed", False), job_name="verify-cdn-push"
        )
    click.echo(json.dumps(result, indent=2))
    if not result.get("passed"):
        raise SystemExit(1)
