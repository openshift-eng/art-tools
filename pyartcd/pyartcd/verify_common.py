"""Shared helpers for verify-* artcd commands."""

import logging

from artcommonlib.gitlab import GitLabClient

from pyartcd import constants, jenkins, util
from pyartcd.runtime import Runtime

LOGGER = logging.getLogger(__name__)


async def notify_verify_result(runtime: Runtime, version: str, assembly: str, passed: bool, *, job_name: str) -> None:
    """Identify the verification worker, assembly and run without changing its result."""
    if runtime.dry_run:
        LOGGER.info("[DRY-RUN] Skipping verification Slack notification for %s/%s", version, assembly)
        return

    try:
        slack_client = runtime.new_slack_client()
        if not slack_client.build_url:
            raise ValueError("BUILD_URL is required for verification Slack notifications")
        slack_client.bind_channel(version)
        slack_client.job_name = job_name
        slack_client.build_id = slack_client.build_id or "View build"
        status = "PASS" if passed else "FAIL"
        emoji = ":white_check_mark:" if passed else ":x:"
        message = f"{emoji} *{job_name}: {status}*\nAssembly: `{assembly}`"
        await slack_client.say(message, unfurl_links=False, unfurl_media=False)
    except Exception:
        LOGGER.warning("Unable to send verification Slack result for %s/%s", version, assembly, exc_info=True)


async def report_verify_job_link(
    runtime: Runtime,
    version: str,
    assembly: str,
    *,
    job_name: str,
    data_path: str = constants.OCP_BUILD_DATA_URL,
    data_gitref: str = "",
) -> None:
    """Append the verification worker name and run URL to the shipment MR, best effort."""
    if runtime.dry_run:
        LOGGER.info("[DRY-RUN] Skipping verification job comment for %s/%s", version, assembly)
        return

    try:
        build_url = jenkins.get_build_url()
        if not build_url:
            raise ValueError("BUILD_URL is required for verification job comments")
        config = await util.load_group_config(
            group=f"openshift-{version}", assembly=assembly, doozer_data_path=data_path, doozer_data_gitref=data_gitref
        )
        mr_url = config.get("shipment", {}).get("url")
        if not mr_url:
            raise ValueError(f"No shipment MR configured for openshift-{version}/{assembly}")
        GitLabClient.from_url(mr_url, timeout=60).add_mr_comment(mr_url, f"{job_name} job: {build_url}")
    except Exception:
        LOGGER.warning("Unable to post verification job link for %s/%s", version, assembly, exc_info=True)
