"""Shared helpers for verify-* artcd commands."""

import logging

from pyartcd.runtime import Runtime

LOGGER = logging.getLogger(__name__)


async def notify_verify_result(runtime: Runtime, version: str, assembly: str, passed: bool, *, job_name: str) -> None:
    """Identify the verification worker, assembly and Jenkins build without changing its result."""
    if runtime.dry_run:
        LOGGER.info("[DRY-RUN] Skipping verification Slack notification for %s/%s", version, assembly)
        return

    try:
        slack_client = runtime.new_slack_client()
        if not slack_client.build_url:
            raise ValueError("BUILD_URL is required for verification Slack notifications")
        slack_client.bind_channel(version)
        status = "PASS" if passed else "FAIL"
        emoji = ":white_check_mark:" if passed else ":x:"
        build_label = f"Jenkins build #{slack_client.build_id}" if slack_client.build_id else "Jenkins build"
        message = f"{emoji} *{job_name}: {status}*\nAssembly: `{assembly}`\n<{slack_client.build_url}|{build_label}>"
        await slack_client.say(message, link_build_url=False, unfurl_links=False, unfurl_media=False)
    except Exception:
        LOGGER.warning("Unable to send verification Slack result for %s/%s", version, assembly, exc_info=True)
