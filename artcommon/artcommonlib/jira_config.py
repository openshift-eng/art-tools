#!/usr/bin/env python3

"""
Centralized JIRA configuration for all ART tools (doozer, elliott, pyartcd).

This module provides a single source of truth for JIRA-related URLs and settings.
When migrating between JIRA instances (e.g., from issues.redhat.com to Atlassian Cloud),
only this file needs to be updated.

Environment Variables:
    JIRA_SERVER_URL: Override the default JIRA server URL
    JIRA_TOKEN: Authentication token for JIRA API access (required)

Example usage:
    from artcommonlib.jira_config import JIRA_SERVER_URL, get_jira_browse_url

    # Get the base server URL
    server_url = JIRA_SERVER_URL

    # Get a browse URL for an issue
    browse_url = get_jira_browse_url("OCPBUGS-12345")
"""

import logging
import os

from jira import JIRAError

LOGGER = logging.getLogger(__name__)

# Default JIRA server URL (hardcoded; not read from ocp-build-data bug.yml)
# This can be overridden by setting the JIRA_SERVER_URL environment variable
DEFAULT_JIRA_SERVER_URL = "https://redhat.atlassian.net"
DEFAULT_JIRA_EMAIL = "aos-team-art-private+openshift-art-jira-bot@redhat.com"
# Get the JIRA server URL (check environment variable first, then use default)
JIRA_SERVER_URL = os.environ.get("JIRA_SERVER_URL", DEFAULT_JIRA_SERVER_URL)
JIRA_EMAIL = os.environ.get("JIRA_EMAIL", DEFAULT_JIRA_EMAIL)
# JIRA API endpoints
JIRA_API_BASE = f"{JIRA_SERVER_URL}/rest/api/2"
JIRA_API_FIELD = f"{JIRA_API_BASE}/field"

# Legacy domain name (without https://) for backward compatibility
# Used in some places for domain comparisons
JIRA_DOMAIN_NAME = JIRA_SERVER_URL.replace("https://", "").replace("http://", "").rstrip("/")

# JIRA security levels allowlist
JIRA_SECURITY_ALLOWLIST = {
    "Red Hat Employee",
    "Restricted",
    "Red Hat Partner",
    "Red Hat Engineering Authorized",
    "Embargoed Security Issue",
}


# Tracker security levels approved for the overlay rollout, independent of general bug filtering.
JIRA_OVERLAY_SECURITY_ALLOWLIST = frozenset({"Embargoed Security Issue", "Red Hat Employee"})


def get_jira_browse_url(issue_key: str) -> str:
    """
    Get the full browse URL for a JIRA issue.

    Arg(s):
        issue_key (str): The JIRA issue key (e.g., "OCPBUGS-12345")

    Return Value(s):
        str: The full URL to browse the issue
    """
    return f"{JIRA_SERVER_URL}/browse/{issue_key}"


def get_jira_api_url(endpoint: str) -> str:
    """
    Get the full API URL for a JIRA endpoint.

    Arg(s):
        endpoint (str): The API endpoint path (e.g., "issue/OCPBUGS-12345")

    Return Value(s):
        str: The full API URL
    """
    endpoint = endpoint.lstrip("/")
    return f"{JIRA_API_BASE}/{endpoint}"


def verify_jira_client(jira_client) -> str:
    """
    Verify JIRA client by making an authenticated API call.

    This function attempts to retrieve the current user from JIRA to verify that
    the client is working. It is used by doozer, elliott, and pyartcd to fail
    fast with a clear error message when JIRA_EMAIL doesn't match JIRA_TOKEN.

    Arg(s):
        jira_client: JIRA client instance (from jira.JIRA)

    Raises:
        ValueError: If authentication fails (HTTP 401)
        JIRAError: If other JIRA errors occur (re-raised)

    Return Value(s):
        str: The authenticated username (typically the email address)

    Example:
        >>> from jira import JIRA
        >>> client = JIRA(server="https://redhat.atlassian.net", basic_auth=(email, token))
        >>> username = verify_jira_client(client)
    """
    try:
        current_user = jira_client.current_user()
        LOGGER.debug("Successfully authenticated to JIRA")
        return current_user
    except JIRAError as e:
        if e.status_code == 401:
            raise ValueError(
                "JIRA authentication failed. Please ensure JIRA_EMAIL environment variable matches your JIRA_TOKEN."
            ) from e
        raise
