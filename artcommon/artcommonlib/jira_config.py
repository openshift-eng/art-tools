#!/usr/bin/env python3

"""
Centralized JIRA configuration for all ART tools (doozer, elliott, pyartcd).

This module provides a single source of truth for JIRA-related URLs,
settings, and authentication mode selection. OAuth 2.0 client-credentials
authentication is preferred when JIRA_CLIENT_ID and JIRA_CLIENT_SECRET
are configured; otherwise the existing API-token basic-auth path remains
available.
"""

import logging
import os
import time
from typing import Optional, Tuple

import requests
from jira import JIRA, JIRAError
from requests.auth import AuthBase
from requests.models import PreparedRequest

LOGGER = logging.getLogger(__name__)

# Default Jira site. OAuth requests are routed through api.atlassian.com.
DEFAULT_JIRA_SERVER_URL = "https://redhat.atlassian.net"
DEFAULT_JIRA_EMAIL = "aos-team-art-private+openshift-art-jira-bot@redhat.com"
JIRA_SERVER_URL = os.environ.get("JIRA_SERVER_URL", DEFAULT_JIRA_SERVER_URL)
JIRA_EMAIL = os.environ.get("JIRA_EMAIL", DEFAULT_JIRA_EMAIL)

# Persistent Cloud ID for the default Jira site. Cloud IDs are immutable per
# site and not secret (https://redhat.atlassian.net/_edge/tenant_info).
DEFAULT_JIRA_CLOUD_ID = "2b9e35e3-6bd3-4cec-b838-f4249ee02432"

# Optional explicit Cloud ID override; the default for the default site is
# applied inside _discover_cloud_id so a non-default server_url is never
# silently routed to the default site.
JIRA_CLOUD_ID = os.environ.get("JIRA_CLOUD_ID")

# Existing Jira REST API configuration used by callers that build URLs themselves.
JIRA_API_BASE = f"{JIRA_SERVER_URL}/rest/api/2"
JIRA_API_FIELD = f"{JIRA_API_BASE}/field"

# Atlassian OAuth endpoints.
OAUTH_TOKEN_URL = "https://auth.atlassian.com/oauth/token"
OAUTH_ACCESSIBLE_RESOURCES_URL = "https://api.atlassian.com/oauth/token/accessible-resources"
OAUTH_GATEWAY_URL = "https://api.atlassian.com/ex/jira"
TOKEN_EXPIRY_MARGIN_SECONDS = 60
OAUTH_REQUEST_TIMEOUT_SECONDS = 30

# Legacy domain name (without https://) for backward compatibility.
JIRA_DOMAIN_NAME = JIRA_SERVER_URL.replace("https://", "").replace("http://", "").rstrip("/")

# JIRA security levels allowlist.
JIRA_SECURITY_ALLOWLIST = {
    "Red Hat Employee",
    "Restricted",
    "Red Hat Partner",
    "Red Hat Engineering Authorized",
    "Embargoed Security Issue",
}


class JiraOAuthAuth(AuthBase):
    """
    Requests authentication that refreshes Atlassian OAuth access tokens.
    """

    def __init__(self, client_id: str, client_secret: str) -> None:
        """
        Initializes the OAuth authenticator.

        Arg(s):
            client_id (str): OAuth client ID.
            client_secret (str): OAuth client secret.
        Return Value(s):
            None
        """
        self.client_id = client_id
        self.client_secret = client_secret
        self._access_token: Optional[str] = None
        self._expires_at: float = 0.0

    @classmethod
    def from_env(cls) -> "JiraOAuthAuth":
        """
        Builds an OAuth authenticator from the current environment.

        Return Value(s):
            JiraOAuthAuth: Authenticator configured for ART's Jira instance.
        """
        client_id = os.environ.get("JIRA_CLIENT_ID", "")
        client_secret = os.environ.get("JIRA_CLIENT_SECRET", "")
        if not client_id or not client_secret:
            raise ValueError("JIRA_CLIENT_ID and JIRA_CLIENT_SECRET are required for OAuth authentication")
        return cls(client_id=client_id, client_secret=client_secret)

    def _fetch_access_token(self) -> str:
        """
        Requests a new short-lived access token from Atlassian.

        Return Value(s):
            str: A valid OAuth access token.
        """
        response = requests.post(
            OAUTH_TOKEN_URL,
            json={
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            },
            timeout=OAUTH_REQUEST_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        payload = response.json()
        token = payload.get("access_token")
        if not isinstance(token, str) or not token:
            raise ValueError("Atlassian OAuth response did not contain an access_token")
        try:
            expires_in = int(payload.get("expires_in", 0))
        except (TypeError, ValueError):
            raise ValueError("Atlassian OAuth response contained an invalid expires_in") from None
        self._access_token = token
        self._expires_at = time.time() + expires_in
        return token

    def access_token(self) -> str:
        """
        Returns a valid access token, refreshing it when needed.

        Return Value(s):
            str: A valid OAuth access token.
        """
        if self._access_token is None or self._expires_at - TOKEN_EXPIRY_MARGIN_SECONDS <= time.time():
            return self._fetch_access_token()
        return self._access_token

    def __call__(self, request: PreparedRequest) -> PreparedRequest:
        """
        Adds a Bearer authorization header to a prepared request.

        Arg(s):
            request (PreparedRequest): Request to authenticate.
        Return Value(s):
            PreparedRequest: The authenticated request.
        """
        request.headers["Authorization"] = f"Bearer {self.access_token()}"
        return request


def oauth_credentials_configured() -> bool:
    """
    Returns whether OAuth client credentials are present in the environment.

    Return Value(s):
        bool: True when both OAuth credentials are configured.
    """
    return bool(os.environ.get("JIRA_CLIENT_ID") and os.environ.get("JIRA_CLIENT_SECRET"))


def _discover_cloud_id(auth: JiraOAuthAuth, site_url: str) -> str:
    """
    Resolves the persistent Cloud ID for the configured Jira site.

    Arg(s):
        auth (JiraOAuthAuth): OAuth authenticator.
        site_url (str): Jira site URL to locate.
    Return Value(s):
        str: The site's Atlassian Cloud ID.
    """
    if JIRA_CLOUD_ID:
        return JIRA_CLOUD_ID

    if site_url.rstrip("/") == DEFAULT_JIRA_SERVER_URL:
        return DEFAULT_JIRA_CLOUD_ID

    response = requests.get(
        OAUTH_ACCESSIBLE_RESOURCES_URL,
        auth=auth,
        timeout=OAUTH_REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    for resource in response.json():
        if resource.get("url", "").rstrip("/") == site_url.rstrip("/"):
            return resource["id"]
    raise ValueError(f"No Atlassian Cloud resource matched {site_url}. Verify OAuth client access.")


def build_jira_client(
    server_url: str,
    basic_auth: Optional[Tuple[str, str]] = None,
) -> JIRA:
    """
    Builds a Jira client using OAuth credentials when configured.

    Arg(s):
        server_url (str): Jira site URL in basic-auth mode.
        basic_auth (tuple): Optional username and API token for basic authentication.
    Return Value(s):
        JIRA: A configured Jira client.
    """
    if oauth_credentials_configured():
        oauth_auth = JiraOAuthAuth.from_env()
        cloud_id = _discover_cloud_id(oauth_auth, server_url)
        api_url = f"{OAUTH_GATEWAY_URL}/{cloud_id}"
        client = JIRA(
            options={
                "server": api_url,
                "check_update": False,
            },
            token_auth=oauth_auth.access_token(),
            get_server_info=False,
            validate=False,
        )
        # get_server_info=False leaves client.deploymentType as None, which makes
        # the jira library use Data Center identity paths (e.g. "name" instead of
        # "accountId" in current_user); we always target Atlassian Cloud here.
        client.deploymentType = "Cloud"
        client._session.auth = oauth_auth
        return client

    if basic_auth is None:
        raise ValueError("JIRA_CLIENT_ID/JIRA_CLIENT_SECRET or JIRA_TOKEN credentials are required")

    return JIRA(options={"server": server_url}, basic_auth=basic_auth)


def get_jira_browse_url(issue_key: str) -> str:
    """
    Get the full browse URL for a Jira issue.

    Arg(s):
        issue_key (str): The Jira issue key (e.g., "OCPBUGS-12345").
    Return Value(s):
        str: The full URL to the issue.
    """
    return f"{JIRA_SERVER_URL}/browse/{issue_key}"


def get_jira_api_url(endpoint: str) -> str:
    """
    Get a Jira REST API URL.

    Arg(s):
        endpoint (str): API endpoint (e.g., "issue/OCPBUGS-12345").
    Return Value(s):
        str: Full Jira REST API URL.
    """
    endpoint = endpoint.lstrip("/")
    return f"{JIRA_API_BASE}/{endpoint}"


def verify_jira_client(jira_client) -> str:
    """
    Verify a Jira client by making an authenticated API call.

    Arg(s):
        jira_client: Jira client instance.
    Return Value(s):
        str: Authenticated user identifier.
    """
    try:
        current_user = jira_client.current_user()
        LOGGER.debug("Successfully authenticated to Jira")
        return current_user
    except JIRAError as e:
        if e.status_code == 401:
            raise ValueError(
                "Jira authentication failed. Please verify JIRA_EMAIL/JIRA_TOKEN or OAuth credentials."
            ) from e
        raise
