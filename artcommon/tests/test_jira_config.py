#!/usr/bin/env python3

"""
Tests for centralized JIRA configuration module.
"""

import os
import unittest
from unittest.mock import Mock, patch

from artcommonlib import jira_config


class TestJiraConfig(unittest.TestCase):
    """
    Test the centralized JIRA configuration module.
    """

    def test_oauth_credentials_configured(self):
        """
        Test that OAuth mode is selected when client credentials are configured.
        """

        env = {"JIRA_CLIENT_ID": "client-id", "JIRA_CLIENT_SECRET": "client-secret"}
        with patch.dict(os.environ, env):
            self.assertTrue(jira_config.oauth_credentials_configured())

        with patch.dict(os.environ, {"JIRA_CLIENT_ID": "", "JIRA_CLIENT_SECRET": ""}):
            self.assertFalse(jira_config.oauth_credentials_configured())

        # only one of the two credentials configured must not select OAuth
        with patch.dict(os.environ, {"JIRA_CLIENT_ID": "", "JIRA_CLIENT_SECRET": "client-secret"}):
            self.assertFalse(jira_config.oauth_credentials_configured())
        with patch.dict(os.environ, {"JIRA_CLIENT_ID": "client-id", "JIRA_CLIENT_SECRET": ""}):
            self.assertFalse(jira_config.oauth_credentials_configured())

    def test_oauth_authorization_adds_bearer_header(self):
        """
        Test that the OAuth authenticator mints and injects a Bearer token.
        """

        response = Mock()
        response.json.return_value = {"access_token": "token", "expires_in": 3600}
        response.raise_for_status.return_value = None
        request = Mock()
        request.headers = {}
        auth = jira_config.JiraOAuthAuth("client-id", "client-secret")

        with patch.object(jira_config.requests, "post", return_value=response):
            request = auth(request)

        self.assertEqual(request.headers["Authorization"], "Bearer token")

    def test_oauth_access_token_refreshes_after_expiry(self):
        """
        Test that expired OAuth access tokens are refreshed automatically.
        """

        first_response = Mock()
        first_response.json.return_value = {"access_token": "first-token", "expires_in": 0}
        first_response.raise_for_status.return_value = None
        second_response = Mock()
        second_response.json.return_value = {"access_token": "second-token", "expires_in": 3600}
        second_response.raise_for_status.return_value = None
        auth = jira_config.JiraOAuthAuth("client-id", "client-secret")

        with (
            patch.object(jira_config.requests, "post", side_effect=[first_response, second_response]),
            patch.object(jira_config.time, "time", return_value=100.0),
        ):
            self.assertEqual(auth.access_token(), "first-token")
            self.assertEqual(auth.access_token(), "second-token")

    def test_build_jira_client_uses_oauth_gateway(self):
        """
        Test that OAuth clients are routed through the Atlassian API gateway.
        """

        env = {"JIRA_CLIENT_ID": "client-id", "JIRA_CLIENT_SECRET": "client-secret"}
        mock_client = Mock()
        mock_auth = Mock()
        mock_auth.access_token.return_value = "token"

        with (
            patch.dict(os.environ, env),
            patch.object(jira_config, "JIRA_CLOUD_ID", None),
            patch.object(jira_config.JiraOAuthAuth, "from_env", return_value=mock_auth),
            patch.object(jira_config, "_discover_cloud_id", return_value="cloud-id") as discover_cloud_id,
            patch.object(jira_config, "JIRA", return_value=mock_client) as jira,
        ):
            client = jira_config.build_jira_client("https://redhat.atlassian.net")

        self.assertEqual(client, mock_client)
        discover_cloud_id.assert_called_once_with(mock_auth, "https://redhat.atlassian.net")
        jira.assert_called_once_with(
            options={"server": "https://api.atlassian.com/ex/jira/cloud-id", "check_update": False},
            token_auth="token",
            get_server_info=False,
            validate=False,
        )
        self.assertEqual(mock_client._session.auth, mock_auth)
        self.assertEqual(mock_client.deploymentType, "Cloud")

    def test_build_jira_client_uses_basic_auth(self):
        """
        Test that the original API-token basic-auth path is preserved.
        """

        basic_auth = ("user@example.com", "token")
        with (
            patch.object(jira_config, "oauth_credentials_configured", return_value=False),
            patch.object(jira_config, "JIRA") as jira,
        ):
            client = jira_config.build_jira_client("https://redhat.atlassian.net", basic_auth=basic_auth)

        self.assertEqual(client, jira.return_value)
        jira.assert_called_once_with(
            options={"server": "https://redhat.atlassian.net"},
            basic_auth=basic_auth,
        )

    def test_default_jira_server_url(self):
        """
        Test that the default JIRA server URL is set correctly.
        """
        # When JIRA_SERVER_URL env var is not set, should use default (hardcoded, not from bug.yml)
        self.assertEqual(jira_config.DEFAULT_JIRA_SERVER_URL, "https://redhat.atlassian.net")

    def test_jira_api_field_url(self):
        """
        Test that JIRA API field URL is constructed correctly.
        """
        # Should be based on JIRA_SERVER_URL
        self.assertTrue(jira_config.JIRA_API_FIELD.endswith("/rest/api/2/field"))

    def test_jira_domain_name(self):
        """
        Test that JIRA domain name is extracted correctly.
        """
        # Should strip protocol and trailing slash
        self.assertNotIn("https://", jira_config.JIRA_DOMAIN_NAME)
        self.assertNotIn("http://", jira_config.JIRA_DOMAIN_NAME)
        self.assertFalse(jira_config.JIRA_DOMAIN_NAME.endswith("/"))

    def test_get_jira_browse_url(self):
        """
        Test browse URL generation.
        """
        issue_key = "OCPBUGS-12345"
        browse_url = jira_config.get_jira_browse_url(issue_key)

        # Should contain the issue key
        self.assertIn(issue_key, browse_url)
        # Should contain /browse/
        self.assertIn("/browse/", browse_url)
        # Should start with the server URL
        self.assertTrue(browse_url.startswith(jira_config.JIRA_SERVER_URL))

    def test_get_jira_api_url(self):
        """
        Test API URL generation.
        """
        endpoint = "issue/OCPBUGS-12345"
        api_url = jira_config.get_jira_api_url(endpoint)

        # Should contain the endpoint
        self.assertIn("OCPBUGS-12345", api_url)
        # Should contain /rest/api/2/
        self.assertIn("/rest/api/2/", api_url)
        # Should start with the server URL
        self.assertTrue(api_url.startswith(jira_config.JIRA_SERVER_URL))

    def test_get_jira_api_url_strips_leading_slash(self):
        """
        Test that API URL generation handles leading slashes correctly.
        """
        # Both forms should produce the same result
        url1 = jira_config.get_jira_api_url("issue/OCPBUGS-123")
        url2 = jira_config.get_jira_api_url("/issue/OCPBUGS-123")

        self.assertEqual(url1, url2)

    def test_jira_security_allowlist(self):
        """
        Test that security allowlist contains expected values.
        """
        expected_security_levels = {
            "Red Hat Employee",
            "Restricted",
            "Red Hat Partner",
            "Red Hat Engineering Authorized",
            "Embargoed Security Issue",
        }

        self.assertEqual(jira_config.JIRA_SECURITY_ALLOWLIST, expected_security_levels)

    def test_env_var_override(self):
        """
        Test that JIRA_SERVER_URL environment variable can override the default.
        """
        # Note: This test verifies the module respects environment variables
        # The actual override happens at module import time, so we can only
        # check if the environment variable is being read

        # Save original value
        original_env = os.environ.get("JIRA_SERVER_URL")

        try:
            # Set a custom value
            test_url = "https://test.atlassian.net"
            os.environ["JIRA_SERVER_URL"] = test_url

            # Reload the module to pick up the env var
            import importlib

            importlib.reload(jira_config)

            # Should now use the custom URL
            self.assertEqual(jira_config.JIRA_SERVER_URL, test_url)

        finally:
            # Restore original value
            if original_env is not None:
                os.environ["JIRA_SERVER_URL"] = original_env
            elif "JIRA_SERVER_URL" in os.environ:
                del os.environ["JIRA_SERVER_URL"]

            # Reload module to restore original state
            import importlib

            importlib.reload(jira_config)

    def test_verify_jira_client_success(self):
        """
        Test that verify_jira_client returns username on success.
        """
        # Create a mock JIRA client that succeeds
        mock_client = Mock()
        mock_client.current_user.return_value = "test-user@redhat.com"

        result = jira_config.verify_jira_client(mock_client)

        self.assertEqual(result, "test-user@redhat.com")
        mock_client.current_user.assert_called_once()

    def test_verify_jira_client_auth_failure(self):
        """
        Test that verify_jira_client raises ValueError on 401 error.
        """
        from jira import JIRAError

        # Create a mock JIRA client that returns 401
        mock_client = Mock()
        mock_error = JIRAError(status_code=401, text="Unauthorized")
        mock_client.current_user.side_effect = mock_error

        with self.assertRaises(ValueError) as context:
            jira_config.verify_jira_client(mock_client)

        error_message = str(context.exception)
        self.assertIn("Please verify JIRA_EMAIL/JIRA_TOKEN or OAuth credentials.", error_message)

    def test_verify_jira_client_other_error(self):
        """
        Test that verify_jira_client re-raises non-401 JIRA errors.
        """
        from jira import JIRAError

        # Create a mock JIRA client that returns 500
        mock_client = Mock()
        mock_error = JIRAError(status_code=500, text="Internal Server Error")
        mock_client.current_user.side_effect = mock_error

        with self.assertRaises(JIRAError) as context:
            jira_config.verify_jira_client(mock_client)

        # Should re-raise the original error
        self.assertEqual(context.exception.status_code, 500)

    def test_verify_jira_client_chains_exception(self):
        """
        Test that ValueError chains the original JIRAError as __cause__.
        """
        from jira import JIRAError

        mock_client = Mock()
        mock_error = JIRAError(status_code=401, text="Unauthorized")
        mock_client.current_user.side_effect = mock_error

        with self.assertRaises(ValueError) as context:
            jira_config.verify_jira_client(mock_client)

        # Should chain the original exception
        self.assertIsInstance(context.exception.__cause__, JIRAError)
        self.assertEqual(context.exception.__cause__.status_code, 401)


if __name__ == "__main__":
    unittest.main()
