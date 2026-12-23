"""Unit tests for EMR persistent UI cookie re-authentication."""

import unittest
from unittest.mock import MagicMock, call

from spark_history_mcp.api.emr_persistent_ui_client import EMRPersistentUIClient
from spark_history_mcp.config.config import ServerConfig
from spark_history_mcp.core.app import _emr_cookie_reauth


class TestEMRCookieReauth(unittest.TestCase):
    def test_reauth_fetches_fresh_presigned_url_before_session_setup(self):
        emr_client = MagicMock(spec=EMRPersistentUIClient)
        emr_client.cookie_header.return_value = "session=fresh"

        cookie = _emr_cookie_reauth(emr_client)

        self.assertEqual(cookie, "session=fresh")
        self.assertEqual(
            emr_client.mock_calls,
            [
                call.get_presigned_url(),
                call.setup_http_session(),
                call.cookie_header(),
            ],
        )

    def test_setup_http_session_clears_stale_cookies_before_request(self):
        arn = "arn:aws:elasticmapreduce:us-east-1:123456789012:cluster/j-2AXXXXXXGAPLF"
        client = EMRPersistentUIClient(ServerConfig(emr_cluster_arn=arn))
        client.presigned_url = "https://example.com/presigned"
        client.session.cookies.set("stale_cookie", "expired")

        def fake_get(url, timeout, allow_redirects):
            self.assertEqual(len(client.session.cookies), 0)
            client.session.cookies.set("fresh_cookie", "valid")
            response = MagicMock()
            response.raise_for_status.return_value = None
            return response

        client.session.get = MagicMock(side_effect=fake_get)

        client.setup_http_session()

        self.assertEqual(client.cookie_header(), "fresh_cookie=valid")
