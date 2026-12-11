import os
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import yaml

from spark_history_mcp.config.config import (
    AuthConfig,
    Config,
    ServerConfig,
    TransportSecurityConfig,
)


class TestConfig(unittest.TestCase):
    """Test cases for the Config class."""

    def setUp(self):
        """Set up test fixtures."""
        # Sample config data for testing
        self.config_data = {
            "servers": {
                "testserver": {
                    "url": "http://test-server:18080",
                    "auth": {"username": "test_user", "password": "test_pass"},
                    "default": True,
                    "verify_ssl": True,
                    "ssl_ca_cert": "/etc/ssl/custom-ca/ca-bundle.pem",
                }
            },
            "mcp": {
                "address": "test_host",
                "port": 9999,
                "transport": "streamable-http",
                "debug": False,
            },
        }

    def test_config_from_file(self):
        """Test loading configuration from a file."""
        # Create a temporary config file
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(self.config_data, temp_file)
            temp_file_path = temp_file.name

        try:
            # Load config from the file using SHS_MCP_CONFIG env var
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            # Verify the loaded configuration
            self.assertEqual(config.mcp.address, "test_host")
            self.assertEqual(config.mcp.port, 9999)
            self.assertEqual(config.mcp.transport, "streamable-http")
            self.assertFalse(config.mcp.debug)

            # Verify server config
            self.assertIn("testserver", config.servers)
            server = config.servers["testserver"]
            self.assertEqual(server.url, "http://test-server:18080")
            self.assertEqual(server.auth.username, "test_user")
            self.assertEqual(server.auth.password, "test_pass")
            self.assertTrue(server.default)
            self.assertTrue(server.verify_ssl)
            self.assertEqual(server.ssl_ca_cert, "/etc/ssl/custom-ca/ca-bundle.pem")
        finally:
            # Clean up the temporary file
            os.unlink(temp_file_path)

    def test_nonexistent_config_file(self):
        """Test behavior when explicitly specified config file doesn't exist."""
        with self.assertRaises(FileNotFoundError):
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": "nonexistent_file.yaml"}):
                Config()

    def _config_with_servers(self, servers):
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump({"servers": servers}, temp_file)
            temp_file_path = temp_file.name
        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                return Config()
        finally:
            os.unlink(temp_file_path)

    @patch.dict(
        os.environ,
        {
            # URL misspelled, so only the timeout reaches servers.prod
            "SHS_SERVERS__PROD__ULR": "http://prod:18080",
            "SHS_SERVERS__PROD__TIMEOUT": "60",
        },
    )
    def test_server_without_url_from_env_is_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            self._config_with_servers({"local": {"url": "http://localhost:18080"}})
        self.assertIn("No url set for server(s): prod", str(ctx.exception))
        self.assertIn("SHS_SERVERS__<NAME>__URL", str(ctx.exception))

    def test_server_without_url_in_yaml_is_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            self._config_with_servers({"staging": {"timeout": 10}})
        self.assertIn("No url set for server(s): staging", str(ctx.exception))

    def test_empty_or_whitespace_url_is_rejected(self):
        for url in ("", "   ", "\t\n"):
            with self.subTest(url=url):
                with self.assertRaises(ValueError) as ctx:
                    self._config_with_servers({"staging": {"url": url}})
                self.assertIn("No url set for server(s): staging", str(ctx.exception))

    def test_emr_server_without_url_is_allowed(self):
        arn = "arn:aws:emr:us-east-1:123:cluster/j-ABC"
        config = self._config_with_servers({"emr": {"emr_cluster_arn": arn}})
        self.assertIsNone(config.servers["emr"].url)
        self.assertEqual(config.servers["emr"].emr_cluster_arn, arn)

    @patch.dict(
        os.environ,
        {
            "SHS_MCP__ADDRESS": "env_host",
            "SHS_MCP__PORT": "8888",
            "SHS_MCP__DEBUG": "true",
            "SHS_SERVERS__ENVSERVER__URL": "http://env-server:18080",
            "SHS_SERVERS__ENVSERVER__AUTH__USERNAME": "env_user",
            "SHS_SERVERS__ENVSERVER__AUTH__PASSWORD": "env_pass",
            "SHS_SERVERS__ENVSERVER__DEFAULT": "true",
        },
    )
    def test_config_from_env_vars(self):
        """Test loading configuration from environment variables.

        Nesting levels are separated by a double underscore (``__``), so
        ``SHS_SERVERS__ENVSERVER__URL`` maps to ``servers.envserver.url``.
        Because ``__`` (not a single ``_``) delimits levels, both field names
        and server names may themselves contain single underscores.
        """
        # Create minimal config with empty servers dict to be populated from env
        minimal_config = {"servers": {}}

        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(minimal_config, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            # Verify MCP config from env vars
            self.assertEqual(config.mcp.address, "env_host")
            self.assertEqual(config.mcp.port, "8888")
            self.assertTrue(config.mcp.debug)

            # Verify server config from env vars
            self.assertIn("envserver", config.servers)
            server = config.servers["envserver"]
            self.assertEqual(server.url, "http://env-server:18080")
            self.assertEqual(server.auth.username, "env_user")
            self.assertEqual(server.auth.password, "env_pass")
            self.assertTrue(server.default)
        finally:
            os.unlink(temp_file_path)

    @patch.dict(
        os.environ,
        {
            "SHS_SERVERS__MY_PROD_SERVER__URL": "http://prod-server:18080",
            "SHS_SERVERS__MY_PROD_SERVER__AUTH__USERNAME": "prod_user",
            "SHS_SERVERS__MY_PROD_SERVER__VERIFY_SSL": "false",
            "SHS_SERVERS__MY_PROD_SERVER__SSL_CA_CERT": "/etc/ssl/custom-ca/ca-bundle.pem",
            "SHS_SERVERS__MY_PROD_SERVER__EMR_CLUSTER_ARN": "arn:aws:emr:us-east-1:123:cluster/j-ABC",
            "SHS_SERVERS__MY_PROD_SERVER__DEFAULT": "true",
        },
    )
    def test_env_vars_server_name_with_underscores(self):
        """Server names and underscore-containing fields resolve via the ``__`` delimiter.

        This is the primary benefit of using ``__`` instead of ``_``:
        ``SHS_SERVERS__MY_PROD_SERVER__URL`` unambiguously maps to
        ``servers.my_prod_server.url`` even though both the server name
        (``my_prod_server``) and the fields (``verify_ssl``,
        ``emr_cluster_arn``) contain single underscores.
        """
        minimal_config = {"servers": {}}

        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(minimal_config, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            self.assertIn("my_prod_server", config.servers)
            server = config.servers["my_prod_server"]
            self.assertEqual(server.url, "http://prod-server:18080")
            self.assertEqual(server.auth.username, "prod_user")
            self.assertFalse(server.verify_ssl)
            self.assertEqual(server.ssl_ca_cert, "/etc/ssl/custom-ca/ca-bundle.pem")
            self.assertEqual(
                server.emr_cluster_arn, "arn:aws:emr:us-east-1:123:cluster/j-ABC"
            )
            self.assertTrue(server.default)
        finally:
            os.unlink(temp_file_path)

    def test_connect_retries_default(self):
        self.assertEqual(ServerConfig(url="http://test:18080").connect_retries, 3)

    def test_connect_retries_from_file(self):
        self.config_data["servers"]["testserver"]["connect_retries"] = 5
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(self.config_data, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            self.assertEqual(config.servers["testserver"].connect_retries, 5)
        finally:
            os.unlink(temp_file_path)

    @patch.dict(
        os.environ,
        {
            "SHS_SERVERS__ENVSERVER__URL": "http://env-server:18080",
            "SHS_SERVERS__ENVSERVER__CONNECT_RETRIES": "1",
        },
    )
    def test_connect_retries_from_env_vars(self):
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump({"servers": {}}, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            self.assertEqual(config.servers["envserver"].connect_retries, 1)
        finally:
            os.unlink(temp_file_path)

    @patch.dict(
        os.environ,
        {
            "SHS_MCP__ADDRESS": "override_host",
            "SHS_MCP__PORT": "7777",
            "SHS_SERVERS__TESTSERVER__URL": "http://override-server:18080",
            "SHS_SERVERS__TESTSERVER__AUTH__USERNAME": "override_user",
        },
    )
    def test_env_vars_override_file_config(self):
        """Test that environment variables take precedence over file configuration."""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(self.config_data, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            # Verify that env vars override file config
            self.assertEqual(config.mcp.address, "override_host")
            self.assertEqual(config.mcp.port, "7777")

            # Verify that server config is overridden
            server = config.servers["testserver"]
            self.assertEqual(server.url, "http://override-server:18080")
            self.assertEqual(server.auth.username, "override_user")

            # Password should still be from file as it wasn't overridden
            self.assertEqual(server.auth.password, "test_pass")
        finally:
            os.unlink(temp_file_path)

    def test_default_values(self):
        """Test that default values are set correctly when not specified."""
        minimal_config = {"servers": {"minimal": {"url": "http://minimal:18080"}}}

        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(minimal_config, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            # Check MCP defaults
            self.assertEqual(config.mcp.address, "localhost")
            self.assertEqual(config.mcp.port, "18888")
            self.assertFalse(config.mcp.debug)

            # Check server defaults
            server = config.servers["minimal"]
            self.assertEqual(server.url, "http://minimal:18080")
            self.assertFalse(server.default)
            self.assertTrue(server.verify_ssl)
            self.assertIsNone(server.emr_cluster_arn)
            self.assertIsNotNone(server.auth)
            self.assertIsNone(server.auth.username)
            self.assertIsNone(server.auth.password)
            self.assertIsNone(server.auth.token)
        finally:
            os.unlink(temp_file_path)

    @patch.dict(
        os.environ,
        {
            "USERNAME": "ambient_user",
            "PASSWORD": "ambient_pass",
            "TOKEN": "ambient_token",
        },
    )
    def test_ambient_env_vars_do_not_leak_into_auth(self):
        """Unprefixed ambient env vars must not become server credentials.

        Credentials are read only from the namespaced
        ``SHS_SERVERS__<name>__AUTH__*`` environment variables and YAML. The
        ambient ``USERNAME`` (always set on Windows), ``PASSWORD`` and
        ``TOKEN`` variables must not leak into the default auth config.
        """
        minimal_config = {"servers": {"minimal": {"url": "http://minimal:18080"}}}

        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(minimal_config, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            server = config.servers["minimal"]
            self.assertIsNone(server.auth.username)
            self.assertIsNone(server.auth.password)
            self.assertIsNone(server.auth.token)
        finally:
            os.unlink(temp_file_path)

    def test_model_serialization(self):
        """Test that models serialize correctly, especially with excluded fields."""
        auth = AuthConfig(username="test_user", password="")
        server = ServerConfig(url="http://test:18080", auth=auth)

        # auth is declared with exclude=True, so it must not appear in a dump.
        server_dict = server.model_dump()
        self.assertNotIn("auth", server_dict)

        # Explicitly excluding it as well keeps it absent.
        server_dict = server.model_dump(exclude={"auth"})
        self.assertNotIn("auth", server_dict)


class TestTransportSecurityConfig(unittest.TestCase):
    """Test cases for TransportSecurityConfig.

    See: https://github.com/modelcontextprotocol/python-sdk/issues/1798
    """

    def test_transport_security_default_values(self):
        """Test that transport security defaults are set correctly."""
        ts_config = TransportSecurityConfig()

        # Default should be disabled for backwards compatibility
        self.assertFalse(ts_config.enable_dns_rebinding_protection)
        self.assertEqual(ts_config.allowed_hosts, [])
        self.assertEqual(ts_config.allowed_origins, [])

    def test_transport_security_from_yaml(self):
        """Test loading transport security from YAML config."""
        config_data = {
            "servers": {"local": {"url": "http://localhost:18080", "default": True}},
            "mcp": {
                "transports": ["streamable-http"],
                "port": "18888",
                "transport_security": {
                    "enable_dns_rebinding_protection": True,
                    "allowed_hosts": ["localhost:*", "127.0.0.1:*", "my-gateway:*"],
                    "allowed_origins": ["http://localhost:*", "http://127.0.0.1:*"],
                },
            },
        }

        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(config_data, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            # Verify transport security config
            ts = config.mcp.transport_security
            self.assertIsNotNone(ts)
            self.assertTrue(ts.enable_dns_rebinding_protection)
            self.assertEqual(
                ts.allowed_hosts, ["localhost:*", "127.0.0.1:*", "my-gateway:*"]
            )
            self.assertEqual(
                ts.allowed_origins, ["http://localhost:*", "http://127.0.0.1:*"]
            )
        finally:
            os.unlink(temp_file_path)

    def test_transport_security_disabled_in_yaml(self):
        """Test explicitly disabling transport security in YAML."""
        config_data = {
            "servers": {"local": {"url": "http://localhost:18080", "default": True}},
            "mcp": {
                "transports": ["streamable-http"],
                "transport_security": {
                    "enable_dns_rebinding_protection": False,
                },
            },
        }

        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(config_data, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            ts = config.mcp.transport_security
            self.assertIsNotNone(ts)
            self.assertFalse(ts.enable_dns_rebinding_protection)
        finally:
            os.unlink(temp_file_path)

    def test_transport_security_default_when_not_specified(self):
        """Transport security is None when not specified (disabled by default)."""
        config_data = {
            "servers": {"local": {"url": "http://localhost:18080", "default": True}},
            "mcp": {"transports": ["streamable-http"]},
        }

        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(config_data, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            # Not configured -> None; app.run() then leaves the MCP library
            # defaults in place (DNS rebinding protection off).
            self.assertIsNone(config.mcp.transport_security)
        finally:
            os.unlink(temp_file_path)

    def test_transport_security_integration_with_mcp_library(self):
        """Test that transport security config integrates with MCP library."""
        from mcp.server.transport_security import TransportSecuritySettings

        # Create config with transport security enabled
        ts_config = TransportSecurityConfig(
            enable_dns_rebinding_protection=True,
            allowed_hosts=["localhost:*", "127.0.0.1:*"],
            allowed_origins=["http://localhost:*"],
        )

        # Convert to MCP library's TransportSecuritySettings
        ts_settings = TransportSecuritySettings(
            enable_dns_rebinding_protection=ts_config.enable_dns_rebinding_protection,
            allowed_hosts=ts_config.allowed_hosts,
            allowed_origins=ts_config.allowed_origins,
        )

        # Verify the settings are correctly transferred
        self.assertTrue(ts_settings.enable_dns_rebinding_protection)
        self.assertEqual(ts_settings.allowed_hosts, ["localhost:*", "127.0.0.1:*"])
        self.assertEqual(ts_settings.allowed_origins, ["http://localhost:*"])

    def test_transport_security_partial_config(self):
        """Test transport security with partial configuration."""
        config_data = {
            "servers": {"local": {"url": "http://localhost:18080", "default": True}},
            "mcp": {
                "transports": ["streamable-http"],
                "transport_security": {
                    "enable_dns_rebinding_protection": True,
                    # Only specifying allowed_hosts, not allowed_origins
                    "allowed_hosts": ["localhost:*"],
                },
            },
        }

        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(config_data, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            ts = config.mcp.transport_security
            self.assertTrue(ts.enable_dns_rebinding_protection)
            self.assertEqual(ts.allowed_hosts, ["localhost:*"])
            # allowed_origins should default to empty list
            self.assertEqual(ts.allowed_origins, [])
        finally:
            os.unlink(temp_file_path)

    def test_transport_security_wildcard_patterns(self):
        """Test various wildcard patterns for hosts and origins."""
        ts_config = TransportSecurityConfig(
            enable_dns_rebinding_protection=True,
            allowed_hosts=[
                "localhost:*",
                "127.0.0.1:*",
                "192.168.1.100:*",
                "my-gateway.example.com:*",
                "internal-service:8080",  # Specific port
            ],
            allowed_origins=[
                "http://localhost:*",
                "https://localhost:*",
                "http://127.0.0.1:*",
                "https://my-gateway.example.com:*",
                "http://internal-service:8080",  # Specific port
            ],
        )

        # Verify all patterns are stored correctly
        self.assertEqual(len(ts_config.allowed_hosts), 5)
        self.assertEqual(len(ts_config.allowed_origins), 5)
        self.assertIn("localhost:*", ts_config.allowed_hosts)
        self.assertIn("internal-service:8080", ts_config.allowed_hosts)
        self.assertIn("http://localhost:*", ts_config.allowed_origins)
        self.assertIn("https://localhost:*", ts_config.allowed_origins)


class TestAppTransportSecurityIntegration(unittest.TestCase):
    """Test app.py integration with transport security settings."""

    @staticmethod
    def _config(mcp_section):
        """Load a Config from a temporary YAML file (no ./config.yaml)."""
        data = {
            "servers": {"local": {"url": "http://localhost:18080"}},
            "mcp": mcp_section,
        }
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".yaml", delete=False
        ) as temp_file:
            yaml.dump(data, temp_file)
        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file.name}):
                return Config()
        finally:
            os.unlink(temp_file.name)

    def test_app_run_configures_transport_security(self):
        """Test that app.run() correctly configures transport security."""
        from spark_history_mcp.core.app import _transport_security

        config_data = {
            "servers": {"local": {"url": "http://localhost:18080", "default": True}},
            "mcp": {
                "transports": ["streamable-http"],
                "port": "18888",
                "address": "localhost",
                "debug": False,
                "transport_security": {
                    "enable_dns_rebinding_protection": True,
                    "allowed_hosts": ["localhost:*", "test-gateway:*"],
                    "allowed_origins": ["http://localhost:*"],
                },
            },
        }

        with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
            yaml.dump(config_data, temp_file)
            temp_file_path = temp_file.name

        try:
            with patch.dict(os.environ, {"SHS_MCP_CONFIG": temp_file_path}):
                config = Config()

            # run() passes this value to mcp.run(transport_security=...).
            ts = _transport_security(config)
            self.assertTrue(ts.enable_dns_rebinding_protection)
            self.assertEqual(ts.allowed_hosts, ["localhost:*", "test-gateway:*"])
            self.assertEqual(ts.allowed_origins, ["http://localhost:*"])
        finally:
            os.unlink(temp_file_path)

    def test_app_run_default_transport_security(self):
        """Without transport_security, keep the localhost allowlist, also on 0.0.0.0."""
        from spark_history_mcp.core.app import _transport_security

        config = self._config({"address": "0.0.0.0"})  # noqa: S104
        ts = _transport_security(config)
        self.assertTrue(ts.enable_dns_rebinding_protection)
        self.assertEqual(ts.allowed_hosts, ["127.0.0.1:*", "localhost:*", "[::1]:*"])
        self.assertEqual(
            ts.allowed_origins,
            ["http://127.0.0.1:*", "http://localhost:*", "http://[::1]:*"],
        )

    def test_app_run_passes_transport_settings_to_sdk(self):
        """run() passes host, port and transport security to MCPServer.run()."""
        from spark_history_mcp.core import app

        config = self._config(
            {"transport": "streamable-http", "address": "0.0.0.0"}  # noqa: S104
        )
        with (
            # No AWS credentials: run() must not register the AWS tools.
            patch(
                "boto3.Session",
                return_value=MagicMock(**{"get_credentials.return_value": None}),
            ),
            patch.object(app.mcp, "run") as mock_run,
        ):
            app.run(config)
        mock_run.assert_called_once_with(
            transport="streamable-http",
            host="0.0.0.0",  # noqa: S104
            port=18888,
            transport_security=app._transport_security(config),
        )

    def test_app_run_stdio_has_no_http_settings(self):
        """For stdio, run() passes no HTTP settings (the SDK rejects them)."""
        from spark_history_mcp.core import app

        config = self._config({"transport": "stdio"})
        with (
            # No AWS credentials: run() must not register the AWS tools.
            patch(
                "boto3.Session",
                return_value=MagicMock(**{"get_credentials.return_value": None}),
            ),
            patch.object(app.mcp, "run") as mock_run,
        ):
            app.run(config)
        mock_run.assert_called_once_with(transport="stdio")
