"""Tests for cross-server application discovery and its cache."""

from unittest.mock import MagicMock, patch

import pytest
import urllib3

from spark_history_mcp.api_client.exceptions import ApiException, NotFoundException
from spark_history_mcp.utils.utils import ApplicationDiscovery, check_failure_reason


def _not_found(*_args, **_kwargs):
    raise NotFoundException(status=404, reason="Not Found")


def _client(has_app: bool) -> MagicMock:
    client = MagicMock()
    if not has_app:
        client.get_application.side_effect = _not_found
    return client


def test_finds_application_on_every_server_that_has_it():
    discovery = ApplicationDiscovery(
        {"a": _client(False), "b": _client(True), "c": _client(True)}
    )

    assert discovery.find_application_servers("app-1") == ["b", "c"]


def test_hit_is_cached_until_ttl_expires():
    client = _client(True)
    discovery = ApplicationDiscovery({"local": client}, ttl=300)

    with patch("spark_history_mcp.utils.utils.time.time", return_value=1000.0):
        assert discovery.find_application_servers("app-1") == ["local"]
        assert discovery.find_application_servers("app-1") == ["local"]
    assert client.get_application.call_count == 1

    with patch("spark_history_mcp.utils.utils.time.time", return_value=1301.0):
        assert discovery.find_application_servers("app-1") == ["local"]
    assert client.get_application.call_count == 2


def test_miss_is_not_cached():
    """An app the server has not loaded yet is found as soon as it appears."""
    client = _client(False)
    discovery = ApplicationDiscovery({"local": client})

    with pytest.raises(ValueError, match="not found on any server"):
        discovery.get_client_for_app("app-1")

    client.get_application.side_effect = None
    found, server_name = discovery.get_client_for_app("app-1")

    assert (found, server_name) == (client, "local")
    assert client.get_application.call_count == 2


def test_unreachable_server_is_not_cached_as_missing():
    client = MagicMock()
    client.get_application.side_effect = ConnectionError("connection refused")
    discovery = ApplicationDiscovery({"local": client})

    assert discovery.find_application_servers("app-1") == []

    client.get_application.side_effect = None
    assert discovery.find_application_servers("app-1") == ["local"]


def test_expired_hit_is_dropped_when_app_is_gone():
    client = _client(True)
    discovery = ApplicationDiscovery({"local": client}, ttl=300)

    with patch("spark_history_mcp.utils.utils.time.time", return_value=1000.0):
        assert discovery.find_application_servers("app-1") == ["local"]

    client.get_application.side_effect = _not_found
    with patch("spark_history_mcp.utils.utils.time.time", return_value=1301.0):
        assert discovery.find_application_servers("app-1") == []

    assert "app-1" not in discovery._cache


def test_unchecked_server_makes_existence_unknown_not_missing():
    """An agent must not be told the app id is wrong when a server is down."""
    down = MagicMock()
    down.get_application.side_effect = ConnectionError("connection refused")
    forbidden = MagicMock()
    forbidden.get_application.side_effect = ApiException(status=403, reason="Forbidden")
    discovery = ApplicationDiscovery(
        {"missing": _client(False), "prod": down, "emr": forbidden}
    )

    with pytest.raises(ValueError) as exc_info:
        discovery.get_client_for_app("app-1")

    assert str(exc_info.value) == (
        "Could not determine whether application 'app-1' exists. "
        "Could not check 2 servers: 'prod': connection failed; 'emr': HTTP 403 Forbidden"
    )


def test_unchecked_server_list_is_capped():
    down = MagicMock()
    down.get_application.side_effect = ConnectionError("connection refused")
    discovery = ApplicationDiscovery({f"s{i}": down for i in range(8)})

    with pytest.raises(ValueError) as exc_info:
        discovery.get_client_for_app("app-1")

    assert str(exc_info.value) == (
        "Could not determine whether application 'app-1' exists. "
        "Could not check 8 servers: 's0': connection failed; 's1': connection failed; "
        "'s2': connection failed; 's3': connection failed; 's4': connection failed; "
        "and 3 more"
    )


_POOL = urllib3.HTTPConnectionPool("localhost", 18080)


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (
            ApiException(status=500, reason="Internal Server Error"),
            "HTTP 500 Internal Server Error",
        ),
        (ApiException(status=401, reason="Unauthorized"), "HTTP 401 Unauthorized"),
        (ApiException(status=502, reason="x" * 500), "HTTP 502 Bad Gateway"),
        (ApiException(status=599, reason="x" * 500), "HTTP 599"),
        (ApiException(status=0, reason="SSLError\n" + "x" * 500), "request failed"),
        # NewConnectionError subclasses ConnectTimeoutError: a refused
        # connection must not be reported as a timeout.
        (
            urllib3.exceptions.MaxRetryError(
                _POOL, "/api", urllib3.exceptions.NewConnectionError(_POOL, "refused")
            ),
            "connection failed",
        ),
        (
            urllib3.exceptions.MaxRetryError(
                _POOL,
                "/api",
                urllib3.exceptions.ReadTimeoutError(_POOL, "/api", "read timed out"),
            ),
            "timed out",
        ),
        (TimeoutError(), "timed out"),
        (RuntimeError("boom"), "RuntimeError"),
    ],
)
def test_check_failure_reason_is_short(error, reason):
    assert check_failure_reason(error) == reason


def test_app_on_one_server_is_found_while_another_is_down():
    down = MagicMock()
    down.get_application.side_effect = ConnectionError("connection refused")
    up = _client(True)
    discovery = ApplicationDiscovery({"down": down, "up": up})

    assert discovery.get_client_for_app("app-1") == (up, "up")
