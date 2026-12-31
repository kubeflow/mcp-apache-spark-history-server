import socket
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

from urllib3.exceptions import (
    MaxRetryError,
    NewConnectionError,
    ReadTimeoutError,
)

from spark_history_mcp.api.spark_client import SparkRestClient
from spark_history_mcp.api_client.exceptions import (
    ForbiddenException,
    NotFoundException,
    UnauthorizedException,
)
from spark_history_mcp.api_client.models.application import Application
from spark_history_mcp.api_client.models.application_attempt import ApplicationAttempt
from spark_history_mcp.api_client.models.executor import Executor
from spark_history_mcp.api_client.models.job import Job
from spark_history_mcp.api_client.models.rdd_storage_info import RDDStorageInfo
from spark_history_mcp.api_client.models.sql_execution import SQLExecution
from spark_history_mcp.api_client.models.version import Version
from spark_history_mcp.config.config import ServerConfig


def _make_jobs(count):
    return [Job(jobId=i, name=f"job-{i}", status="SUCCEEDED") for i in range(count)]


def _make_executors(count):
    return [Executor(id=str(i), isActive=True) for i in range(count)]


class TestAppPath(unittest.TestCase):
    def test_no_attempt(self):
        self.assertEqual(SparkRestClient._app_path("app-1"), "app-1")
        self.assertEqual(SparkRestClient._app_path("app-1", None), "app-1")

    def test_with_attempt(self):
        self.assertEqual(SparkRestClient._app_path("app-1", "2"), "app-1/2")


class TestSparkRestClient(unittest.TestCase):
    """All calls go through the generated DefaultApi (single transport)."""

    def setUp(self):
        self.server_config = ServerConfig(url="http://spark-history-server:18080")
        self.client = SparkRestClient(self.server_config)
        self.mock_api = MagicMock()
        self.client._api = self.mock_api
        self.timeout = self.client.timeout

    def test_base_url(self):
        self.assertEqual(
            self.client.base_url, "http://spark-history-server:18080/api/v1"
        )

    def test_path_params_keep_slash(self):
        """The composite app id must not be percent-encoded by the client."""
        api = self.client._build_api_client()
        self.assertEqual(api.api_client.configuration.safe_chars_for_path_param, "/")

    def test_requests_library_not_used(self):
        """The facade no longer depends on requests (urllib3 everywhere)."""
        import spark_history_mcp.api.spark_client as module

        self.assertFalse(hasattr(module, "requests"))

    def test_list_applications_passes_single_status_and_timeout(self):
        apps = [Application(id="app-1", name="Test App")]
        self.mock_api.list_applications.return_value = apps

        result = self.client.list_applications(status=["COMPLETED"], limit=10)

        self.assertEqual(result, apps)
        self.mock_api.list_applications.assert_called_once_with(
            status="COMPLETED",
            min_date=None,
            max_date=None,
            min_end_date=None,
            max_end_date=None,
            limit=10,
            _request_timeout=self.timeout,
        )

    def test_list_applications_running_and_completed_sends_no_status(self):
        # The History Server returns every app for both states, same as no
        # filter. Sending only the first one would drop the other state.
        for status in (
            ["running", "completed"],
            ["completed", "running"],
            ["RUNNING", "completed", "Completed"],
        ):
            with self.subTest(status=status):
                self.mock_api.list_applications.reset_mock()
                self.client.list_applications(status=status)
                self.assertIsNone(
                    self.mock_api.list_applications.call_args.kwargs["status"]
                )

    def test_list_applications_repeated_status_is_sent_once(self):
        self.client.list_applications(status=["running", "RUNNING"])
        self.assertEqual(
            self.mock_api.list_applications.call_args.kwargs["status"], "running"
        )

    def test_get_application(self):
        app = Application(id="app-1", name="Test App")
        self.mock_api.get_application.return_value = app

        self.assertEqual(self.client.get_application("app-1"), app)
        self.mock_api.get_application.assert_called_once_with(
            "app-1", _request_timeout=self.timeout
        )

    def test_get_spark_version(self):
        version = Version(spark="4.0.0")
        self.mock_api.get_version.return_value = version

        self.assertEqual(self.client.get_spark_version(), version)
        self.mock_api.get_version.assert_called_once_with(_request_timeout=self.timeout)

    def test_get_job_details_uses_attempt_path(self):
        job = Job(jobId=7, name="train", status="SUCCEEDED")
        self.mock_api.get_job.return_value = job

        self.assertEqual(self.client.get_job_details("app-1", 7, "2"), job)
        self.mock_api.get_job.assert_called_once_with(
            "app-1/2", 7, _request_timeout=self.timeout
        )

    def test_list_jobs_plain_app_path(self):
        self.mock_api.list_jobs.return_value = _make_jobs(2)

        self.client.list_jobs("app-123")

        self.mock_api.list_jobs.assert_called_once_with(
            "app-123", _request_timeout=self.timeout
        )

    def test_list_jobs_composite_app_path(self):
        self.mock_api.list_jobs.return_value = _make_jobs(2)

        self.client.list_jobs("app-123", app_attempt_id="2")

        self.mock_api.list_jobs.assert_called_once_with(
            "app-123/2", _request_timeout=self.timeout
        )

    def test_get_stage_attempt_composite_path_and_stage_attempt(self):
        self.mock_api.get_stage_attempt.return_value = "stage"

        self.client.get_stage_attempt(
            "app-123", stage_id=3, attempt_id=0, app_attempt_id="1"
        )

        args, _ = self.mock_api.get_stage_attempt.call_args
        self.assertEqual(args[:3], ("app-123/1", 3, 0))

    def test_list_jobs_pagination(self):
        self.mock_api.list_jobs.return_value = _make_jobs(5)

        self.assertEqual(len(self.client.list_jobs("app-123")), 5)

        jobs = self.client.list_jobs("app-123", offset=2)
        self.assertEqual([j.job_id for j in jobs], [2, 3, 4])

        jobs = self.client.list_jobs("app-123", offset=1, length=2)
        self.assertEqual([j.job_id for j in jobs], [1, 2])

        self.assertEqual(self.client.list_jobs("app-123", offset=10), [])

    def test_list_jobs_status_filter(self):
        self.mock_api.list_jobs.return_value = [
            Job(jobId=0, name="a", status="RUNNING"),
            Job(jobId=1, name="b", status="SUCCEEDED"),
            Job(jobId=2, name="c", status="FAILED"),
        ]

        result = self.client.list_jobs("app-123", status=["SUCCEEDED"])

        self.assertEqual([j.status for j in result], ["SUCCEEDED"])

    def test_list_executors_pagination(self):
        self.mock_api.list_active_executors.return_value = _make_executors(10)

        self.assertEqual(len(self.client.list_executors("app-123")), 10)
        executors = self.client.list_executors("app-123", offset=8, length=5)
        self.assertEqual([e.id for e in executors], ["8", "9"])

    def test_list_storage_rdds_composite_app_path(self):
        rdds = [RDDStorageInfo(id=3, name="cached")]
        self.mock_api.list_storage_rdds.return_value = rdds

        self.assertEqual(
            self.client.list_storage_rdds("app-123", app_attempt_id="2"), rdds
        )
        self.mock_api.list_storage_rdds.assert_called_once_with(
            "app-123/2", _request_timeout=self.timeout
        )

    def test_get_storage_rdd(self):
        rdd = RDDStorageInfo(id=3, name="cached")
        self.mock_api.get_storage_rdd.return_value = rdd

        self.assertEqual(self.client.get_storage_rdd("app-123", 3), rdd)
        self.mock_api.get_storage_rdd.assert_called_once_with(
            "app-123", 3, _request_timeout=self.timeout
        )

    def test_get_storage_rdd_missing_attempt_retries_latest_attempt(self):
        rdd = RDDStorageInfo(id=3, name="cached")
        self.mock_api.get_storage_rdd.side_effect = [
            NotFoundException(status=404),
            rdd,
        ]
        self.mock_api.get_application.return_value = Application(
            id="app-123", name="yarn", attempts=[ApplicationAttempt(attemptId="1")]
        )

        self.assertEqual(self.client.get_storage_rdd("app-123", 3), rdd)

        retry = self.mock_api.get_storage_rdd.call_args_list[1]
        self.assertEqual(retry.args, ("app-123/1", 3))

    # ----- attempt-aware 404 enrichment -----
    def test_missing_app_404_propagates(self):
        """A genuinely missing app: the attempt lookup also 404s, original raised."""
        self.mock_api.list_jobs.side_effect = NotFoundException(status=404)
        self.mock_api.get_application.side_effect = NotFoundException(status=404)

        with self.assertRaises(NotFoundException):
            self.client.list_jobs("app-123")

    def test_missing_attempt_retries_latest_attempt(self):
        # YARN applications have named attempts even when there is only one;
        # without an attempt id the History Server returns 404.
        self.mock_api.list_jobs.side_effect = [NotFoundException(status=404), ["job"]]
        self.mock_api.get_application.return_value = Application(
            id="app-123",
            name="multi",
            attempts=[
                ApplicationAttempt(attemptId="9"),
                ApplicationAttempt(attemptId="10"),
            ],
        )

        self.assertEqual(self.client.list_jobs("app-123"), ["job"])

        retry = self.mock_api.list_jobs.call_args_list[1]
        self.assertEqual(retry.args[0], "app-123/10")

    def test_404_with_explicit_attempt_not_enriched(self):
        self.mock_api.list_jobs.side_effect = NotFoundException(status=404)

        with self.assertRaises(NotFoundException):
            self.client.list_jobs("app-123", app_attempt_id="9")
        self.mock_api.get_application.assert_not_called()

    def test_404_single_attempt_app_propagates(self):
        self.mock_api.list_jobs.side_effect = NotFoundException(status=404)
        self.mock_api.get_application.return_value = Application(
            id="app-123", name="single", attempts=[ApplicationAttempt()]
        )

        with self.assertRaises(NotFoundException):
            self.client.list_jobs("app-123")

    @patch("spark_history_mcp.api_client.rest.ssl.create_default_context")
    def test_custom_ca_bundle_configuration(self, mock_create_default_context):
        ssl_context = MagicMock()
        mock_create_default_context.return_value = ssl_context
        client = SparkRestClient(
            ServerConfig(
                url="https://spark-history-server:18080",
                ssl_ca_cert="/etc/ssl/custom-ca/ca-bundle.pem",
            )
        )
        configuration = client._api.api_client.configuration
        self.assertTrue(configuration.verify_ssl)
        self.assertEqual(configuration.ssl_ca_cert, "/etc/ssl/custom-ca/ca-bundle.pem")
        ssl_context.load_verify_locations.assert_called_once_with(
            cafile="/etc/ssl/custom-ca/ca-bundle.pem"
        )
        pool_args = client._api.api_client.rest_client.pool_manager.connection_pool_kw
        self.assertIs(pool_args["ssl_context"], ssl_context)
        self.assertIsNone(pool_args["ca_certs"])

    def test_proxy_configuration(self):
        client = SparkRestClient(
            ServerConfig(url="http://spark-history-server:18080", use_proxy=True)
        )
        self.assertEqual(
            client._api.api_client.configuration.proxy, "socks5h://localhost:8157"
        )

    def test_list_all_sql_executions_pages_through_everything(self):
        executions = [SQLExecution(id=i) for i in range(250)]
        self.mock_api.list_sql_executions.side_effect = (
            lambda app_path, details, plan_description, offset, length, **kw: (
                executions[offset : offset + length]
            )
        )

        result = self.client.list_all_sql_executions("app-1", page_size=100)

        self.assertEqual([e.id for e in result], list(range(250)))
        offsets = [
            c.kwargs["offset"] for c in self.mock_api.list_sql_executions.call_args_list
        ]
        self.assertEqual(offsets, [0, 100, 200])
        for c in self.mock_api.list_sql_executions.call_args_list:
            self.assertFalse(c.kwargs["details"])
            self.assertFalse(c.kwargs["plan_description"])
            self.assertEqual(c.kwargs["length"], 100)

    def test_list_all_sql_executions_stops_after_full_last_page(self):
        executions = [SQLExecution(id=i) for i in range(200)]
        self.mock_api.list_sql_executions.side_effect = (
            lambda app_path, details, plan_description, offset, length, **kw: (
                executions[offset : offset + length]
            )
        )

        result = self.client.list_all_sql_executions("app-1", page_size=100)

        self.assertEqual(len(result), 200)
        self.assertEqual(self.mock_api.list_sql_executions.call_count, 3)

    def test_list_all_sql_executions_empty(self):
        self.mock_api.list_sql_executions.return_value = []

        self.assertEqual(self.client.list_all_sql_executions("app-1"), [])
        self.mock_api.list_sql_executions.assert_called_once()

    def test_list_all_sql_executions_rejects_non_positive_page_size(self):
        for page_size in (0, -1):
            with self.subTest(page_size=page_size):
                with self.assertRaises(ValueError):
                    self.client.list_all_sql_executions("app-1", page_size=page_size)
        self.mock_api.list_sql_executions.assert_not_called()


class TestCookieAuth(unittest.TestCase):
    """EMR-style cookie auth and re-auth-on-401/403 behaviour."""

    def setUp(self):
        self.client = SparkRestClient(ServerConfig(url="https://example.com/shs"))

    def test_configure_cookies_sets_header(self):
        self.client.configure_cookies("session=abc")
        self.assertEqual(self.client._api.api_client.cookie, "session=abc")

    def test_reauth_retries_once_on_unauthorized(self):
        self.client._api = MagicMock()
        self.client._api.list_jobs.side_effect = [
            UnauthorizedException(status=401),
            _make_jobs(1),
        ]
        reauth = MagicMock(return_value="session=fresh")
        self.client.configure_cookies("session=stale", reauth=reauth)

        result = self.client.list_jobs("app-1")

        self.assertEqual(len(result), 1)
        reauth.assert_called_once()
        self.assertEqual(self.client._api.api_client.cookie, "session=fresh")
        self.assertEqual(self.client._api.list_jobs.call_count, 2)

    def test_reauth_on_forbidden(self):
        self.client._api = MagicMock()
        self.client._api.get_environment.side_effect = [
            ForbiddenException(status=403),
            "env",
        ]
        reauth = MagicMock(return_value="session=fresh")
        self.client.configure_cookies("session=stale", reauth=reauth)

        self.assertEqual(self.client.get_environment("app-1"), "env")
        reauth.assert_called_once()

    def test_unauthorized_without_reauth_propagates(self):
        self.client._api = MagicMock()
        self.client._api.list_jobs.side_effect = UnauthorizedException(status=401)

        with self.assertRaises(UnauthorizedException):
            self.client.list_jobs("app-1")

    def test_reauth_retries_list_applications_on_unauthorized(self):
        self.client._api = MagicMock()
        app = Application(id="app-1", name="demo", attempts=[])
        self.client._api.list_applications.side_effect = [
            UnauthorizedException(status=401),
            [app],
        ]
        reauth = MagicMock(return_value="session=fresh")
        self.client.configure_cookies("session=stale", reauth=reauth)

        result = self.client.list_applications()

        self.assertEqual(result, [app])
        reauth.assert_called_once()
        self.assertEqual(self.client._api.api_client.cookie, "session=fresh")
        self.assertEqual(self.client._api.list_applications.call_count, 2)

    def test_reauth_retries_get_application_on_forbidden(self):
        self.client._api = MagicMock()
        app = Application(id="app-1", name="demo", attempts=[])
        self.client._api.get_application.side_effect = [
            ForbiddenException(status=403),
            app,
        ]
        reauth = MagicMock(return_value="session=fresh")
        self.client.configure_cookies("session=stale", reauth=reauth)

        result = self.client.get_application("app-1")

        self.assertEqual(result, app)
        reauth.assert_called_once()
        self.assertEqual(self.client._api.get_application.call_count, 2)

    def test_get_application_404_propagates_without_recursion(self):
        self.client._api = MagicMock()
        self.client._api.get_application.side_effect = NotFoundException(status=404)

        with self.assertRaises(NotFoundException):
            self.client.get_application("missing-app")

        self.client._api.get_application.assert_called_once()

    def test_reauth_then_404_resolves_latest_attempt(self):
        self.client._api = MagicMock()
        self.client._api.list_jobs.side_effect = [
            UnauthorizedException(status=401),
            NotFoundException(status=404),
            _make_jobs(1),
        ]
        self.client._api.get_application.return_value = Application(
            id="app-1",
            name="yarn-app",
            attempts=[
                ApplicationAttempt(attempt_id="1"),
                ApplicationAttempt(attempt_id="2"),
            ],
        )
        reauth = MagicMock(return_value="session=fresh")
        self.client.configure_cookies("session=stale", reauth=reauth)

        result = self.client.list_jobs("app-1")

        self.assertEqual(len(result), 1)
        reauth.assert_called_once()
        self.assertEqual(
            self.client._api.list_jobs.call_args_list[-1].args[0], "app-1/2"
        )


class TestRetries(unittest.TestCase):
    """A History Server read that timed out is not retried (#233)."""

    def _retries(self, client):
        return client._api.api_client.rest_client.pool_manager.connection_pool_kw[
            "retries"
        ]

    def test_pool_uses_fixed_retry_policy(self):
        client = SparkRestClient(ServerConfig(url="http://spark-history-server:18080"))
        retries = self._retries(client)
        self.assertIsNone(retries.total)
        self.assertEqual(retries.connect, 3)
        self.assertEqual(retries.read, 0)
        self.assertEqual(retries.redirect, 3)
        self.assertEqual(retries.status, 0)
        self.assertEqual(retries.other, 0)
        self.assertEqual(retries.backoff_factor, 0)
        self.assertFalse(retries.respect_retry_after_header)

    def test_pool_uses_connect_retries_from_config(self):
        client = SparkRestClient(
            ServerConfig(url="http://spark-history-server:18080", connect_retries=5)
        )
        self.assertEqual(self._retries(client).connect, 5)

    def test_proxy_pool_uses_configured_retries(self):
        client = SparkRestClient(
            ServerConfig(url="http://spark-history-server:18080", use_proxy=True)
        )
        self.assertEqual(self._retries(client).read, 0)

    def test_read_timeout_is_not_retried(self):
        client = SparkRestClient(ServerConfig(url="http://spark-history-server:18080"))
        error = ReadTimeoutError(None, "/api/v1/applications", "timed out")

        with self.assertRaises(MaxRetryError) as ctx:
            self._retries(client).increment(
                method="GET", url="/api/v1/applications", error=error
            )
        self.assertIs(ctx.exception.reason, error)

    def test_connection_error_is_still_retried(self):
        client = SparkRestClient(ServerConfig(url="http://spark-history-server:18080"))
        error = NewConnectionError(None, "connection refused")

        retries = self._retries(client).increment(
            method="GET", url="/api/v1/applications", error=error
        )
        self.assertEqual(retries.connect, 2)

    def test_unresponsive_server_times_out_once(self):
        """A server that accepts but never answers costs one timeout, not four."""
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        listener.settimeout(0.1)
        port = listener.getsockname()[1]
        accepted = []
        stop = threading.Event()

        def accept_and_hang():
            while not stop.is_set():
                try:
                    conn, _ = listener.accept()
                except socket.timeout:
                    continue
                accepted.append(conn)

        server = threading.Thread(target=accept_and_hang, daemon=True)
        server.start()
        try:
            client = SparkRestClient(ServerConfig(url=f"http://127.0.0.1:{port}"))
            client.timeout = 0.5

            started = time.monotonic()
            with self.assertRaises(MaxRetryError) as ctx:
                client.list_applications()
            elapsed = time.monotonic() - started

            self.assertIsInstance(ctx.exception.reason, ReadTimeoutError)
            self.assertLess(elapsed, 1.5)
        finally:
            stop.set()
            server.join()
            listener.close()
            for conn in accepted:
                conn.close()
        self.assertEqual(len(accepted), 1)

    def test_paginate_rejects_negative_offset_or_length(self):
        with self.assertRaises(ValueError):
            SparkRestClient._paginate([1, 2, 3], offset=-1, length=None)
        with self.assertRaises(ValueError):
            SparkRestClient._paginate([1, 2, 3], offset=0, length=-1)

    def test_get_sql_list_rejects_negative_offset_or_length(self):
        client = SparkRestClient(ServerConfig(url="http://localhost:18080"))
        with self.assertRaises(ValueError):
            client.get_sql_list("app-1", offset=-1)
        with self.assertRaises(ValueError):
            client.get_sql_list("app-1", length=-1)


if __name__ == "__main__":
    unittest.main()
