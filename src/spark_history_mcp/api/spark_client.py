"""Thin facade over the OpenAPI-generated Spark History Server client.

:class:`SparkRestClient` wraps the generated ``DefaultApi`` and returns the
generated Pydantic models directly. All HTTP goes through the generated
(``urllib3``-based) client, so the OpenAPI spec is the single source of truth
for the SHS REST surface. The facade adds client-side ``offset``/``length``
pagination and list-of-string status filtering on top.

A specific YARN application attempt is addressed by embedding the attempt id in
the application path (``/applications/{base-app-id}/{attempt-id}/...``). Every
application-scoped method takes an optional ``app_attempt_id`` that is composed
into the application id; omitting it selects the latest/only attempt. There is
no implicit retry against a hard-coded attempt id.

**Authentication.** Username/password (basic) and bearer tokens are applied as
an ``Authorization`` header. EMR persistent-UI servers authenticate with a
session cookie instead: :meth:`configure_cookies` installs a ``Cookie`` header
on the generated client and an optional re-auth callback that refreshes it when
a request is rejected with 401/403.
"""

import functools
import inspect
import threading
from typing import Callable, List, Optional

from urllib3.util import Retry

from spark_history_mcp.api_client.api.default_api import DefaultApi
from spark_history_mcp.api_client.api_client import ApiClient
from spark_history_mcp.api_client.configuration import Configuration
from spark_history_mcp.api_client.exceptions import (
    ForbiddenException,
    NotFoundException,
    UnauthorizedException,
)
from spark_history_mcp.api_client.models.application import Application
from spark_history_mcp.api_client.models.environment import Environment
from spark_history_mcp.api_client.models.executor import Executor
from spark_history_mcp.api_client.models.job import Job
from spark_history_mcp.api_client.models.rdd_storage_info import RDDStorageInfo
from spark_history_mcp.api_client.models.sql_execution import SQLExecution
from spark_history_mcp.api_client.models.stage_data import StageData
from spark_history_mcp.api_client.models.task import Task
from spark_history_mcp.api_client.models.task_metrics_summary import TaskMetricsSummary
from spark_history_mcp.api_client.models.thread_stack_trace import ThreadStackTrace
from spark_history_mcp.api_client.models.version import Version
from spark_history_mcp.config.config import ServerConfig

_DEFAULT_QUANTILES = "0.05, 0.25, 0.5, 0.75, 0.95"
_PROXY_URL = "socks5h://localhost:8157"


class AttemptRequiredError(Exception):
    """Raised when an application has multiple attempts and none was specified.

    Replaces the History Server's misleading ``404 no such app`` for a
    multi-attempt YARN application with an actionable message listing the
    available attempts. No data is returned; the caller must retry with
    ``app_attempt_id``.
    """


def _attempt_order(attempt_id: str) -> tuple[int, str]:
    """Sorts attempt ids numerically where they are numbers ("10" after "9")."""
    return (int(attempt_id), "") if attempt_id.isdigit() else (-1, attempt_id)


def _reauth_call(method):
    """Retry once after refreshing the session cookie on 401/403."""

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        cookie_before = self._api.api_client.cookie
        try:
            return method(self, *args, **kwargs)
        except (UnauthorizedException, ForbiddenException):
            if not self._reauth:
                raise
            self._refresh_cookie(cookie_before)
            return method(self, *args, **kwargs)

    return wrapper


def _resilient_call(method):
    """Cross-cutting error handling for application-scoped methods.

    * On 401/403, delegates to :func:`_reauth_call` to refresh the cookie and
      retry once (covers EMR session-cookie rotation).
    * On 404 with no ``app_attempt_id`` for an app that has named attempts,
      retry once with the latest attempt when the method accepts one, else
      re-raise as :class:`AttemptRequiredError`; otherwise propagate. The
      attempt lookup only happens on the failure path.
    """
    signature = inspect.signature(method)
    reauthed = _reauth_call(method)

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        try:
            return reauthed(self, *args, **kwargs)
        except NotFoundException as exc:
            bound = signature.bind(self, *args, **kwargs)
            bound.apply_defaults()
            if bound.arguments.get("app_attempt_id"):
                raise
            app_id = bound.arguments.get("app_id")
            attempts = self._attempt_ids(app_id) if app_id else []
            if attempts and "app_attempt_id" in signature.parameters:
                # YARN apps always have named attempts, even with only one.
                # Default to the latest, as the History Server's UI does.
                bound.arguments["app_attempt_id"] = max(attempts, key=_attempt_order)
                return reauthed(*bound.args, **bound.kwargs)
            if attempts:
                raise AttemptRequiredError(
                    f"Application '{app_id}' has multiple attempts "
                    f"({', '.join(attempts)}); retry with app_attempt_id "
                    f"(e.g. app_attempt_id={attempts[0]!r})."
                ) from exc
            raise

    return wrapper


class SparkRestClient:
    """Facade over the generated Spark History Server API client.

    Methods return the generated Pydantic models from
    :mod:`spark_history_mcp.api_client.models`.
    """

    def __init__(self, server_config: ServerConfig):
        self.config = server_config
        self.base_url = self.config.url.rstrip("/") + "/api/v1"
        self.use_proxy = self.config.use_proxy
        self.verify_ssl = self.config.verify_ssl
        self.ssl_ca_cert = self.config.ssl_ca_cert
        self.timeout = self.config.timeout

        # Optional callback returning a fresh Cookie header (EMR re-auth).
        self._reauth: Optional[Callable[[], str]] = None
        # Tools run in worker threads, so concurrent 401/403s must re-auth once.
        self._reauth_lock = threading.Lock()

        self._api = self._build_api_client()

    def _build_api_client(self) -> DefaultApi:
        configuration = Configuration(
            host=self.base_url,
            verify_ssl=self.verify_ssl,
            ssl_ca_cert=self.ssl_ca_cert,
            retries=Retry(
                total=None,
                connect=self.config.connect_retries,
                read=0,
                redirect=3,
                status=0,
                other=0,
                backoff_factor=0,
                respect_retry_after_header=False,
            ),
        )

        # Keep "/" unescaped in path parameters so a composite application id
        # ("{base-app-id}/{attempt-id}") is sent as a real path, not "%2F".
        configuration.safe_chars_for_path_param = "/"

        if self.use_proxy:
            configuration.proxy = _PROXY_URL

        api_client = ApiClient(configuration)

        # The generated client does not auto-apply auth, so set it explicitly.
        auth = self.config.auth
        if auth:
            if auth.username and auth.password:
                configuration.username = auth.username
                configuration.password = auth.password
                token = configuration.get_basic_auth_token()
                if token:
                    api_client.set_default_header("Authorization", token)
            elif auth.token:
                api_client.set_default_header("Authorization", f"Bearer {auth.token}")

        return DefaultApi(api_client)

    # ------------------------------------------------------------------
    # Auth / transport configuration
    # ------------------------------------------------------------------
    def configure_cookies(
        self, cookie_header: str, reauth: Optional[Callable[[], str]] = None
    ) -> None:
        """Authenticate via a ``Cookie`` header (used for EMR persistent UI).

        Args:
            cookie_header: Serialized ``name=value; ...`` cookie string.
            reauth: Optional callable returning a fresh cookie header, invoked
                once to recover from a 401/403 (e.g. cookie rotation).
        """
        self._apply_cookie(cookie_header)
        self._reauth = reauth

    def _apply_cookie(self, cookie_header: str) -> None:
        self._api.api_client.cookie = cookie_header

    def _refresh_cookie(self, stale_cookie: Optional[str]) -> None:
        """Re-authenticate, unless another thread already replaced ``stale_cookie``."""
        with self._reauth_lock:
            if self._api.api_client.cookie == stale_cookie:
                self._apply_cookie(self._reauth())

    def _invoke(self, fn, *args, **kwargs):
        """Call a generated API method applying the configured request timeout."""
        return fn(*args, _request_timeout=self.timeout, **kwargs)

    @staticmethod
    def _app_path(app_id: str, app_attempt_id: Optional[str] = None) -> str:
        """Compose the application path segment (``{app_id}/{attempt}`` or bare)."""
        if app_attempt_id:
            return f"{app_id}/{app_attempt_id}"
        return app_id

    def _attempt_ids(self, app_id: str) -> List[str]:
        """Named attempt ids for an application; ``[]`` on any failure."""
        try:
            application = self.get_application(app_id)
            attempts = getattr(application, "attempts", None) or []
            return [a.attempt_id for a in attempts if getattr(a, "attempt_id", None)]
        except Exception:
            return []

    @staticmethod
    def _paginate(items: List, offset: int, length: Optional[int]) -> List:
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if length is not None and length < 0:
            raise ValueError("length must be non-negative")
        if length is not None:
            return items[offset : offset + length]
        return items[offset:] if offset else items

    # ------------------------------------------------------------------
    # Applications
    # ------------------------------------------------------------------
    @_reauth_call
    def list_applications(
        self,
        status: Optional[List[str]] = None,
        min_date: Optional[str] = None,
        max_date: Optional[str] = None,
        min_end_date: Optional[str] = None,
        max_end_date: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Application]:
        """List applications, optionally filtered by status/date and limited."""
        # The generated client accepts a single status string. The History Server
        # returns every application both for no status and for running + completed,
        # so send no filter when both are asked for. Sending only status[0] would
        # drop one of them.
        if status and {s.lower() for s in status} == {"running", "completed"}:
            status_param = None
        else:
            status_param = status[0] if status else None
        return self._invoke(
            self._api.list_applications,
            status=status_param,
            min_date=min_date,
            max_date=max_date,
            min_end_date=min_end_date,
            max_end_date=max_end_date,
            limit=limit,
        )

    @_reauth_call
    def get_application(self, app_id: str) -> Application:
        """Get a single application (with all its attempts)."""
        return self._invoke(self._api.get_application, app_id)

    @_resilient_call
    def get_spark_version(self) -> Version:
        """Get the Spark version reported by this History Server."""
        return self._invoke(self._api.get_version)

    # ------------------------------------------------------------------
    # Jobs
    # ------------------------------------------------------------------
    @_resilient_call
    def list_jobs(
        self,
        app_id: str,
        status: Optional[List[str]] = None,
        app_attempt_id: Optional[str] = None,
        offset: int = 0,
        length: Optional[int] = None,
    ) -> List[Job]:
        """List jobs for an application, with optional status filter/pagination."""
        app_path = self._app_path(app_id, app_attempt_id)
        jobs = self._invoke(self._api.list_jobs, app_path)

        if status:
            wanted = {s.upper() for s in status}
            jobs = [j for j in jobs if j.status in wanted]

        return self._paginate(jobs, offset, length)

    @_resilient_call
    def get_job_details(
        self, app_id: str, job_id: int, app_attempt_id: Optional[str] = None
    ) -> Job:
        """Fetch one job from the History Server."""
        return self._invoke(
            self._api.get_job, self._app_path(app_id, app_attempt_id), job_id
        )

    # ------------------------------------------------------------------
    # Stages
    # ------------------------------------------------------------------
    @_resilient_call
    def list_stages(
        self,
        app_id: str,
        status: Optional[List[str]] = None,
        details: bool = False,
        with_summaries: bool = False,
        quantiles: str = _DEFAULT_QUANTILES,
        task_status: Optional[List[str]] = None,
        app_attempt_id: Optional[str] = None,
        offset: int = 0,
        length: Optional[int] = None,
    ) -> List[StageData]:
        """List stages for an application, with optional status filter/pagination."""
        app_path = self._app_path(app_id, app_attempt_id)
        task_status_param = task_status[0] if (task_status and details) else None
        stages = self._invoke(
            self._api.list_stages,
            app_path,
            details=details,
            task_status=task_status_param,
            with_summaries=with_summaries,
            quantiles=quantiles,
        )

        if status:
            wanted = {s.upper() for s in status}
            stages = [s for s in stages if s.status in wanted]

        return self._paginate(stages, offset, length)

    @_resilient_call
    def list_stage_attempts(
        self,
        app_id: str,
        stage_id: int,
        details: bool = False,
        task_status: Optional[List[str]] = None,
        with_summaries: bool = True,
        quantiles: str = _DEFAULT_QUANTILES,
        app_attempt_id: Optional[str] = None,
    ) -> List[StageData]:
        """Get all attempts for a specific stage."""
        app_path = self._app_path(app_id, app_attempt_id)
        task_status_param = task_status[0] if task_status else None
        return self._invoke(
            self._api.list_stage_attempts,
            app_path,
            stage_id,
            details=details,
            task_status=task_status_param,
            with_summaries=with_summaries,
            quantiles=quantiles,
        )

    @_resilient_call
    def get_stage_attempt(
        self,
        app_id: str,
        stage_id: int,
        attempt_id: int,
        details: bool = True,
        task_status: Optional[List[str]] = None,
        with_summaries: bool = False,
        quantiles: str = _DEFAULT_QUANTILES,
        app_attempt_id: Optional[str] = None,
    ) -> StageData:
        """Get a specific stage attempt (``attempt_id`` is the *stage* attempt)."""
        app_path = self._app_path(app_id, app_attempt_id)
        task_status_param = task_status[0] if task_status else None
        return self._invoke(
            self._api.get_stage_attempt,
            app_path,
            stage_id,
            attempt_id,
            details=details,
            task_status=task_status_param,
            with_summaries=with_summaries,
            quantiles=quantiles,
        )

    @_resilient_call
    def get_stage_task_summary(
        self,
        app_id: str,
        stage_id: int,
        attempt_id: int,
        quantiles: str = _DEFAULT_QUANTILES,
        app_attempt_id: Optional[str] = None,
    ) -> TaskMetricsSummary:
        """Get task summary metrics for a specific stage attempt."""
        app_path = self._app_path(app_id, app_attempt_id)
        return self._invoke(
            self._api.get_task_summary,
            app_path,
            stage_id,
            attempt_id,
            quantiles=quantiles,
        )

    @_resilient_call
    def list_stage_tasks(
        self,
        app_id: str,
        stage_id: int,
        attempt_id: int,
        status: Optional[str] = None,
        sort_by: Optional[str] = None,
        offset: Optional[int] = None,
        length: Optional[int] = None,
        app_attempt_id: Optional[str] = None,
    ) -> List[Task]:
        """List tasks for a specific stage attempt, optionally filtered by status."""
        app_path = self._app_path(app_id, app_attempt_id)
        return self._invoke(
            self._api.list_tasks,
            app_path,
            stage_id,
            attempt_id,
            status=status,
            sort_by=sort_by,
            offset=offset,
            length=length,
        )

    # ------------------------------------------------------------------
    # Executors
    # ------------------------------------------------------------------
    @_resilient_call
    def list_executors(
        self,
        app_id: str,
        app_attempt_id: Optional[str] = None,
        offset: int = 0,
        length: Optional[int] = None,
    ) -> List[Executor]:
        """List active executors for an application."""
        app_path = self._app_path(app_id, app_attempt_id)
        executors = self._invoke(self._api.list_active_executors, app_path)
        return self._paginate(executors, offset, length)

    @_resilient_call
    def list_all_executors(
        self,
        app_id: str,
        app_attempt_id: Optional[str] = None,
        offset: int = 0,
        length: Optional[int] = None,
    ) -> List[Executor]:
        """List all executors (active and inactive) for an application."""
        app_path = self._app_path(app_id, app_attempt_id)
        executors = self._invoke(self._api.list_all_executors, app_path)
        return self._paginate(executors, offset, length)

    @_resilient_call
    def get_executor_thread_dump(
        self,
        app_id: str,
        executor_id: str,
        app_attempt_id: Optional[str] = None,
    ) -> List[ThreadStackTrace]:
        """Get the JVM thread dump for a driver or executor.

        Use ``"driver"`` for the driver. Only a live Spark UI (the driver of a
        running application) serves thread dumps; the History Server responds
        with 503 for every application.
        """
        app_path = self._app_path(app_id, app_attempt_id)
        return self._invoke(self._api.get_executor_threads, app_path, executor_id)

    # ------------------------------------------------------------------
    # Storage
    # ------------------------------------------------------------------
    @_resilient_call
    def list_storage_rdds(
        self, app_id: str, app_attempt_id: Optional[str] = None
    ) -> List[RDDStorageInfo]:
        """List the RDDs that have at least one cached partition.

        Each entry carries its per-executor data distribution and per-partition
        block list, which can be large for RDDs with many partitions.
        """
        app_path = self._app_path(app_id, app_attempt_id)
        return self._invoke(self._api.list_storage_rdds, app_path)

    @_resilient_call
    def get_storage_rdd(
        self, app_id: str, rdd_id: int, app_attempt_id: Optional[str] = None
    ) -> RDDStorageInfo:
        """Get the storage details of one persisted RDD."""
        app_path = self._app_path(app_id, app_attempt_id)
        return self._invoke(self._api.get_storage_rdd, app_path, rdd_id)

    # ------------------------------------------------------------------
    # Environment
    # ------------------------------------------------------------------
    @_resilient_call
    def get_environment(
        self, app_id: str, app_attempt_id: Optional[str] = None
    ) -> Environment:
        """Get environment/configuration information for an application."""
        app_path = self._app_path(app_id, app_attempt_id)
        return self._invoke(self._api.get_environment, app_path)

    # ------------------------------------------------------------------
    # SQL
    # ------------------------------------------------------------------
    @_resilient_call
    def get_sql_list(
        self,
        app_id: str,
        app_attempt_id: Optional[str] = None,
        details: bool = True,
        plan_description: bool = False,
        offset: int = 0,
        length: int = 20,
    ) -> List[SQLExecution]:
        """List SQL executions for an application (pagination is server-side)."""
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if length < 0:
            raise ValueError("length must be non-negative")
        app_path = self._app_path(app_id, app_attempt_id)
        return self._invoke(
            self._api.list_sql_executions,
            app_path,
            details=details,
            plan_description=plan_description,
            offset=offset,
            length=length,
        )

    def list_all_sql_executions(
        self,
        app_id: str,
        app_attempt_id: Optional[str] = None,
        page_size: int = 100,
    ) -> List[SQLExecution]:
        """List every SQL execution of an application, one page at a time.

        The History Server paginates the SQL list (20 executions unless a
        length is given), so a single ``get_sql_list`` call can miss
        executions. The executions are lightweight: no plan text and no node
        details.
        """
        if page_size <= 0:
            raise ValueError("page_size must be positive")
        executions: List[SQLExecution] = []
        offset = 0
        while True:
            page = self.get_sql_list(
                app_id=app_id,
                app_attempt_id=app_attempt_id,
                details=False,
                plan_description=False,
                offset=offset,
                length=page_size,
            )
            if not page:
                break
            executions.extend(page)
            offset += page_size
            if len(page) < page_size:
                break
        return executions

    @_resilient_call
    def get_sql_execution(
        self,
        app_id: str,
        execution_id: int,
        app_attempt_id: Optional[str] = None,
        details: bool = True,
        plan_description: bool = True,
    ) -> SQLExecution:
        """Get a specific SQL execution."""
        app_path = self._app_path(app_id, app_attempt_id)
        return self._invoke(
            self._api.get_sql_execution,
            app_path,
            execution_id,
            details=details,
            plan_description=plan_description,
        )
