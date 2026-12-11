"""
Simple timeout handling and parallel execution for MCP tools.
"""

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from http import HTTPStatus
from typing import Any, Callable, Dict, List, Optional, Tuple

import urllib3

from spark_history_mcp.api.spark_client import SparkRestClient
from spark_history_mcp.api_client.exceptions import ApiException, NotFoundException

logger = logging.getLogger(__name__)

# Unchecked servers named in a discovery error; the rest are only counted.
MAX_LISTED_SERVERS = 5


def error_text(exc: BaseException) -> str:
    """Return ``exc`` as client text, without ApiException headers (cookies)."""
    if isinstance(exc, ApiException):
        text = f"({exc.status})\nReason: {exc.reason}\n"
        if exc.body:
            text += f"HTTP response body: {exc.body}\n"
        return text
    return str(exc)


def check_failure_reason(exc: BaseException) -> str:
    """Short reason a server could not be checked, e.g. ``HTTP 403 Forbidden``."""
    if isinstance(exc, ApiException):
        # Built from the status code only: exc.reason is server-supplied, and
        # the client's own status=0 errors (e.g. SSL) put the whole message there.
        try:
            return f"HTTP {exc.status} {HTTPStatus(exc.status).phrase}"
        except ValueError:
            return f"HTTP {exc.status}" if exc.status else "request failed"
    reason = exc.reason if isinstance(exc, urllib3.exceptions.MaxRetryError) else exc
    # NewConnectionError subclasses ConnectTimeoutError, so check it first.
    if isinstance(reason, (urllib3.exceptions.NewConnectionError, ConnectionError)):
        return "connection failed"
    if isinstance(reason, (urllib3.exceptions.TimeoutError, TimeoutError)):
        return "timed out"
    return type(reason).__name__


def parallel_execute(
    api_calls: List[Tuple[str, Callable]], max_workers: int = 6, timeout: int = 180
) -> Dict[str, Any]:
    """
    Execute multiple API calls in parallel with error handling.

    Args:
        api_calls: List of (name, function) tuples
        max_workers: Maximum number of parallel workers
        timeout: Total timeout for all operations

    Returns:
        Dictionary with results and errors
    """
    results = {}
    errors = []

    executor = ThreadPoolExecutor(max_workers=max_workers)
    future_to_name = {executor.submit(func): name for name, func in api_calls}
    try:
        for future in as_completed(future_to_name, timeout=timeout):
            name = future_to_name[future]
            try:
                result = future.result()
                results[name] = result
            except ApiException as e:
                # The generated client raises ApiException (e.g. ServiceException
                # for 5xx); detect out-of-memory from the response body.
                status = getattr(e, "status", None)
                body = e.body or ""
                if (
                    status is not None
                    and 500 <= status <= 599
                    and ("OutOfMemoryError" in body or "Java heap space" in body)
                ):
                    error_msg = f"{name} failed: Spark History Server out of memory (increase SPARK_DAEMON_MEMORY)"
                else:
                    error_msg = f"{name} failed: HTTP {status} - {error_text(e)}"
                errors.append(error_msg)
            except Exception as e:
                error_msg = f"{name} failed: {error_text(e)}"
                errors.append(error_msg)
    except TimeoutError:
        for future, name in future_to_name.items():
            if not future.done():
                errors.append(f"{name} failed: timed out after {timeout}s")
    finally:
        # Do not wait for calls still running past the timeout.
        executor.shutdown(wait=False, cancel_futures=True)

    return {"results": results, "errors": errors}


"""
Application discovery with TTL cache and collision handling.
"""


class ApplicationDiscovery:
    def __init__(self, clients: Dict[str, SparkRestClient], ttl: int = 300):
        self.clients = clients
        self.ttl = ttl
        self._cache: Dict[str, Dict] = {}

    def _is_expired(self, entry: Dict) -> bool:
        return time.time() - entry["last_updated"] > self.ttl

    def find_application_servers(
        self, app_id: str, errors: Optional[Dict[str, str]] = None
    ) -> List[str]:
        """Servers that have ``app_id``.

        Only a 404 means the application is not on a server. Any other failure
        (unreachable, timeout, auth, 5xx) is added to ``errors`` when given.
        """
        if app_id in self._cache and not self._is_expired(self._cache[app_id]):
            return self._cache[app_id]["servers"]

        servers = []
        for server_name, client in self.clients.items():
            logger.debug(f"Checking for application '{app_id}' in '{server_name}'")
            try:
                client.get_application(app_id)
                servers.append(server_name)
            except NotFoundException:
                logger.debug(f"Application '{app_id}' not found on '{server_name}'")
            except Exception as e:
                logger.warning(
                    f"Could not check server '{server_name}' for '{app_id}': "
                    + " ".join(error_text(e).split())
                )
                if errors is not None:
                    errors[server_name] = check_failure_reason(e)

        # Only remember where an application was found. A miss is often
        # transient (the History Server has not picked up the event log yet, or
        # a server was unreachable), and caching it would keep reporting the
        # application as missing for the whole TTL.
        if servers:
            self._cache[app_id] = {"servers": servers, "last_updated": time.time()}
        else:
            self._cache.pop(app_id, None)

        return servers

    def get_client_for_app(
        self, app_id: str, server_name: Optional[str] = None
    ) -> Tuple[SparkRestClient, str]:
        if server_name:
            if server_name not in self.clients:
                raise ValueError(f"Server '{server_name}' not found")
            return self.clients[server_name], server_name

        errors: Dict[str, str] = {}
        servers = self.find_application_servers(app_id, errors)
        if not servers:
            if errors:
                count = f"{len(errors)} server{'s' if len(errors) != 1 else ''}"
                shown = list(errors.items())[:MAX_LISTED_SERVERS]
                unchecked = "; ".join(f"'{name}': {reason}" for name, reason in shown)
                if len(errors) > len(shown):
                    unchecked += f"; and {len(errors) - len(shown)} more"
                raise ValueError(
                    f"Could not determine whether application '{app_id}' exists. "
                    f"Could not check {count}: {unchecked}"
                )
            raise ValueError(f"Application '{app_id}' not found on any server")

        chosen_server = servers[0]
        return self.clients[chosen_server], chosen_server
