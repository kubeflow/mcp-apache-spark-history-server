"""Tests for parallel_execute's total timeout."""

import threading

from spark_history_mcp.utils.utils import parallel_execute


def test_timeout_reports_unfinished_calls_and_keeps_finished_results():
    release = threading.Event()

    def slow():
        release.wait(timeout=5)
        return "late"

    try:
        result = parallel_execute(
            [("fast", lambda: "ok"), ("slow", slow)], max_workers=2, timeout=1
        )
    finally:
        release.set()

    assert result["results"] == {"fast": "ok"}
    assert result["errors"] == ["slow failed: timed out after 1s"]
