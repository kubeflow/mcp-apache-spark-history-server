"""Tests for compare_job_environments handling optional Environment.runtime."""

from unittest.mock import MagicMock, patch

from spark_history_mcp.api_client.models.environment import Environment
from spark_history_mcp.api_client.models.environment_runtime import EnvironmentRuntime
from spark_history_mcp.tools.tools import compare_job_environments


def test_compare_job_environments_handles_none_runtime():
    """compare_job_environments should not crash when Environment.runtime is None."""
    env1 = Environment(
        runtime=None,
        sparkProperties=[("spark.app.name", "app-one")],
        systemProperties=[],
    )
    env2 = Environment(
        runtime=EnvironmentRuntime(
            javaVersion="17.0.1",
            javaHome="/usr/lib/jvm/java-17",
            scalaVersion="2.13.12",
        ),
        sparkProperties=[("spark.app.name", "app-two")],
        systemProperties=[],
    )

    client = MagicMock()
    client.get_environment.side_effect = [env1, env2]

    with patch(
        "spark_history_mcp.tools.tools.get_client_or_default", return_value=client
    ):
        result = compare_job_environments("app-1", "app-2", ctx=MagicMock())

    assert result["runtime_comparison"]["app1"] == {
        "java_version": None,
        "java_home": None,
        "scala_version": None,
    }
    assert result["runtime_comparison"]["app2"] == {
        "java_version": "17.0.1",
        "java_home": "/usr/lib/jvm/java-17",
        "scala_version": "2.13.12",
    }
    assert result["spark_properties"]["different"]["spark.app.name"] == {
        "app1": "app-one",
        "app2": "app-two",
    }
