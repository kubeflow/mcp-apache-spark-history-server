import pytest
from mcp import Client

from spark_history_mcp.core.app import mcp


@pytest.mark.asyncio
async def test_sort_by_tool_schemas_publish_enums():
    expected = {
        "list_jobs": ["duration", "failed-tasks", "id"],
        "list_stages": ["duration", "failed-tasks", "id"],
        "list_executors": ["failed-tasks", "duration", "gc", "id"],
        "list_sql_executions": ["duration", "id"],
    }

    async with Client(mcp, mode="2026-07-28", cache=None) as client:
        tools = await client.list_tools()

    schemas = {tool.name: tool.input_schema for tool in tools.tools}
    for name, values in expected.items():
        sort_by = schemas[name]["properties"]["sort_by"]
        enum = sort_by.get("enum") or sort_by["anyOf"][0]["enum"]
        assert enum == values


@pytest.mark.asyncio
async def test_get_environment_schema_publishes_sections():
    expected = [
        "runtime",
        "spark_properties",
        "hadoop_properties",
        "system_properties",
        "metrics_properties",
        "classpath_entries",
        "resource_profiles",
    ]

    async with Client(mcp, mode="2026-07-28", cache=None) as client:
        tools = await client.list_tools()

    schemas = {tool.name: tool.input_schema for tool in tools.tools}
    section = schemas["get_environment"]["properties"]["section"]
    enum = section.get("enum") or section["anyOf"][0]["enum"]
    assert enum == expected


@pytest.mark.asyncio
async def test_get_environment_rejects_invalid_section_mcp_argument():
    async with Client(mcp, mode="2026-07-28", cache=None) as client:
        result = await client.call_tool(
            "get_environment", {"app_id": "app-1", "section": "bogus"}
        )

    assert result.is_error


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "app_id"),
    [
        ("list_jobs", "app-1"),
        ("list_stages", "app-1"),
        ("list_executors", "app-1"),
        ("list_sql_executions", "app-1"),
    ],
)
async def test_sort_by_tool_rejects_invalid_mcp_argument(name, app_id):
    async with Client(mcp, mode="2026-07-28", cache=None) as client:
        result = await client.call_tool(name, {"app_id": app_id, "sort_by": "bogus"})

    assert result.is_error
