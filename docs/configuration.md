# MCP Server Configuration & Prompts

This guide covers configuration files, environment variables, client flags, multi-server routing, live Spark UI connections, custom CA bundles, and MCP prompt usage.

## Basic Configuration

Create a `config.yaml` file:

```yaml
servers:
  local:
    default: true
    url: "http://your-spark-history-server:18080"
    auth:            # optional
      username: "user"
      password: "pass"
    include_plan_description: false   # include SQL plans by default (default: false)

mcp:
  transport: "streamable-http"   # or: stdio
  port: "18888"
  debug: false
```

## Config File Location

The server looks for its config file in the following order and uses the first one it finds:

1. The `--config` / `-c` flag (e.g. `spark-mcp --config /path/to/config.yaml`)
2. The `SHS_MCP_CONFIG` environment variable
3. `./config.yaml` in the current working directory
4. `~/.config/spark-mcp/config.yaml` (honors `$XDG_CONFIG_HOME` when set)

If none exist, the server starts with built-in defaults (`http://localhost:18080`) that can be overridden by `SHS_*` environment variables. When a path is given explicitly via `--config` or `SHS_MCP_CONFIG` and the file is missing, the server fails fast instead of falling back.

> **Tip for MCP clients:** When launched by an MCP client (Claude Code, Claude Desktop, Kiro, etc.), the working directory is not guaranteed, so `./config.yaml` may not be found. Prefer `--config` / `SHS_MCP_CONFIG`, or place the file at `~/.config/spark-mcp/config.yaml`.

## Protocol Compatibility

The server negotiates the MCP protocol version with each client automatically. It supports protocol versions `2026-07-28`, `2025-11-25`, and earlier supported versions. No configuration is required.

## Environment Variables

Any configuration value can be overridden with environment variables. Nesting levels are separated by a **double underscore** (`__`), so server and field names may contain single underscores (for example, `SHS_SERVERS__MY_SERVER__URL` maps to `servers.my_server.url`):

```text
SHS_MCP__PORT          Port for MCP server (default: 18888)
SHS_MCP__TRANSPORT     Transport mode: streamable-http or stdio
SHS_MCP__DEBUG         Enable debug mode (default: false)
SHS_MCP__ADDRESS       Bind address (default: localhost)
SHS_SERVERS__*__URL     URL for a specific server
SHS_SERVERS__*__AUTH__USERNAME
SHS_SERVERS__*__AUTH__PASSWORD
SHS_SERVERS__*__AUTH__TOKEN
SHS_SERVERS__*__VERIFY_SSL
SHS_SERVERS__*__SSL_CA_CERT    Path to a PEM CA bundle for a specific server
SHS_SERVERS__*__TIMEOUT
SHS_SERVERS__*__RETRIES__TOTAL           Maximum retries of any kind (default: 3)
SHS_SERVERS__*__RETRIES__CONNECT         Retries after a connection error (default: 3)
SHS_SERVERS__*__RETRIES__READ            Retries after a read error or timeout (default: 0)
SHS_SERVERS__*__RETRIES__REDIRECT        Redirects to follow (default: 3)
SHS_SERVERS__*__RETRIES__STATUS          Retries on a retryable status code (default: 0)
SHS_SERVERS__*__RETRIES__OTHER           Retries after other errors (default: 0)
SHS_SERVERS__*__RETRIES__BACKOFF_FACTOR  Backoff factor between retries (default: 0)
SHS_SERVERS__*__EMR_CLUSTER_ARN
SHS_SERVERS__*__INCLUDE_PLAN_DESCRIPTION
```

## Passing Server Flags and Environment

Registration commands have two layers: the **client's** own options and the arguments/environment forwarded to **`spark-mcp`**. `spark-mcp` itself takes a single flag, `--config` / `-c`; everything else is set through `SHS_*` environment variables.

| To pass to `spark-mcp`… | Claude Code | Kiro CLI |
|---|---|---|
| A flag (e.g. `--config`) | Append after `--`: `… spark-mcp --config /path/config.yaml` | Add `--args` pairs: `--args --config --args /path/config.yaml` |
| An environment variable | `--env KEY=value` (before `--transport`) | `--env KEY=value` |

For example, to point at a remote Spark History Server with an explicit config file:

```bash
# Claude Code
claude mcp add --env SHS_MCP__TRANSPORT=stdio --transport stdio spark-history \
  -- uvx --from mcp-apache-spark-history-server spark-mcp --config ~/.config/spark-mcp/config.yaml

# Kiro CLI
kiro-cli mcp add --name spark-history --command uvx \
  --args --from --args mcp-apache-spark-history-server --args spark-mcp \
  --args --config --args ~/.config/spark-mcp/config.yaml \
  --env SHS_MCP__TRANSPORT=stdio
```

## Multi-Server Setup

Configure multiple Spark History Servers and route queries to specific ones:

```yaml
servers:
  production:
    default: true
    url: "http://prod-spark-history:18080"
    auth:
      username: "user"
      password: "pass"
  staging:
    url: "http://staging-spark-history:18080"
```

Agents can target a specific server per query:

> *"Get application `<app_id>` from the production server"*

## Running Applications (Live Spark UI)

The driver of a running application serves the same REST API (`/api/v1`) as the Spark History Server on its Spark UI port (`spark.ui.port`, `4040` by default). Add the driver UI as another server to query an application while it runs:

```yaml
servers:
  history:
    default: true
    url: "http://spark-history-server:18080"
  live:
    url: "http://spark-driver:4040"
```

If the Spark UI is reached through a reverse proxy under a path prefix, put the prefix in `url` (e.g. `https://sparkui.example.com/<namespace>/<pod>`); the server appends `/api/v1` to it.

How a driver UI differs from a History Server:

- A driver only serves its own application, so `list_applications` returns that single application and the driver UI goes away when the application ends. To cover every running application, place a proxy in front that routes each application to its driver UI while running and to the History Server afterwards.
- `get_executor_thread_dump` only works against a driver UI. The History Server responds with `503` for every application, including running ones.
- `list_cached_rdds` sees cached blocks on a driver UI. The History Server only sees them when the application ran with `spark.eventLog.logBlockUpdates.enabled=true` (default `false`); otherwise it reports no cached RDDs.
- When a tool call omits `server`, the first configured server that has the application is used. With event logging enabled, a running application is also listed by the History Server, so name the server explicitly:

> *"Get the driver thread dump of `<app_id>` from the live server"*

## Custom CA Bundle

For a private CA or TLS-inspecting proxy, keep `verify_ssl: true` and point `ssl_ca_cert` to a mounted PEM bundle:

```yaml
servers:
  local:
    ssl_ca_cert: "/etc/ssl/custom-ca/ca-bundle.pem"
```

You can set the same path via `SHS_SERVERS__LOCAL__SSL_CA_CERT`. Certificates in the bundle are added to the default trust roots, so include the issuing CA and intermediates.

## Using Prompts

Each prompt expands into a guided sequence of tool calls for consistent, evidence-driven analysis. When `server` is omitted, the prompt searches every configured server for the application(s).

### Claude Code

MCP prompts surface as slash commands formatted as `/mcp__<server>__<prompt>` (double underscores), where `<server>` is the name you registered (`spark-history` in the [README](../README.md#coding-agent-integration)). Pass arguments space-separated after the command:

```text
# Investigate a failed application
/mcp__spark-history__investigate_failure spark-cc4d615a5e6b4500b8eb1e9deb48cb4e

# Target a specific configured server
/mcp__spark-history__investigate_failure spark-cc4d615a5e6b4500b8eb1e9deb48cb4e production

# Compare two applications
/mcp__spark-history__compare_applications spark-app-A spark-app-B
```

### Kiro CLI

List and run prompts with `/prompts`, or type `@` then Tab to autocomplete. Kiro CLI prompts for arguments interactively:

```text
# Open the prompt picker
/prompts

# Run a prompt directly
/prompts investigate_failure

# Or use the @ shortcut
@investigate_failure
```
