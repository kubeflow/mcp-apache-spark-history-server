# Spark History Server MCP for AWS Glue

📺 **See it in action:**

[![Watch the demo video](https://img.shields.io/badge/YouTube-Watch%20Demo-red?style=for-the-badge&logo=youtube)](https://www.youtube.com/watch?v=FaduuvMdGxI)

If you are an existing AWS Glue user looking to analyze your Spark Applications, then you can follow the steps below to start using the Spark History Server MCP in 5 simple steps.

## Step 1: Install uv

The MCP server runs with [uv](https://docs.astral.sh/uv/). You do not need to clone this repository. If you do not have uv, install it:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

For other installation methods, refer to the [uv documentation](https://docs.astral.sh/uv/getting-started/installation/).

## Step 2: Install a new Spark History Server or use an existing Spark History Server

You can follow the AWS Glue [public documentation](https://docs.aws.amazon.com/glue/latest/dg/monitor-spark-ui-history.html) to setup a new self-managed Spark History Server for your AWS Glue Jobs. If you already have a Spark History Server setup, then simply use it and identify its Spark UI URL and port for Step 3.

## Step 3: Configure the MCP Server to use the Spark History Server

Create the MCP server config file at `~/.config/spark-mcp/config.yaml`. Use one of the options below.

**Option 1**: Spark History Server on EC2

- Identify the SparkUiPrivateUrl or SparkUiPublicUrl (based on your subnet being private or public) from Step 2 and ensure you can open it in a web browser
- Put the Spark UI URL and port in the config file:

```yaml
servers:
  glue_ec2:
    default: true
    url: "<SparkUiUrl>:<port>"
    verify_ssl: false
```

**Note**: Since the URL is self-signed, the MCP server does not need to verify the SSL connection.

**Option 2**: Spark History Server on Local Docker Container

- Identify and open the Spark UI in your web browser at: http://localhost:18080
- Put the local server URL in the config file:

```yaml
servers:
  local:
    default: true
    url: "http://localhost:18080"
```

## Step 4: Start the MCP Server

```bash
uvx --from mcp-apache-spark-history-server spark-mcp --config ~/.config/spark-mcp/config.yaml
```

Keep this terminal open while you use the server.

## Step 5: Interact with the MCP Server using an AI Agent

The server from Step 4 listens at `http://localhost:18888/mcp`. Connect your AI agent to this URL.

**Claude Code**:

```bash
claude mcp add --scope user --transport http spark-history-http http://localhost:18888/mcp
```

The `--scope user` option makes the server available in all folders. Without it, Claude Code uses the server only in the folder where you ran the command.

**Kiro CLI**:

```bash
kiro-cli mcp add --name spark-history-http --url http://localhost:18888/mcp
```

These commands use the name `spark-history-http`. The [Coding Agent Integration](../../../README.md#coding-agent-integration) commands in the main README use the name `spark-history`. With different names, the commands do not fail or replace a server that you added before.

Make sure that the agent can find the server with `claude mcp list` or `kiro-cli mcp list`. Then ask the agent to *"list the available Spark applications."*

For more information about agent setup, refer to the [Coding Agent Integration](../../../README.md#coding-agent-integration) section of the main README. The commands in that section start a separate server over stdio. They do not use the server from Step 4.
