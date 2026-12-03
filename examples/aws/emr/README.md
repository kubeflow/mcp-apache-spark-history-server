# Spark History Server MCP for Amazon EMR

📺 **See it in action:**

[![Watch the demo video](https://img.shields.io/badge/YouTube-Watch%20Demo-red?style=for-the-badge&logo=youtube)](https://www.youtube.com/watch?v=FaduuvMdGxI)

If you are an existing Amazon EMR user looking to analyze your Spark Applications, then you can follow the steps below to start using the Spark History Server MCP in 5 simple steps.

## Step 1: Install uv

The MCP server runs with [uv](https://docs.astral.sh/uv/). You do not need to clone this repository. If you do not have uv, install it:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

For other installation methods, refer to the [uv documentation](https://docs.astral.sh/uv/getting-started/installation/).

## Step 2: Use Amazon EMR Persistent UI

Amazon EMR-EC2 users can use a service-managed [Persistent UI](https://docs.aws.amazon.com/emr/latest/ManagementGuide/app-history-spark-UI.html) which automatically creates the Spark History Server for Spark applications on a given EMR Cluster. You can directly go to Step 3 and configure the MCP server with the ARN of an EMR cluster to analyze the Spark applications on that cluster.

## Step 3: Configure the MCP Server

Create the MCP server config file at `~/.config/spark-mcp/config.yaml`. Use one of the options below.

**Option 1**: EMR Persistent UI

- Get the ARN of the EMR cluster that has the Spark applications. The config needs the full ARN, not the cluster ID (`j-XXXXXXXXXXXXX`). To get the ARN from the cluster ID, run:

  ```bash
  aws emr describe-cluster --cluster-id j-XXXXXXXXXXXXX --query Cluster.ClusterArn --output text
  ```

- Put the cluster ARN in the config file:

```yaml
servers:
  emr:
    default: true
    emr_cluster_arn: "<emr_cluster_arn>"
```

**Note**: The MCP Server manages the creation of the Persistent UI and its authentication using tokens with Persistent UI. You do not need to open the Persistent UI URL in a Web Browser. Please ensure the user running the MCP has access to create and view the Persistent UI for that cluster by following the [EMR Documentation](https://docs.aws.amazon.com/emr/latest/ManagementGuide/app-history-spark-UI.html#app-history-spark-UI-permissions).

**Note**: When configuring an EMR cluster ARN, the MCP server will automatically check for an existing Persistent UI. If one does not exist, it will create a new Persistent UI for the specified cluster. If a Persistent UI already exists, the server will use the existing one. This creation happens automatically during server initialization to enable Spark History Server access.

**Option 2**: SSH tunnel to a cluster in a private subnet

This option connects directly to the Spark History Server on the primary node of the cluster. It does not use the Persistent UI.

- In a separate terminal, open a SOCKS proxy on port 8157 through the bastion host. Keep this terminal open. You can use a different tunnel, but it must listen on `localhost:8157`.

  ```bash
  ssh -AL 8157:localhost:8157 ec2-user@YOUR_BASTION_DNS -t ssh -ND 8157 hadoop@YOUR_PRIMARY_NODE_PRIVATE_DNS
  ```

- Put the Spark History Server URL in the config file, and enable the proxy:

```yaml
servers:
  emr:
    default: true
    url: "http://YOUR_PRIMARY_NODE_PRIVATE_DNS:18080"
    use_proxy: true
```

**Note**: Do not add `emr_cluster_arn` to this server. If you do, the MCP server uses the Persistent UI instead of the tunnel.

## Step 4: Start the MCP Server

```bash
uvx --from mcp-apache-spark-history-server spark-mcp --config ~/.config/spark-mcp/config.yaml
```

Keep this terminal open while you use the server.

If you use Option 1, the MCP server calls the EMR API with the AWS credentials of this terminal. It uses the standard AWS credential chain, for example environment variables, `~/.aws/credentials` or AWS IAM Identity Center. To use a named profile, set `AWS_PROFILE`:

```bash
AWS_PROFILE=<profile> uvx --from mcp-apache-spark-history-server spark-mcp --config ~/.config/spark-mcp/config.yaml
```

If the credentials are missing or do not have the necessary permissions, the server stops at startup.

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
