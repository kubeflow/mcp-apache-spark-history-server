# Kubeflow Spark AI Toolkit

[![CI](https://github.com/kubeflow/mcp-apache-spark-history-server/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/kubeflow/mcp-apache-spark-history-server/actions)
[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/downloads/)
[![MCP](https://img.shields.io/badge/MCP-Compatible-green.svg)](https://modelcontextprotocol.io/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Kubeflow](https://img.shields.io/badge/Kubeflow-Official-orange.svg)](https://github.com/kubeflow)
[![Slack](https://img.shields.io/badge/Slack-CNCF%20%23kubeflow--spark--on--kubernetes-purple.svg)](https://cloud-native.slack.com/archives/C074588U7EG)

Connect AI agents and engineers to Apache Spark History Server for job analysis, performance comparison, and failure investigation. [Watch the demo video →](https://www.youtube.com/watch?v=e3P_2_RiUHw)

> **Before you start:** You need the URL of a reachable Spark History Server, such as `http://spark-history.kubeflow.org:18080`. To inspect a running application, you can connect to its Spark driver UI instead.

## Two Interfaces

| | [SHS CLI (`shs`)](#shs-cli-shs) | [MCP Server](#mcp-server) |
|---|---|---|
| **For** | Engineers, shell scripts, CI/CD, coding agents | AI agents and MCP-compatible clients |
| **Mental model** | "I know the command I want to run" | "Agent, investigate this Spark app" |
| **Install** | Single static binary — no dependencies | Python 3.12+, uv |
| **Get started** | [CLI docs →](skills/cli/README.md) | [MCP docs →](#mcp-server) |

## SHS CLI (`shs`)

A standalone Go binary for querying Spark History Server directly from your terminal, scripts, or coding agent skills (Claude Code, Kiro).

```bash
shs setup config > config.yaml   # set your Spark History Server URL
shs apps
shs jobs -a APP_ID --status failed
shs stages -a APP_ID --sort duration
shs compare apps --app-a APP1 --app-b APP2
shs setup skill > ~/.claude/skills/spark-history.md
```

See the [CLI documentation](skills/cli/README.md) for installation and full usage, or view the [TPC-DS 3TB benchmark comparison example](skills/cli/examples/compare/README.md).

## MCP Server

An [MCP](https://modelcontextprotocol.io/) server published on [PyPI](https://pypi.org/project/mcp-apache-spark-history-server/) that exposes Spark History Server data as tools and guided prompts.

Connection refused, TLS or authentication error? See [Troubleshooting](TROUBLESHOOTING.md) and [Configuration](docs/configuration.md).

### Coding Agent Integration

Register the server over **stdio** via `uvx`. Set `SHS_SERVERS__LOCAL__URL` to a Spark History Server reachable from your machine. Keep `http://localhost:18080` when it is running locally:

```bash
# Claude Code
claude mcp add --env SHS_MCP__TRANSPORT=stdio --env SHS_SERVERS__LOCAL__URL=http://localhost:18080 \
  --transport stdio spark-history \
  -- uvx --from mcp-apache-spark-history-server spark-mcp

# Kiro CLI
kiro-cli mcp add --name spark-history --command uvx \
  --args --from --args mcp-apache-spark-history-server --args spark-mcp \
  --env SHS_MCP__TRANSPORT=stdio --env SHS_SERVERS__LOCAL__URL=http://localhost:18080
```

Verify with `claude mcp list` or `kiro-cli mcp list`, then ask your agent to *"list the available Spark applications."*

For `config.yaml` options, config resolution order, `SHS_*` environment variables, multi-server routing, [live Spark UI](docs/configuration.md#running-applications-live-spark-ui), and custom CA bundles, see [docs/configuration.md](docs/configuration.md).

### Other MCP clients

```bash
# Run directly without installing
uvx --from mcp-apache-spark-history-server spark-mcp

# Or install globally
uv tool install mcp-apache-spark-history-server
spark-mcp
```

### Available Tools (20)

<details>
<summary>Expand full tool list</summary>

#### Application Information

| Tool | Description |
|---|---|
| `list_applications` | List applications with status, date, and limit filters; pass `app_id` for a single application with all attempts |

#### Job & Stage Analysis

| Tool | Description |
|---|---|
| `list_jobs` | List jobs with status/job-id filtering and sorting (e.g. slowest by duration) |
| `list_stages` | List stages with status filtering and sorting |
| `get_stage` | Stage detail with attempt and task metric distributions |
| `list_stage_task_failures` | Failed tasks of a stage with full exception/stack trace error messages |
| `list_stage_tasks` | One page of a stage's tasks with per-task metrics, a status filter, and sorting by executor run time |

#### Executor, Storage & Environment

| Tool | Description |
|---|---|
| `list_executors` | List executors with filtering and sorting (`failed-tasks`, `duration`, `gc`, `id`) |
| `get_executor_summary` | Aggregate metrics across all executors |
| `get_resource_usage_timeline` | Chronological executor add/remove timeline with resource totals |
| `get_executor_thread_dump` | JVM thread dump with state/name/blocked filters ([live Spark UI](docs/configuration.md#running-applications-live-spark-ui) only) |
| `list_cached_rdds` | Cached RDDs/DataFrames with storage level, partitions, and memory/disk usage ([live UI or block update logging](docs/configuration.md#running-applications-live-spark-ui)) |
| `get_environment` | Spark config, JVM info, system properties, classpath (optional `section` and `key_filter` filters) |

#### SQL, Bottleneck & Comparative Analysis

| Tool | Description |
|---|---|
| `list_sql_executions` | List SQL executions as curated summaries with status/description filters and sorting |
| `get_sql_execution` | SQL execution header with opt-in plan, node metrics, jobs, and stages |
| `compare_sql_executions` | Compare aggregated stage metrics between two SQL executions with opt-in plan diff |
| `get_job_bottlenecks` | Identify bottlenecks across stages, tasks, and executors |
| `compare_job_environments` | Diff Spark configs between two applications |
| `compare_job_performance` | Diff performance metrics between two applications |
| `compare_stages` | Compare two stages (optionally across apps) with task p25/p50/p75/max quantiles |

#### AWS Spark Troubleshooting (opt-in)

| Tool | Description |
|---|---|
| `aws_analyze_spark_workload` | One-shot root cause analysis of failed/slow Spark workloads |
| `aws_spark_code_recommendation` | Code fix recommendations for identified Spark issues |

> Automatically enabled when AWS credentials and region are configured. See the [IAM setup guide](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/spark-troubleshooting-agent-iam-setup.html).

</details>

### Prompts (2)

| Prompt | Arguments | Description |
|---|---|---|
| `investigate_failure` | `app_id`, `server` (optional) | Guided root-cause investigation from failed app down to task exceptions |
| `compare_applications` | `app_a`, `app_b`, `server` (optional), `context` (optional) | Layered comparison of two applications (config → metrics → SQL/jobs → stages) |

See [Using Prompts](docs/configuration.md#using-prompts) for Claude Code and Kiro CLI invocation examples.

## Screenshots

<details>
<summary>View screenshots</summary>

### Get Spark Application

![Get Application](screenshots/get-application.png)

### Job Performance Comparison

![Job Comparison](screenshots/job-compare.png)

</details>

## Kubernetes Deployment

Deploy the MCP server using the Helm chart published to GHCR with each release:

```bash
helm install spark-history-mcp oci://ghcr.io/kubeflow/helm-charts/mcp-apache-spark-history-server \
  --version <version>
```

Or install the chart from a local checkout:

```bash
helm install spark-history-mcp ./deploy/kubernetes/helm/mcp-apache-spark-history-server/

# Production configuration
helm install spark-history-mcp ./deploy/kubernetes/helm/mcp-apache-spark-history-server/ \
  --set replicaCount=3 \
  --set autoscaling.enabled=true
```

See [`deploy/kubernetes/helm/`](deploy/kubernetes/helm/) for full configuration options.

When deployed in Kubernetes, connect Claude Desktop via `mcp-remote`:

```bash
kubectl port-forward svc/spark-history-mcp 18888:18888
```

## AWS Integration

- **[AWS Glue](examples/aws/glue/README.md)** — Connect to Glue Spark History Server
- **[Amazon EMR](examples/aws/emr/README.md)** — Use EMR Persistent UI for Spark analysis
- **AWS Spark Troubleshooting** — Opt-in root cause analysis and code recommendations ([IAM setup guide](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/spark-troubleshooting-agent-iam-setup.html))

## Development & Community

- **Slack:** [#kubeflow-spark-on-kubernetes](https://cloud-native.slack.com/archives/C074588U7EG) and [#kubeflow-wg-agents](https://app.slack.com/client/T08PSQ7BQ/C0BQQRSPK6Z) on [CNCF Slack](https://www.kubeflow.org/docs/about/community/#kubeflow-slack-channels)
- **Community Calls:** [Kubeflow Spark Operator Meeting Notes](https://bit.ly/3VGzP4n) · [Kubeflow WG Agents Meeting Notes](https://bit.ly/kubeflow-wg-agents-meet-notes)
- **Mailing List:** [kubeflow-discuss](https://groups.google.com/forum/#!forum/kubeflow-discuss)
- **Docs:** [Contributing](CONTRIBUTING.md) · [Testing & Local Inspector](TESTING.md) · [Troubleshooting](TROUBLESHOOTING.md) · [Support](SUPPORT.md) · [Security](SECURITY.md) · [Adopters](ADOPTERS.md)

## License

Apache License 2.0 — see [LICENSE](LICENSE).

*Built for use with Apache Spark™ History Server. Not affiliated with or endorsed by the Apache Software Foundation.*

## Contributors

<a href="https://github.com/kubeflow/mcp-apache-spark-history-server/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=kubeflow/mcp-apache-spark-history-server" alt="Contributors" />
</a>
