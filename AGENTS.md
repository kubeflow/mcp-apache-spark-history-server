# AGENTS.md

## Agent Behavior Policy

AI agents must:

- Make atomic, minimal, and reversible changes.

AI agents must NOT:

- Change CI/CD workflows (`.github/`) or release automation unless the task tells you to.
- Bypass tests, linters, or pre-commit hooks.
- Edit generated files by hand (see [Generated Files](#generated-files)).
- Add or upgrade Python dependencies without `uv lock`. Commit `pyproject.toml` and `uv.lock` together.
- Add Go dependencies to the CLI without `go mod tidy` in `skills/cli/`.
- Remove or rename an MCP tool, a tool parameter, or a configuration key unless the task tells you to. These are public interfaces.

### Context Awareness

Before you write code:

- Register MCP tools with `tool` from `spark_history_mcp.core.app`, not with `@mcp.tool()`. Make `ctx` a keyword-only parameter (after `*`). See [CONTRIBUTING.md](CONTRIBUTING.md#-adding-new-mcp-tools).
- Read `src/spark_history_mcp/config/config.py` before you change configuration. Environment variables use the `SHS_` prefix and `__` as the nesting separator.
- Identify each breaking change to tool output, tool parameters, configuration, or Helm values in the PR description.

### User-Facing Documentation

- In user guides, tell users to run the MCP server with `uv` or `uvx`. For example: `uvx --from mcp-apache-spark-history-server spark-mcp --config <file>`.
- Do not tell users to clone the repository or to run `task` commands. `task` commands are for contributors only.

### Comments

- Prefer clear names and small functions over explanatory comments.
- Add comments only to explain why the code exists, a non-obvious invariant, an external compatibility rule, or a deliberate tradeoff.
- Do not add comments that restate names, conditions, assignments, or control flow.
- Keep inline comments to two lines or fewer. Keep function comments to one sentence unless more detail is necessary to document an external protocol or algorithm.
- Put long design explanations in documentation or a proposal. Add a short code comment with a link when necessary.
- Keep comments required for exported Go symbols. Do not edit comments in generated files.
- Before completion, review every comment added or changed. Remove comments that only describe what the next statement does.

## Layout Notes

- `skills/cli/` is a separate Go module (the `shs` CLI). It has its own `Taskfile.yaml`. The root Taskfile includes it with the `cli:` prefix.
- `src/spark_history_mcp/api/` contains the hand-written Spark History Server and EMR clients. `src/spark_history_mcp/api_client/` contains generated code (see [Generated Files](#generated-files)).
- The Helm chart has two sets of tests. `tests/helm/` contains Python tests that render the chart. `deploy/kubernetes/helm/mcp-apache-spark-history-server/tests/` contains the `helm unittest` tests.

## Environment & Tooling

- All development commands are `task` targets. Run `task --list` to see them.
- `task install` installs the pinned `uv` into `.bin/`. `.bin/` is not on `PATH`. To run one test, use `.bin/uv run pytest <file> -k <name>`.
- The e2e tests (`task test-e2e`, `task cli:test-e2e`) need Docker. They start a Spark History Server container.
- `task test-conformance` and `task generate-client` need Node.js (`npx`).
- `task test-helm` needs `helm` and the `helm-unittest` plugin.
- `mypy` (`task type-check`) is disabled in CI. Do not use it as a gate.

## Generated Files

Do not edit these files by hand. Change the source and regenerate:

| Generated files | Source | Command |
| --- | --- | --- |
| `src/spark_history_mcp/api_client/` | `openapi/spark-history-server.yaml` | `task generate-client` |
| `skills/cli/client/*.gen.go` | `openapi/spark-history-server.yaml` | `task cli:generate` |

`ruff`, `bandit`, and some pre-commit hooks exclude `src/spark_history_mcp/api_client/`. Do not fix lint findings in that directory.

If you change `openapi/spark-history-server.yaml`, regenerate both clients in the same change.

## Development Workflow for AI Agents

**Before you propose changes**, run the same checks as CI (`.github/workflows/`):

1. `task pre-commit`
2. `task test`
3. If the Helm chart changed: `task test-helm`
4. If tools, clients, configuration, or `core/` changed: `task test-e2e`
5. If transport or protocol code in `core/` changed: `task test-conformance`
6. If `skills/cli/` changed: `task cli:lint cli:test cli:test-e2e` and `go build -tags aws ./...` in `skills/cli/`

**Tests for new functionality**:

- Add unit tests in `tests/unit/`.
- For a new MCP tool, also add an e2e test in `tests/e2e.py`. Add `@pytest.mark.stdio_smoke` only if the test checks transport startup or protocol negotiation.

**Commit/PR hygiene**:

- Sign off every commit: `git commit -s` (DCO check).
- Use Conventional Commits in titles. For example: `fix(tools): ...`, `feat(cli): ...`, `docs: ...`.
- Fill in `.github/pull_request_template.md` and give the reason for the change.
