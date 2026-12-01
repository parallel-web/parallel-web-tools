# Configure Parallel MCP

Configure the Parallel MCP for the coding agents installed on your machine:

```bash
parallel-cli configure-mcp --all
```

Or name one or more agents explicitly:

```bash
parallel-cli configure-mcp codex claude
```

Supported targets are `codex`, `claude` (Claude Code), `antigravity`, `pi` (with native MCP support), and `opencode`. The command updates user-level configuration and leaves other MCP servers alone. It skips any existing server named `parallel`; pass `--force` to replace that entry. Restart or reload the agent after configuring it.

With an active `parallel-cli login`, the command creates one user-owned API key on the `parallel-cli Users` app and adds it to the configurations updated by that run. Keep those files private. You can revoke the key in [Parallel Platform](https://platform.parallel.ai/settings?tab=api-keys). If the CLI can't create a key, it configures the MCP to prompt for Parallel sign-in in the agent instead.

If you're logged out or using API-key authentication, the command configures the unauthenticated, rate-limited free MCP. It does not copy your API key into the agents. To switch to authenticated MCP, unset `PARALLEL_API_KEY` if set, run `parallel-cli login`, and rerun `configure-mcp` with `--force`.
