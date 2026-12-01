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

With an active `parallel-cli login`, the command configures the sign-in URL (`https://mcp.parallel.ai/mcp?login`) without an authentication header. If at least one agent has a supported file-based credential store, the CLI creates one user-owned API key on the `parallel-cli Users` app and shares it across those agents. It adds the key only to their credential files, not their MCP config. These files are private (`0600`) but not encrypted. You can revoke the key in [Parallel Platform](https://platform.parallel.ai/settings?tab=api-keys). Using `--force` replaces the Parallel MCP entry and any matching credentials in supported files; it does not revoke the prior key.

If the CLI can't create a key or can't safely write a recognized store, it prints how to sign in from that agent. Codex seeding requires existing `mcp_oauth_credentials_store = "file"` mode; the CLI leaves Codex's storage setting unchanged. Codex auto or keyring mode, Claude Code on macOS, and Antigravity App or IDE use in-agent sign-in. For Antigravity, the CLI seeds only the Antigravity CLI store.

If you're logged out or using API-key authentication, the command configures the unauthenticated, rate-limited free MCP. It does not copy your API key into the agents. To switch to authenticated MCP, unset `PARALLEL_API_KEY` if set, run `parallel-cli login`, and rerun `configure-mcp` with `--force`.
