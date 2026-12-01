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

With an active `parallel-cli login`, the command configures the sign-in URL (`https://mcp.parallel.ai/mcp?login`) without an authentication header. If at least one agent has a supported credential store, the CLI creates one user-owned API key on the `parallel-cli Users` app and shares it across those agents. It adds the key only to their credential stores, not their MCP config. File stores are private (`0600`) but not encrypted. You can revoke the key in [Parallel Platform](https://platform.parallel.ai/settings?tab=api-keys). Using `--force` replaces the Parallel MCP entry and matching credentials in supported stores; it does not revoke the prior key.

Each setup run gives its new key a unique name. If no agent saves the new key, the CLI tries to delete it and warns you if you need to revoke it manually.

On macOS, Claude Code and Codex in auto or keyring mode can use Keychain. The CLI uses the macOS Security framework directly, without passing credentials to a subprocess. macOS may ask you to approve access to the item. The CLI does not modify Claude Code's split Keychain storage or Codex's encrypted secrets backend. Codex file mode still uses its credential file on all platforms, and the CLI leaves Codex's storage setting unchanged. For Antigravity, the CLI seeds only the Antigravity CLI store.

If the CLI can't create a key or can't safely write a recognized store, it prints how to sign in from that agent.

If you're logged out or using API-key authentication, the command configures the unauthenticated, rate-limited free MCP. It does not copy your API key into the agents. To switch to authenticated MCP, unset `PARALLEL_API_KEY` if set, run `parallel-cli login`, and rerun `configure-mcp` with `--force`.
