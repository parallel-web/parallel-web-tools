# Configure Parallel MCP

Configure the Parallel MCP for the coding agents installed on your machine:

```bash
parallel-cli configure-mcp --all
```

Or name one or more agents explicitly:

```bash
parallel-cli configure-mcp codex claude
```

CLI targets are `codex`, `claude` (Claude Code), `antigravity`, `pi` (0.99.0 or later), and `opencode`. Desktop targets are `claude-desktop`, `codex-desktop`, and `antigravity-desktop`. The command updates user-level configuration and leaves other MCP servers alone. It skips any existing server named `parallel`; pass `--force` to replace that entry. Restart or reload the agent after configuring it.

## Desktop apps

Desktop-only setup uses `https://mcp.parallel.ai/mcp?login` even if you aren't signed in to `parallel-cli`. It doesn't create an API key. Complete sign-in in the app.

| Target | Configuration and sign-in |
| --- | --- |
| `claude-desktop` | The command prints the steps for [Customize → Connectors → Add custom connector](https://support.claude.com/en/articles/11175166-getting-started-with-custom-connectors-using-remote-mcp). Add **Parallel**, paste the URL, and choose **Sign in now**. On Team or Enterprise, an owner must first add it for the organization. Claude's [local JSON file](https://modelcontextprotocol.io/docs/develop/connect-local-servers) is for local stdio servers, so the command leaves it alone and doesn't install a bridge. |
| `codex-desktop` | The [Codex app and CLI](https://developers.openai.com/codex/mcp) share the Streamable HTTP entry in `~/.codex/config.toml` (`%USERPROFILE%\.codex\config.toml` on Windows), or the configured `CODEX_HOME`. In the app, open **Settings → MCP servers** and select **Authenticate** for `parallel`. A WSL CLI uses its own Linux home unless you point it at the Windows Codex home. |
| `antigravity-desktop` | Writes a Streamable HTTP `serverUrl` to [`~/.gemini/config/mcp_config.json`](https://antigravity.google/docs/mcp) in your home directory. Open **Customizations → Installed → MCP Servers → Authenticate**, complete the flow in your browser, and paste the code back in Antigravity if prompted. |

Claude's local `claude_desktop_config.json` is under `~/Library/Application Support/Claude` on macOS, `%APPDATA%\Claude` on Windows, and `~/.config/Claude` (or `$XDG_CONFIG_HOME/Claude`) on Linux. The command uses the directory as a detection hint only.

`--all` checks for common app installation or profile locations on macOS, Linux, and Windows. If it misses an app installed elsewhere, name its target explicitly. When an app and its CLI both target the same config file, the command writes it once and uses the CLI's auth mode. To switch just that shared entry to app-managed OAuth when the CLI is logged out or uses API-key authentication, select the desktop target explicitly with `--force`.

## CLI agents

With an active `parallel-cli login`, the command adds the sign-in URL (`https://mcp.parallel.ai/mcp?login`) without an authentication header. Where automatic sign-in is supported, the CLI creates one user-owned API key on the `parallel-cli Users` app and saves it separately from the MCP config. For file-based setups, those files are private (`0600`) but not encrypted. You can revoke the key in [Parallel Platform](https://platform.parallel.ai/settings?tab=api-keys). Using `--force` replaces the Parallel MCP entry and any matching automatic sign-in details; it does not revoke the prior key.

Each setup run gives its new key a unique name. If no agent saves the new key, the CLI tries to delete it and warns you if you need to revoke it manually.

When you need to sign in yourself, the command prints the next step. On macOS, the command can set up Claude Code automatically if its existing sign-in data can be updated safely. Otherwise, run `claude mcp login parallel`. For Codex, run `codex mcp login parallel` when prompted. The command can set up Codex sign-in automatically if Codex is already configured to save sign-in details to a file.

If you're logged out or using API-key authentication, the command configures the unauthenticated, rate-limited free MCP. It does not copy your API key into the agents. To switch to authenticated MCP, unset `PARALLEL_API_KEY` if set, run `parallel-cli login`, and rerun `configure-mcp` with `--force`.

OpenCode merges settings from multiple files. If more than one user configuration file defines `parallel`, keep the entry in one of the files listed by the command before retrying with `--force`.

If you set `OPENCODE_CONFIG_CONTENT`, edit that inline config directly or unset the variable before running the command.

If an OpenCode config uses `{env:...}` or `{file:...}` in top-level keys or MCP server names, edit the config directly or use literal names and retry. For manual setup, add a `remote` server named `parallel` under `mcp`. Use `https://mcp.parallel.ai/mcp` with `"oauth": false` for free access, or use `https://mcp.parallel.ai/mcp?login` and run `opencode mcp auth parallel` to sign in. Substitutions in values are preserved.
