"""Install the Parallel MCP in user-level coding agent configuration."""

import json
import os
import re
import shutil
import subprocess
import tempfile
from collections.abc import MutableMapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import click
import json5
import tomlkit
from tomlkit.exceptions import TOMLKitError

from parallel_web_tools.core.auth import ReauthenticationRequired, get_control_api_access_token
from parallel_web_tools.core.service import create_cli_mcp_key

AGENTS = ("codex", "claude", "antigravity", "pi", "opencode")
MCP_URL = "https://mcp.parallel.ai/mcp"


@dataclass
class AgentConfig:
    name: str
    path: Path
    data: MutableMapping[str, Any]
    servers: MutableMapping[str, Any]

    def write(self, url: str, key: str | None) -> None:
        entry: dict[str, Any] = {"url": url}
        if self.name == "antigravity":
            entry = {"serverUrl": url}
        elif self.name == "claude":
            entry["type"] = "http"
        elif self.name == "opencode":
            entry.update(type="remote", oauth=url.endswith("?login"))
        if key:
            header_field = "http_headers" if self.name == "codex" else "headers"
            entry[header_field] = {"Authorization": f"Bearer {key}"}
        self.servers["parallel"] = entry
        content = tomlkit.dumps(self.data) if self.name == "codex" else json.dumps(self.data, indent=2) + "\n"
        _write_private(self.path, content)


def _write_private(path: Path, content: str) -> None:
    path = path.resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(content)
        os.replace(temp_name, path)
    finally:
        Path(temp_name).unlink(missing_ok=True)


def _env_path(name: str, default: Path) -> Path:
    value = os.environ.get(name)
    return Path(value).expanduser() if value else default


def _paths() -> dict[str, Path]:
    home = Path.home()
    claude_dir = _env_path("CLAUDE_CONFIG_DIR", home)
    antigravity = home / ".gemini" / "config" / "mcp_config.json"
    legacy_antigravity = home / ".gemini" / "antigravity" / "mcp_config.json"
    if not antigravity.exists() and legacy_antigravity.exists():
        antigravity = legacy_antigravity
    opencode_dir = _env_path("OPENCODE_CONFIG_DIR", _env_path("XDG_CONFIG_HOME", home / ".config") / "opencode")
    opencode = opencode_dir / "opencode.json"
    if (opencode_dir / "opencode.jsonc").exists():
        opencode = opencode_dir / "opencode.jsonc"
    return {
        "codex": _env_path("CODEX_HOME", home / ".codex") / "config.toml",
        "claude": claude_dir / ".claude.json",
        "antigravity": antigravity,
        "pi": _env_path("PI_CODING_AGENT_DIR", home / ".pi" / "agent") / "mcp.json",
        "opencode": _env_path("OPENCODE_CONFIG", opencode),
    }


def _installed(name: str, path: Path) -> bool:
    if shutil.which(name) or path.is_file():
        return True
    if name == "antigravity":
        return bool(
            shutil.which("agy")
            or (Path.home() / ".local" / "bin" / "agy").is_file()
            or (Path.home() / ".gemini" / "antigravity").is_dir()
            or Path("/Applications/Antigravity.app").is_dir()
        )
    return False


def _opencode_legacy() -> bool:
    binary = shutil.which("opencode")
    if binary:
        env = {key: value for key, value in os.environ.items() if key != "PARALLEL_API_KEY"}
        try:
            result = subprocess.run(
                [binary, "--version"], capture_output=True, text=True, timeout=5, check=True, env=env
            )
        except (OSError, subprocess.SubprocessError):
            return False
        version = re.search(r"\b(\d+)\.(\d+)\.(\d+)\b", result.stdout)
        if version:
            return tuple(map(int, version.groups())) < (1, 19, 6)
    return False


def _load_config(name: str, path: Path) -> AgentConfig:
    try:
        content = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        content = ""
    if name == "codex":
        data = tomlkit.parse(content)
    elif not content.strip():
        data = {}
    elif name == "opencode":
        data = json5.loads(content, allow_duplicate_keys=False)
    else:
        data = json.loads(content)
    if not isinstance(data, MutableMapping):
        raise ValueError("Expected an object")
    parent_key = {"codex": "mcp_servers", "opencode": "mcp"}.get(name, "mcpServers")
    servers = _mapping(data, parent_key)
    if name == "opencode" and not _opencode_legacy():
        servers = _mapping(servers, "servers")
    return AgentConfig(name, path, data, servers)


def _mapping(parent: MutableMapping[str, Any], key: str) -> MutableMapping[str, Any]:
    value = parent.setdefault(key, {})
    if not isinstance(value, MutableMapping):
        raise ValueError("Expected a server map")
    return value


def _connection(agents: list[str]) -> tuple[str, str | None]:
    env_key = bool(os.environ.get("PARALLEL_API_KEY"))
    if not env_key:
        try:
            token = get_control_api_access_token()
        except ReauthenticationRequired:
            pass
        except Exception:
            raise click.ClickException(
                "Could not validate the Parallel login. Try again or run parallel-cli login."
            ) from None
        else:
            try:
                return MCP_URL, create_cli_mcp_key(token, f"parallel-cli MCP ({', '.join(agents)})")
            except Exception:
                click.echo(
                    "Warning: Could not create a Parallel API key. Sign in to Parallel from each agent to use the MCP.",
                    err=True,
                )
                return f"{MCP_URL}?login", None
    unset = "Unset PARALLEL_API_KEY, " if env_key else ""
    login = "then run" if env_key else "Run"
    click.echo(
        f"Warning: Configuring the unauthenticated, free Parallel MCP. {unset}{login} parallel-cli login "
        "and rerun configure-mcp with --force to enable authenticated MCP.",
        err=True,
    )
    return MCP_URL, None


@click.command()
@click.argument("agents", nargs=-1, type=click.Choice(AGENTS))
@click.option("--all", "all_agents", is_flag=True, help="Configure all detected agents.")
@click.option("--force", is_flag=True, help="Replace existing Parallel MCP entries.")
def configure_mcp(agents: tuple[str, ...], all_agents: bool, force: bool) -> None:
    """Set up the Parallel MCP in coding agents."""
    if all_agents == bool(agents):
        raise click.UsageError("Specify one or more agents or --all, but not both.")
    paths = _paths()
    names = [name for name in AGENTS if _installed(name, paths[name])] if all_agents else list(dict.fromkeys(agents))
    if not names:
        click.echo("No supported coding agents detected.")
        return
    pending = []
    failed = False
    for name in names:
        try:
            config = _load_config(name, paths[name])
        except (OSError, ValueError, TOMLKitError):
            click.echo(f"{name}: could not read a valid configuration at {paths[name]}.", err=True)
            failed = True
            continue
        if "parallel" in config.servers and not force:
            click.echo(f"{name}: Parallel MCP already configured (use --force to replace it).")
        else:
            pending.append(config)
    if pending:
        url, key = _connection([config.name for config in pending])
        for config in pending:
            try:
                config.write(url, key)
            except (OSError, ValueError, TOMLKitError):
                click.echo(f"{config.name}: could not write configuration at {config.path}.", err=True)
                failed = True
            else:
                click.echo(f"{config.name}: configured Parallel MCP in {config.path}.")
    if failed:
        raise click.ClickException("Some agents could not be configured.")
