import json
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import tomlkit
from click.testing import CliRunner

from parallel_web_tools.cli import configure_mcp as mcp
from parallel_web_tools.cli.commands import main
from parallel_web_tools.core import credentials
from parallel_web_tools.core.auth import get_control_api_access_token


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    for name in (
        "CODEX_HOME",
        "CLAUDE_CONFIG_DIR",
        "PI_CODING_AGENT_DIR",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "OPENCODE_CONFIG",
        "OPENCODE_CONFIG_DIR",
        "PARALLEL_API_KEY",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(mcp.shutil, "which", lambda _: None)
    control = Mock(side_effect=mcp.ReauthenticationRequired())
    mint = Mock(return_value="fixture-mcp-key")
    monkeypatch.setattr(mcp, "get_control_api_access_token", control)
    monkeypatch.setattr(mcp, "create_cli_mcp_key", mint)
    monkeypatch.setattr("parallel_web_tools.cli.commands._auto_update", lambda: None)
    return SimpleNamespace(home=tmp_path, run=CliRunner().invoke, control=control, mint=mint)


@pytest.mark.parametrize(
    ("agent", "relative", "nesting", "url_field", "attrs"),
    [
        ("codex", ".codex/config.toml", ("mcp_servers",), "url", {}),
        ("claude", ".claude.json", ("mcpServers",), "url", {"type": "http"}),
        ("antigravity", ".gemini/config/mcp_config.json", ("mcpServers",), "serverUrl", {}),
        ("pi", ".pi/agent/mcp.json", ("mcpServers",), "url", {}),
        ("opencode", ".config/opencode/opencode.json", ("mcp", "servers"), "url", {"type": "remote", "oauth": False}),
    ],
)
def test_free_configuration_for_each_agent(setup, agent, relative, nesting, url_field, attrs):
    result = setup.run(main, ["configure-mcp", agent])
    assert result.exit_code == 0, result.output
    assert "unauthenticated, free Parallel MCP" in result.output
    assert "parallel-cli login" in result.output
    path = setup.home / relative
    if os.name != "nt":
        assert path.stat().st_mode & 0o777 == 0o600
    data = tomlkit.parse(path.read_text()).unwrap() if agent == "codex" else json.loads(path.read_text())
    for field in nesting:
        data = data[field]
    assert data["parallel"] == {url_field: mcp.MCP_URL, **attrs}
    setup.mint.assert_not_called()


def test_oauth_key_shared_preserving_unrelated_config_and_skip_until_force(setup):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    claude = setup.home / ".claude.json"
    claude.write_text('{"projects": {"one": {}}, "mcpServers": {"other": {"command": "example"}}}')
    codex = setup.home / ".codex" / "config.toml"
    codex.parent.mkdir()
    codex.write_text(
        '# keep this comment\nmodel = "other"\nmcp_oauth_credentials_store = "file"\n'
        '[mcp_servers.other]\ncommand = "example"\n'
    )
    claude_store = setup.home / ".claude/.credentials.json"
    claude_store.parent.mkdir()
    other = {"mcpOAuth": {"other|hash": {"accessToken": "other-key"}}, "claudeAiOauth": {"accessToken": "local-key"}}
    claude_store.write_text(json.dumps(other))
    codex_store = codex.with_name(".credentials.json")
    args = ["configure-mcp", "codex", "claude", "codex"]
    result = setup.run(main, args)
    assert result.exit_code == 0, result.output
    setup.mint.assert_called_once_with("fixture-control", "parallel-cli MCP - codex claude")
    assert "fixture-mcp-key" not in result.output
    claude_data = json.loads(claude.read_text())
    assert claude_data["projects"] == {"one": {}}
    assert claude_data["mcpServers"]["other"] == {"command": "example"}
    assert claude_data["mcpServers"]["parallel"] == {"url": mcp.LOGIN_URL, "type": "http"}
    assert "# keep this comment" in codex.read_text()
    codex_data = tomlkit.parse(codex.read_text()).unwrap()
    assert codex_data["model"] == "other"
    assert codex_data["mcp_oauth_credentials_store"] == "file"
    assert codex_data["mcp_servers"]["other"] == {"command": "example"}
    assert codex_data["mcp_servers"]["parallel"] == {"url": mcp.LOGIN_URL}
    claude_state = json.loads(claude_store.read_text())
    assert claude_state["claudeAiOauth"] == other["claudeAiOauth"]
    assert claude_state["mcpOAuth"]["other|hash"] == other["mcpOAuth"]["other|hash"]
    assert claude_state["mcpOAuth"]["parallel|5b7bc15bc6d63a24"] == {
        "serverName": "parallel",
        "serverUrl": mcp.LOGIN_URL,
        "accessToken": "fixture-mcp-key",
    }
    assert json.loads(codex_store.read_text()) == {
        "parallel|beb12ae80b79ec1d": {
            "server_name": "parallel",
            "server_url": mcp.LOGIN_URL,
            "client_id": "parallel-cli",
            "access_token": "fixture-mcp-key",
        }
    }
    paths = (claude, codex, claude_store, codex_store)
    before = tuple(path.read_bytes() for path in paths)
    result = setup.run(main, args)
    assert result.exit_code == 0
    assert result.output.count("already configured") == 2
    assert tuple(path.read_bytes() for path in paths) == before
    setup.control.assert_called_once()
    setup.mint.assert_called_once()
    codex_state = json.loads(codex_store.read_text())
    codex_state["legacy-parallel"] = {**next(iter(codex_state.values())), "access_token": "prior-codex-key"}
    codex_state["unrelated"] = {**codex_state["legacy-parallel"], "server_name": "other"}
    codex_store.write_text(json.dumps(codex_state))
    setup.mint.return_value = "replacement-key"
    result = setup.run(main, [*args, "--force"])
    assert result.exit_code == 0, result.output
    assert setup.mint.call_count == 2
    assert "replacement-key" not in result.output
    assert "replacement-key" not in claude.read_text()
    assert "replacement-key" in claude_store.read_text()
    assert "replacement-key" in codex_store.read_text()
    assert "fixture-mcp-key" not in claude_store.read_text()
    assert "fixture-mcp-key" not in codex_store.read_text()
    updated_codex_state = json.loads(codex_store.read_text())
    assert "legacy-parallel" not in updated_codex_state
    assert updated_codex_state["unrelated"] == codex_state["unrelated"]


@pytest.mark.parametrize(
    ("agent", "path", "store", "entry_key", "entry"),
    [
        (
            "antigravity",
            ".gemini/config/mcp_config.json",
            ".gemini/antigravity-cli/mcp_oauth_tokens.json",
            mcp.LOGIN_URL,
            {"token": {"access_token": "fixture-mcp-key", "token_type": "Bearer"}},
        ),
        (
            "pi",
            ".pi/agent/mcp.json",
            ".pi/agent/mcp-auth.json",
            f"mcp__parallel|{mcp.LOGIN_URL}",
            {"tokens": {"access_token": "fixture-mcp-key", "token_type": "Bearer"}},
        ),
        (
            "opencode",
            ".config/opencode/opencode.json",
            ".local/share/opencode/mcp-auth.json",
            "parallel",
            {"serverUrl": mcp.LOGIN_URL, "tokens": {"accessToken": "fixture-mcp-key"}},
        ),
    ],
)
def test_oauth_native_store(setup, monkeypatch, agent, path, store, entry_key, entry):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/agy" if name == "agy" else None)
    credentials_path = setup.home / store
    credentials_path.parent.mkdir(parents=True)
    credentials_path.write_text(json.dumps({"other": entry}))
    credentials_path.chmod(0o644)
    result = setup.run(main, ["configure-mcp", agent])
    assert result.exit_code == 0, result.output
    assert "fixture-mcp-key" not in result.output
    assert "fixture-mcp-key" not in (setup.home / path).read_text()
    assert mcp.LOGIN_URL in (setup.home / path).read_text()
    if agent == "opencode":
        assert json.loads((setup.home / path).read_text())["mcp"]["servers"]["parallel"] == {
            "type": "remote",
            "url": mcp.LOGIN_URL,
        }
    assert json.loads(credentials_path.read_text()) == {"other": entry, entry_key: entry}
    if os.name != "nt":
        assert credentials_path.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize(
    "mode", ["", 'mcp_oauth_credentials_store = "auto"\n', 'mcp_oauth_credentials_store = "keyring"\n']
)
def test_keyring_modes_fall_back_without_minting(setup, monkeypatch, mode):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp.sys, "platform", "darwin")
    config = setup.home / ".codex/config.toml"
    config.parent.mkdir()
    config.write_text(mode)
    result = setup.run(main, ["configure-mcp", "codex", "claude"])
    assert result.exit_code == 0, result.output
    assert "codex mcp login parallel" in result.output
    assert "claude mcp login parallel" in result.output
    assert config.read_text().startswith(mode)
    assert mcp.LOGIN_URL in config.read_text()
    assert not config.with_name(".credentials.json").exists()
    assert not (setup.home / ".claude/.credentials.json").exists()
    setup.mint.assert_not_called()


@pytest.mark.parametrize(
    "content", ["{broken", '{"mcpOAuth": []}', '{"mcpOAuth": {"parallel": {"unknown": 1}}}', '{"unrecognized": {}}']
)
def test_unrecognized_store_falls_back_and_is_preserved(setup, content):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    store = setup.home / ".claude/.credentials.json"
    store.parent.mkdir()
    store.write_text(content)
    result = setup.run(main, ["configure-mcp", "claude", "--force"])
    assert result.exit_code == 0, result.output
    assert "claude mcp login parallel" in result.output
    assert store.read_text() == content
    assert mcp.LOGIN_URL in (setup.home / ".claude.json").read_text()
    setup.mint.assert_not_called()


def test_environment_key_overrides_login_and_is_not_copied(setup, monkeypatch):
    monkeypatch.setenv("PARALLEL_API_KEY", "fixture-user-key")
    result = setup.run(main, ["configure-mcp", "claude"])
    assert result.exit_code == 0
    assert "Unset PARALLEL_API_KEY" in result.output
    assert "fixture-user-key" not in result.output
    assert "fixture-user-key" not in (setup.home / ".claude.json").read_text()
    setup.control.assert_not_called()
    setup.mint.assert_not_called()


def test_legacy_stored_key_is_not_copied(setup, monkeypatch):
    monkeypatch.setattr(mcp, "get_control_api_access_token", get_control_api_access_token)
    monkeypatch.setattr(credentials, "CREDENTIALS_FILE", setup.home / "auth.json")
    monkeypatch.setattr(credentials, "LEGACY_CREDENTIALS_FILE", setup.home / "credentials.json")
    credentials.LEGACY_CREDENTIALS_FILE.write_text('{"access_token": "fixture-old-key"}')
    result = setup.run(main, ["configure-mcp", "claude"])
    assert result.exit_code == 0
    assert "unauthenticated, free Parallel MCP" in result.output
    assert "fixture-old-key" not in (setup.home / ".claude.json").read_text()
    setup.mint.assert_not_called()


def test_mint_failure_uses_agent_oauth(setup):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    setup.mint.side_effect = ValueError("fixture-sensitive-response")
    result = setup.run(main, ["configure-mcp", "opencode"])
    assert result.exit_code == 0, result.output
    assert "Sign in to Parallel from each agent" in result.output
    assert "opencode mcp auth parallel" in result.output
    assert "fixture-sensitive-response" not in result.output
    config = json.loads((setup.home / ".config/opencode/opencode.json").read_text())
    assert config["mcp"]["servers"]["parallel"] == {"url": f"{mcp.MCP_URL}?login", "type": "remote"}


def test_all_detects_only_installed_agents(setup, monkeypatch):
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/" + name if name in ("agy", "pi") else None)
    result = setup.run(main, ["configure-mcp", "--all"])
    assert result.exit_code == 0, result.output
    assert "antigravity: configured" in result.output
    assert "pi: configured" in result.output
    assert "codex:" not in result.output
    assert not (setup.home / ".codex").exists()


def test_no_targets_does_not_check_auth(setup, monkeypatch):
    monkeypatch.setattr(mcp, "_installed", lambda *args: False)
    result = setup.run(main, ["configure-mcp", "--all"])
    assert result.exit_code == 0
    assert "No supported coding agents detected" in result.output
    setup.control.assert_not_called()


@pytest.mark.parametrize("args", [[], ["claude", "--all"], ["unknown"]])
def test_invalid_targets_do_not_check_auth(setup, args):
    assert setup.run(main, ["configure-mcp", *args]).exit_code == 2
    setup.control.assert_not_called()


def test_invalid_config_is_not_overwritten_even_with_force(setup):
    path = setup.home / ".claude.json"
    path.write_text('{"mcpServers": false}')
    result = setup.run(main, ["configure-mcp", "claude", "--force"])
    assert result.exit_code == 1
    assert "could not read a valid configuration" in result.output
    assert path.read_text() == '{"mcpServers": false}'
    setup.control.assert_not_called()


def test_legacy_opencode_config_preserves_other_entries(setup, monkeypatch):
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/opencode" if name == "opencode" else None)
    version = Mock(return_value=SimpleNamespace(stdout="1.9.0\n"))
    monkeypatch.setattr(mcp.subprocess, "run", version)
    monkeypatch.setenv("PARALLEL_API_KEY", "fixture-env-key")
    path = setup.home / ".config/opencode/opencode.jsonc"
    path.parent.mkdir(parents=True)
    path.write_text('// OpenCode config\n{"mcp": {"other": {"type": "remote", "url": "https://example.com"},},}')
    result = setup.run(main, ["configure-mcp", "opencode"])
    assert result.exit_code == 0, result.output
    assert "PARALLEL_API_KEY" not in version.call_args.kwargs["env"]
    servers = json.loads(path.read_text())["mcp"]
    assert servers["other"] == {"type": "remote", "url": "https://example.com"}
    assert servers["parallel"] == {"url": mcp.MCP_URL, "type": "remote", "oauth": False}
