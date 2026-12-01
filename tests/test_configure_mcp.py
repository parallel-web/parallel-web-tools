import json
import os
import re
import shlex
from dataclasses import replace
from hashlib import sha256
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
from parallel_web_tools.core.service import MintedMcpKey, ServiceApiError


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
    mint = Mock(return_value=MintedMcpKey("fixture-app", "fixture-key-id", "fixture-mcp-key"))
    delete = Mock()
    monkeypatch.setattr(mcp, "get_control_api_access_token", control)
    monkeypatch.setattr(mcp, "create_cli_mcp_key", mint)
    monkeypatch.setattr(mcp, "delete_cli_mcp_key", delete)
    monkeypatch.setattr("parallel_web_tools.cli.commands._auto_update", lambda: None)
    return SimpleNamespace(home=tmp_path, run=CliRunner().invoke, control=control, mint=mint, delete=delete)


def _assert_minted_for(setup, agents):
    setup.mint.assert_called_once()
    token, name = setup.mint.call_args.args
    assert token == "fixture-control"
    assert re.fullmatch(rf"parallel-cli MCP - {agents} - [0-9a-f]{{16}}", name)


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
    _assert_minted_for(setup, "codex claude")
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
    setup.mint.return_value = replace(setup.mint.return_value, secret="replacement-key")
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
    run = Mock(return_value=mcp.subprocess.CompletedProcess([], 36, stdout="", stderr="Keychain unavailable"))
    monkeypatch.setattr(mcp.subprocess, "run", run)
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


@pytest.fixture
def keychain(setup, monkeypatch):
    monkeypatch.setattr(mcp.sys, "platform", "darwin")
    monkeypatch.setenv("USER", "fixture-user")
    for name in (
        "CLAUDE_SECURESTORAGE_CONFIG_DIR",
        "CLAUDE_CODE_CUSTOM_OAUTH_URL",
        "USE_LOCAL_OAUTH",
        "USE_STAGING_OAUTH",
    ):
        monkeypatch.delenv(name, raising=False)
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    default = "/Users/fixture-user/Library/Keychains/login with spaces.keychain-db"
    items = {}
    writes = []

    def item(args):
        return args[args.index("-s") + 1], args[args.index("-a") + 1]

    def run(args, **kwargs):
        assert args[0] == "/usr/bin/security"
        assert "fixture-mcp-key" not in " ".join(args)
        assert kwargs["capture_output"]
        if args[1:] == ["default-keychain", "-d", "user"]:
            return mcp.subprocess.CompletedProcess(args, 0, stdout=f'    "{default}"\n')
        if args[1:3] == ["find-generic-password", "-w"]:
            key = item(args)
            if key[0] == "Codex MCP Credentials":
                assert args[-1] == default
            if key not in items:
                return mcp.subprocess.CompletedProcess(args, 44, stdout="")
            return mcp.subprocess.CompletedProcess(args, 0, stdout=items[key] + "\n")
        assert args == ["/usr/bin/security", "-i"]
        command = shlex.split(kwargs["input"])
        assert command[:2] == ["add-generic-password", "-U"]
        key = item(command)
        if key[0] == "Codex MCP Credentials":
            assert command[-1] == default
        items[key] = command[command.index("-w") + 1]
        writes.append(key)
        return mcp.subprocess.CompletedProcess(args, 0, stdout="")

    monkeypatch.setattr(mcp.subprocess, "run", run)
    return SimpleNamespace(items=items, writes=writes)


@pytest.mark.parametrize("mode", [None, "auto", "keyring"])
def test_macos_seeds_both_keychain_items(setup, keychain, mode):
    config = setup.home / ".codex/config.toml"
    config.parent.mkdir()
    if mode:
        config.write_text(f'mcp_oauth_credentials_store = "{mode}"\n')
    codex = ("Codex MCP Credentials", "parallel|beb12ae80b79ec1d")
    claude = ("Claude Code-credentials", "fixture-user")
    original = {
        "claudeAiOauth": {"accessToken": 'unrelated-"login"\\value'},
        "mcpOAuth": {"other": {"serverName": "other", "accessToken": "unrelated-mcp"}},
    }
    keychain.items[claude] = json.dumps(original)

    result = setup.run(main, ["configure-mcp", "codex", "claude"])

    assert result.exit_code == 0, result.output
    assert "mcp login parallel" not in result.output
    assert "fixture-mcp-key" not in result.output
    assert keychain.writes == [codex, claude]
    _assert_minted_for(setup, "codex claude")
    assert json.loads(keychain.items[codex]) == {
        "server_name": "parallel",
        "url": mcp.LOGIN_URL,
        "client_id": "parallel-cli",
        "token_response": {"access_token": "fixture-mcp-key", "token_type": "bearer"},
    }
    original["mcpOAuth"]["parallel|5b7bc15bc6d63a24"] = {
        "serverName": "parallel",
        "serverUrl": mcp.LOGIN_URL,
        "accessToken": "fixture-mcp-key",
    }
    assert json.loads(keychain.items[claude]) == original
    assert tomlkit.parse(config.read_text()).get("mcp_oauth_credentials_store") == mode
    assert mcp.LOGIN_URL in config.read_text()
    assert not config.with_name(".credentials.json").exists()
    assert not (setup.home / ".claude/.credentials.json").exists()

    setup.mint.return_value = replace(setup.mint.return_value, secret="rotated-fixture-key")
    result = setup.run(main, ["configure-mcp", "codex", "claude", "--force"])

    assert result.exit_code == 0, result.output
    assert json.loads(keychain.items[codex])["token_response"]["access_token"] == "rotated-fixture-key"
    original["mcpOAuth"]["parallel|5b7bc15bc6d63a24"]["accessToken"] = "rotated-fixture-key"
    assert json.loads(keychain.items[claude]) == original


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        ("{broken", "macOS Keychain item is not valid JSON"),
        ('{"claudeAiOauth": {}, "keychainOverflow": {"slot": "a"}}', "Claude uses a split macOS Keychain item"),
    ],
)
def test_macos_preserves_unsupported_claude_item(setup, keychain, monkeypatch, content, reason):
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(setup.home / "claude"))
    monkeypatch.setenv("CLAUDE_SECURESTORAGE_CONFIG_DIR", "/Users/fixture-user/Claude Profile")
    digest = sha256(b"/Users/fixture-user/Claude Profile").hexdigest()[:8]
    item = (f"Claude Code-credentials-{digest}", "fixture-user")
    keychain.items[item] = content

    result = setup.run(main, ["configure-mcp", "claude", "--force"])

    assert result.exit_code == 0, result.output
    assert reason in result.output
    assert "claude mcp login parallel" in result.output
    assert keychain.items == {item: content}
    assert keychain.writes == []
    setup.mint.assert_not_called()


@pytest.mark.parametrize(
    ("failure", "reason"),
    [
        ("exit", "could not update the macOS Keychain item (security exit 51)"),
        ("timeout", "timed out trying to update the macOS Keychain item"),
        ("changed", "macOS Keychain item is not valid JSON"),
        ("length", "merged macOS Keychain item exceeds the security stdin command limit"),
    ],
)
def test_macos_claude_reports_write_failure_without_secrets(setup, keychain, monkeypatch, failure, reason):
    item = ("Claude Code-credentials", "fixture-user")
    store_secret = "private-claude-token"
    secret = store_secret * 220 if failure == "length" else store_secret
    original = json.dumps({"claudeAiOauth": {"accessToken": secret}})
    keychain.items[item] = original
    run_security = mcp.subprocess.run
    reads = 0

    def run(args, **kwargs):
        nonlocal reads
        if args[1:3] == ["find-generic-password", "-w"]:
            reads += 1
            if reads == 2 and failure == "changed":
                return mcp.subprocess.CompletedProcess(args, 0, stdout="not JSON " + store_secret)
        if args[1:] == ["-i"]:
            if failure == "exit":
                return mcp.subprocess.CompletedProcess(args, 51, stdout="", stderr=kwargs["input"])
            if failure == "timeout":
                raise mcp.subprocess.TimeoutExpired(args, 15, stderr=kwargs["input"])
        return run_security(args, **kwargs)

    monkeypatch.setattr(mcp.subprocess, "run", run)
    result = setup.run(main, ["configure-mcp", "claude", "--force"])

    assert result.exit_code == 0, result.output
    assert reason in result.output
    assert "claude mcp login parallel" in result.output
    assert store_secret not in result.output
    assert "fixture-mcp-key" not in result.output
    assert keychain.items == {item: original}
    assert keychain.writes == []
    assert reads == 2
    setup.mint.assert_called_once()
    setup.delete.assert_called_once_with("fixture-control", setup.mint.return_value)


def test_macos_codex_leaves_encrypted_secrets_backend_alone(setup, keychain):
    config = setup.home / ".codex/config.toml"
    config.parent.mkdir()
    config.write_text('mcp_oauth_credentials_store = "keyring"\n[features]\nsecret_auth_storage = true\n')

    result = setup.run(main, ["configure-mcp", "codex"])

    assert result.exit_code == 0, result.output
    assert "codex mcp login parallel" in result.output
    assert keychain.writes == []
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
    setup.delete.assert_not_called()
    config = json.loads((setup.home / ".config/opencode/opencode.json").read_text())
    assert config["mcp"]["servers"]["parallel"] == {"url": f"{mcp.MCP_URL}?login", "type": "remote"}


def test_macos_claude_force_reports_mint_failure_without_changing_keychain(setup, keychain):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    setup.mint.side_effect = ServiceApiError(
        "fixture-sensitive-response",
        safe_reason="create key: HTTP 409: An active API key with this name already exists",
    )
    item = ("Claude Code-credentials", "fixture-user")
    content = json.dumps(
        {
            "mcpOAuth": {
                "parallel|5b7bc15bc6d63a24": {
                    "serverName": "parallel",
                    "serverUrl": mcp.LOGIN_URL,
                    "accessToken": "fixture-old-key",
                },
            },
        }
    )
    keychain.items[item] = content

    result = setup.run(main, ["configure-mcp", "claude", "--force"])

    assert result.exit_code == 0, result.output
    assert "Could not create a Parallel API key (create key: HTTP 409: An active API key" in result.output
    assert "claude mcp login parallel" in result.output
    assert "fixture-sensitive-response" not in result.output
    assert "fixture-old-key" not in result.output
    _assert_minted_for(setup, "claude")
    setup.delete.assert_not_called()
    assert keychain.items[item] == content
    assert keychain.writes == []


def test_mcp_retry_uses_a_new_valid_name_even_when_cleanup_fails(setup, monkeypatch):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    setup.delete.side_effect = OSError("fixture-sensitive-response")
    codex_dir = setup.home / ".codex"
    codex_dir.mkdir()
    (codex_dir / "config.toml").write_text('mcp_oauth_credentials_store = "file"\n')
    monkeypatch.setattr(mcp.sys, "platform", "linux")
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/agy" if name == "agy" else None)
    write = Mock(side_effect=PermissionError)
    monkeypatch.setattr(mcp.CredentialStore, "write", write)
    args = ["configure-mcp", *mcp.AGENTS, "--force"]

    names = []
    for _ in range(2):
        result = setup.run(main, args)
        assert result.exit_code == 0, result.output
        name = setup.mint.call_args.args[1]
        assert len(name) <= 64
        assert re.fullmatch(r"[A-Za-z0-9 _-]+", name)
        assert f'Could not delete unused Parallel API key "{name}"' in result.output
        assert "fixture-sensitive-response" not in result.output
        assert "fixture-mcp-key" not in result.output
        names.append(name)

    assert names[0] != names[1]
    assert setup.mint.call_count == setup.delete.call_count == 2
    assert write.call_count == 2 * len(mcp.AGENTS)


def test_partial_store_failure_keeps_shared_key(setup, monkeypatch):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    write = mcp.CredentialStore.write

    def write_except_pi(store, key, force):
        if store.agent == "pi":
            raise PermissionError
        write(store, key, force)

    monkeypatch.setattr(mcp.CredentialStore, "write", write_except_pi)
    result = setup.run(main, ["configure-mcp", "opencode", "pi"])

    assert result.exit_code == 0, result.output
    assert "pi mcp login parallel" in result.output
    assert not (setup.home / ".pi/agent/mcp-auth.json").exists()
    assert "fixture-mcp-key" in (setup.home / ".local/share/opencode/mcp-auth.json").read_text()
    setup.delete.assert_not_called()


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
