import ctypes
import json
import os
import re
import subprocess
from collections import Counter
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import json5
import pytest
import tomlkit
from click.testing import CliRunner

from parallel_web_tools.cli import configure_mcp as mcp
from parallel_web_tools.cli.commands import main
from parallel_web_tools.core import credentials
from parallel_web_tools.core.auth import TokenResponse, get_control_api_access_token
from parallel_web_tools.core.service import ServiceApiError
from parallel_web_tools.core.service_types import CreateOAuthCredentialResponse

AUDIENCE = "https://api.parallel.ai"
ISSUER = "https://platform.parallel.ai/getServiceKeys"
TOKEN_ENDPOINT = f"{ISSUER}/token"
NOW = 1_800_000_000
EXPIRES_AT = NOW + 3600


def _expected_entry(agent):
    access, refresh, client = "fixture-access-token", f"fixture-rotated-{agent}-1", f"fixture-{agent}-1"
    if agent == "claude":
        return {
            "serverName": "parallel",
            "serverUrl": mcp.LOGIN_URL,
            "clientId": client,
            "accessToken": access,
            "refreshToken": refresh,
            "expiresAt": EXPIRES_AT * 1000,
            "scope": "*",
            "issuer": ISSUER,
            "discoveryState": {"authorizationServerUrl": ISSUER, "oauthMetadataFound": True},
        }
    if agent == "codex":
        return {
            "server_name": "parallel",
            "server_url": mcp.LOGIN_URL,
            "issuer": ISSUER,
            "client_id": client,
            "access_token": access,
            "refresh_token": refresh,
            "expires_at": EXPIRES_AT * 1000,
            "scopes": ["*"],
        }
    if agent == "antigravity":
        return {
            "client_id": client,
            "token_url": TOKEN_ENDPOINT,
            "auth_style": 1,
            "token": {
                "access_token": access,
                "refresh_token": refresh,
                "token_type": "Bearer",
                "expiry": "2027-01-15T09:00:00Z",
            },
        }
    if agent == "opencode":
        return {
            "serverUrl": mcp.LOGIN_URL,
            "clientInfo": {"clientId": client},
            "tokens": {"accessToken": access, "refreshToken": refresh, "expiresAt": EXPIRES_AT, "scope": "*"},
        }
    return {
        "clientInformation": {"client_id": client, "token_endpoint_auth_method": "none"},
        "tokens": {
            "access_token": access,
            "refresh_token": refresh,
            "token_type": "Bearer",
            "expires_in": 3600,
            "scope": "*",
        },
        "tokensExpireAt": EXPIRES_AT * 1000,
        "discovery": {"authorizationServerUrl": ISSUER},
    }


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setattr(mcp.sys, "platform", "linux")
    for name in (
        "CODEX_HOME",
        "APPDATA",
        "LOCALAPPDATA",
        "CLAUDE_CONFIG_DIR",
        "CLAUDE_SECURESTORAGE_CONFIG_DIR",
        "CLAUDE_CODE_CUSTOM_OAUTH_URL",
        "USE_LOCAL_OAUTH",
        "USE_STAGING_OAUTH",
        "PI_CODING_AGENT_DIR",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "OPENCODE_CONFIG",
        "OPENCODE_CONFIG_CONTENT",
        "OPENCODE_CONFIG_DIR",
        "PARALLEL_API_KEY",
        "PARALLEL_API_URL",
        "PARALLEL_PLATFORM_URL",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(mcp.shutil, "which", lambda _: None)
    control = Mock(side_effect=mcp.ReauthenticationRequired())
    registrations = Counter()
    created = {}

    def register_client(name):
        agent = name.removeprefix("parallel-cli MCP - ")
        registrations[agent] += 1
        return f"fixture-{agent}-{registrations[agent]}"

    def provision_credential(token, client_id, audience):
        created[client_id] = CreateOAuthCredentialResponse.model_validate(
            {
                "credential_id": f"credential-{client_id}",
                "app_id": "fixture-app",
                "app_name": "parallel-cli Users",
                "created_by_user_id": "fixture-user",
                "is_service_scoped": False,
                "audience": audience,
                "scopes": ["*"],
                "client_id": client_id,
                "token_endpoint": TOKEN_ENDPOINT,
                "refresh_token": f"{client_id}-initial",
                "refresh_token_expires_at": "2027-02-15T09:00:00Z",
                "created_at": "2027-01-15T08:00:00Z",
            }
        )
        return created[client_id]

    def refresh_token(_, client_id, __):
        return TokenResponse(
            "fixture-access-token", client_id.replace("fixture-", "fixture-rotated-", 1), 3600, 0, 0, "fixture-org"
        )

    register = Mock(side_effect=register_client)
    provision = Mock(side_effect=provision_credential)
    refresh = Mock(side_effect=refresh_token)
    revoke = Mock()
    monkeypatch.setattr(mcp, "time", SimpleNamespace(time=lambda: NOW))
    monkeypatch.setattr(mcp, "get_control_api_access_token", control)
    monkeypatch.setattr(mcp, "register_client", register)
    monkeypatch.setattr(mcp, "provision_cli_oauth_credential", provision)
    monkeypatch.setattr(mcp, "refresh_access_token", refresh)
    monkeypatch.setattr(mcp, "delete_oauth_credential", revoke)
    monkeypatch.setattr("parallel_web_tools.cli.commands._auto_update", lambda: None)
    return SimpleNamespace(
        home=tmp_path,
        run=CliRunner().invoke,
        control=control,
        register=register,
        provision=provision,
        refresh=refresh,
        revoke=revoke,
        created=created,
    )


def _assert_provisioned_for(setup, agents):
    names = agents.split()
    assert setup.register.call_args_list == [call(f"parallel-cli MCP - {name}") for name in names]
    assert setup.provision.call_args_list == [call("fixture-control", f"fixture-{name}-1", AUDIENCE) for name in names]
    assert setup.refresh.call_args_list == [
        call(f"fixture-{name}-1-initial", f"fixture-{name}-1", TOKEN_ENDPOINT) for name in names
    ]


@pytest.mark.parametrize(
    ("agent", "relative", "nesting", "url_field", "attrs"),
    [
        ("codex", ".codex/config.toml", ("mcp_servers",), "url", {}),
        ("claude", ".claude.json", ("mcpServers",), "url", {"type": "http"}),
        ("antigravity", ".gemini/config/mcp_config.json", ("mcpServers",), "serverUrl", {}),
        ("pi", ".pi/agent/mcp.json", ("mcpServers",), "url", {}),
        ("opencode", ".config/opencode/opencode.json", ("mcp",), "url", {"type": "remote", "oauth": False}),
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
    setup.provision.assert_not_called()


def test_oauth_credentials_preserve_unrelated_config_and_skip_until_force(setup):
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
    _assert_provisioned_for(setup, "codex claude")
    assert "fixture-access-token" not in result.output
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
    assert claude_state["mcpOAuth"]["parallel|5b7bc15bc6d63a24"] == _expected_entry("claude")
    assert json.loads(codex_store.read_text()) == {"parallel|beb12ae80b79ec1d": _expected_entry("codex")}
    paths = (claude, codex, claude_store, codex_store)
    before = tuple(path.read_bytes() for path in paths)
    result = setup.run(main, args)
    assert result.exit_code == 0
    assert "Already set up (use --force to replace)" in result.output
    assert result.output.count("  ↺ ") == 2
    assert tuple(path.read_bytes() for path in paths) == before
    setup.control.assert_called_once()
    assert setup.provision.call_count == 2
    codex_state = json.loads(codex_store.read_text())
    codex_state["legacy-parallel"] = {**next(iter(codex_state.values())), "access_token": "prior-codex-key"}
    codex_state["unrelated"] = {**codex_state["legacy-parallel"], "server_name": "other"}
    codex_store.write_text(json.dumps(codex_state))
    refresh = setup.refresh.side_effect
    setup.refresh.side_effect = lambda *args: replace(refresh(*args), access_token="replacement-key")
    result = setup.run(main, [*args, "--force"])
    assert result.exit_code == 0, result.output
    assert setup.provision.call_count == 4
    assert "replacement-key" not in result.output
    assert "replacement-key" not in claude.read_text()
    assert "replacement-key" in claude_store.read_text()
    assert "replacement-key" in codex_store.read_text()
    assert "fixture-access-token" not in claude_store.read_text()
    assert "fixture-access-token" not in codex_store.read_text()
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
            _expected_entry("antigravity"),
        ),
        (
            "pi",
            ".pi/agent/mcp.json",
            ".pi/agent/mcp-auth.json",
            f"mcp__parallel|{mcp.LOGIN_URL}",
            _expected_entry("pi"),
        ),
        (
            "opencode",
            ".config/opencode/opencode.json",
            ".local/share/opencode/mcp-auth.json",
            "parallel",
            _expected_entry("opencode"),
        ),
    ],
)
def test_oauth_native_store(setup, monkeypatch, agent, path, store, entry_key, entry):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/agy" if name == "agy" else None)
    monkeypatch.setattr(mcp, "_agent_version", lambda _: (1, 0, 0))
    credentials_path = setup.home / store
    credentials_path.parent.mkdir(parents=True)
    credentials_path.write_text(json.dumps({"other": entry}))
    credentials_path.chmod(0o644)
    result = setup.run(main, ["configure-mcp", agent])
    assert result.exit_code == 0, result.output
    assert "fixture-access-token" not in result.output
    assert "fixture-access-token" not in (setup.home / path).read_text()
    assert mcp.LOGIN_URL in (setup.home / path).read_text()
    if agent == "opencode":
        assert json.loads((setup.home / path).read_text())["mcp"]["parallel"] == {
            "type": "remote",
            "url": mcp.LOGIN_URL,
        }
    assert json.loads(credentials_path.read_text()) == {"other": entry, entry_key: entry}
    if os.name != "nt":
        assert credentials_path.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize("mode", ["", "auto", "keyring"])
def test_macos_keychain_stores_use_agent_oauth_without_provisioning(setup, monkeypatch, mode):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp.sys, "platform", "darwin")
    load_framework = Mock(side_effect=AssertionError("unexpected Keychain framework access"))
    monkeypatch.setenv("USER", "fixture-user")
    run = Mock(return_value=SimpleNamespace(returncode=44, stdout=""))
    monkeypatch.setattr(ctypes, "CDLL", load_framework)
    monkeypatch.setattr(mcp.subprocess, "run", run)
    codex_config = setup.home / ".codex/config.toml"
    codex_config.parent.mkdir()
    if mode:
        codex_config.write_text(f'mcp_oauth_credentials_store = "{mode}"\n')
    else:
        codex_config.write_text("")
    credential_paths = (codex_config.with_name(".credentials.json"), setup.home / ".claude/.credentials.json")
    for path in credential_paths:
        path.parent.mkdir(exist_ok=True)
        path.write_text('{"unrelated": "fixture-old-key"}')

    result = setup.run(main, ["configure-mcp", "codex", "claude", "--force"])

    assert result.exit_code == 0, result.output
    assert "codex mcp login parallel" in result.output
    assert "claude mcp login parallel" in result.output
    assert "✓ Codex        → sign in: codex mcp login parallel" in result.output
    assert "Could not set up sign-in automatically. → sign in: claude mcp login parallel" in result.output
    assert not re.search(
        r"keychain|keyring|credential store", result.output.replace(str(setup.home), "~"), re.IGNORECASE
    )
    assert "fixture-old-key" not in result.output
    assert tomlkit.parse(codex_config.read_text()).get("mcp_oauth_credentials_store") == (mode or None)
    assert mcp.LOGIN_URL in codex_config.read_text()
    assert json.loads((setup.home / ".claude.json").read_text())["mcpServers"]["parallel"] == {
        "type": "http",
        "url": mcp.LOGIN_URL,
    }
    for path in credential_paths:
        assert path.read_text() == '{"unrelated": "fixture-old-key"}'
    setup.provision.assert_not_called()
    setup.revoke.assert_not_called()
    load_framework.assert_not_called()
    run.assert_called_once_with(
        ["/usr/bin/security", "find-generic-password", "-a", "fixture-user", "-w", "-s", "Claude Code-credentials"],
        input=None,
        stdin=mcp.subprocess.DEVNULL,
        capture_output=True,
        encoding="utf-8",
        timeout=15,
    )


def test_macos_still_seeds_codex_file_mode(setup, monkeypatch):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp.sys, "platform", "darwin")
    monkeypatch.setattr(mcp.subprocess, "run", Mock(return_value=SimpleNamespace(returncode=44, stdout="")))
    config = setup.home / ".codex/config.toml"
    config.parent.mkdir()
    config.write_text('mcp_oauth_credentials_store = "file"\n')

    result = setup.run(main, ["configure-mcp", "codex", "claude"])

    assert result.exit_code == 0, result.output
    assert "codex mcp login parallel" not in result.output
    assert "claude mcp login parallel" in result.output
    _assert_provisioned_for(setup, "codex")
    stored = json.loads(config.with_name(".credentials.json").read_text())
    assert stored["parallel|beb12ae80b79ec1d"]["access_token"] == "fixture-access-token"
    assert not (setup.home / ".claude/.credentials.json").exists()
    setup.revoke.assert_not_called()


@pytest.mark.parametrize("command_length", [4032, 4034])
def test_macos_claude_updates_latest_credentials_on_either_side_of_stdin_limit(setup, monkeypatch, command_length):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp.sys, "platform", "darwin")
    monkeypatch.setenv("USER", "fixture-user")
    monkeypatch.setenv("CLAUDE_SECURESTORAGE_CONFIG_DIR", "/tmp/cafe\u0301")
    entry_key = "parallel|5b7bc15bc6d63a24"
    original = {
        "claudeAiOauth": {"accessToken": "fixture-claude-login"},
        "mcpOAuth": {
            "other": {"serverName": "café", "accessToken": "fixture-other-token"},
            entry_key: {"serverName": "parallel", "accessToken": "fixture-old-key"},
        },
    }
    service = "Claude Code-credentials-0873cca0"
    prefix = f'add-generic-password -U -a "fixture-user" -s "{service}" -X "'
    expected = {**original, "mcpOAuth": {**original["mcpOAuth"], entry_key: _expected_entry("claude")}}
    unpadded = len(prefix) + 2 * len(json.dumps(expected, separators=(",", ":"))) + 2
    original["claudeAiOauth"]["accessToken"] += "a" * ((command_length - unpadded) // 2)
    before_provision = {**original, "claudeAiOauth": {"accessToken": "fixture-older-login"}}
    run = Mock(
        side_effect=[
            SimpleNamespace(returncode=0, stdout=json.dumps(before_provision)),
            SimpleNamespace(returncode=0, stdout=json.dumps(original).encode().hex() + "\n"),
            SimpleNamespace(returncode=0, stdout=""),
        ]
    )
    monkeypatch.setattr(mcp.subprocess, "run", run)
    result = setup.run(main, ["configure-mcp", "claude", "--force"])

    assert result.exit_code == 0, result.output
    assert all(
        secret not in result.output
        for secret in ("fixture-claude-login", "fixture-other-token", "fixture-access-token")
    )
    _assert_provisioned_for(setup, "claude")
    reads = run.call_args_list[:2]
    for read in reads:
        assert read.args == (["/usr/bin/security", "find-generic-password", "-a", "fixture-user", "-w", "-s", service],)
        assert read.kwargs["input"] is None
    assert run.call_count == 3
    assert "claude mcp login parallel" not in result.output
    setup.revoke.assert_not_called()
    write = run.call_args_list[2]
    if command_length <= 4032:
        assert write.args == (["/usr/bin/security", "-i"],)
        command = write.kwargs["input"]
        assert command.startswith(prefix)
        assert command.endswith('"\n')
        value = command[len(prefix) : -2]
    else:
        argv = write.args[0]
        assert argv[:-1] == [
            "/usr/bin/security",
            "add-generic-password",
            "-U",
            "-a",
            "fixture-user",
            "-s",
            service,
            "-X",
        ]
        assert write.kwargs["input"] is None
        value = argv[-1]
        command = f'{prefix}{value}"\n'
    assert len(command) == command_length
    decoded = bytes.fromhex(value).decode("ascii")
    assert json.loads(decoded) == expected


@pytest.mark.parametrize(
    "content",
    [
        "not json fixture-other-token",
        '{"claudeAiOauth":{},"keychainOverflow":{}}',
    ],
)
def test_macos_claude_does_not_write_unrecognized_or_split_data(setup, monkeypatch, content):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp.sys, "platform", "darwin")
    run = Mock(return_value=SimpleNamespace(returncode=0, stdout=content))
    monkeypatch.setattr(mcp.subprocess, "run", run)
    result = setup.run(main, ["configure-mcp", "claude"])

    assert result.exit_code == 0, result.output
    assert mcp.LOGIN_URL in (setup.home / ".claude.json").read_text()
    assert "→ sign in: claude mcp login parallel" in result.output
    assert "fixture-other-token" not in result.output
    assert run.call_count == 1
    setup.provision.assert_not_called()
    setup.revoke.assert_not_called()


@pytest.mark.parametrize("oversized", [False, True])
def test_macos_claude_revokes_unstored_oauth_without_printing_it(setup, monkeypatch, oversized):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp.sys, "platform", "darwin")
    if oversized:
        refresh = setup.refresh.side_effect
        setup.refresh.side_effect = lambda *args: replace(refresh(*args), access_token="fixture-access-token" * 256)
    security = Mock(
        side_effect=[
            SimpleNamespace(returncode=0, stdout='{"claudeAiOauth":{}}'),
            SimpleNamespace(returncode=0, stdout='{"claudeAiOauth":{}}'),
            SimpleNamespace(returncode=1, stdout="fixture-access-token"),
        ]
    )
    monkeypatch.setattr(mcp.subprocess, "run", security)
    result = setup.run(main, ["configure-mcp", "claude"])

    assert result.exit_code == 0, result.output
    assert "→ sign in: claude mcp login parallel" in result.output
    assert "fixture-access-token" not in result.output
    assert security.call_count == 3
    _assert_provisioned_for(setup, "claude")
    setup.revoke.assert_called_once_with("fixture-control", setup.created["fixture-claude-1"])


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
    assert "Could not set up sign-in automatically. → sign in: claude mcp login parallel" in result.output
    assert not re.search(r"keychain|keyring|credential store", result.output, re.IGNORECASE)
    assert store.read_text() == content
    assert mcp.LOGIN_URL in (setup.home / ".claude.json").read_text()
    setup.provision.assert_not_called()


def test_environment_key_overrides_login_and_is_not_copied(setup, monkeypatch):
    monkeypatch.setenv("PARALLEL_API_KEY", "fixture-user-key")
    result = setup.run(main, ["configure-mcp", "claude"])
    assert result.exit_code == 0
    assert "Unset PARALLEL_API_KEY" in result.output
    assert "fixture-user-key" not in result.output
    assert "fixture-user-key" not in (setup.home / ".claude.json").read_text()
    setup.control.assert_not_called()
    setup.provision.assert_not_called()


def test_legacy_stored_key_is_not_copied(setup, monkeypatch):
    monkeypatch.setattr(mcp, "get_control_api_access_token", get_control_api_access_token)
    monkeypatch.setattr(credentials, "CREDENTIALS_FILE", setup.home / "auth.json")
    monkeypatch.setattr(credentials, "LEGACY_CREDENTIALS_FILE", setup.home / "credentials.json")
    credentials.LEGACY_CREDENTIALS_FILE.write_text('{"access_token": "fixture-old-key"}')
    result = setup.run(main, ["configure-mcp", "claude"])
    assert result.exit_code == 0
    assert "unauthenticated, free Parallel MCP" in result.output
    assert "fixture-old-key" not in (setup.home / ".claude.json").read_text()
    setup.provision.assert_not_called()


def test_provision_failure_uses_agent_oauth(setup):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    setup.provision.side_effect = ValueError("fixture-sensitive-response")
    result = setup.run(main, ["configure-mcp", "opencode"])
    assert result.exit_code == 0, result.output
    assert "Could not set up sign-in automatically" in result.output
    assert "opencode mcp auth parallel" in result.output
    assert "fixture-sensitive-response" not in result.output
    setup.revoke.assert_not_called()
    config = json.loads((setup.home / ".config/opencode/opencode.json").read_text())
    assert config["mcp"]["parallel"] == {"url": f"{mcp.MCP_URL}?login", "type": "remote"}


@pytest.mark.parametrize("failure", ["registration", "endpoint", "refresh"])
def test_failed_oauth_setup_falls_back_and_revokes_only_created_credentials(setup, failure):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    if failure == "registration":
        setup.register.side_effect = ValueError("fixture-sensitive-response")
    elif failure == "endpoint":
        provision = setup.provision.side_effect
        setup.provision.side_effect = lambda *args: provision(*args).model_copy(
            update={"token_endpoint": "https://untrusted.invalid/token"}
        )
    else:
        setup.refresh.side_effect = ValueError("fixture-sensitive-response")

    result = setup.run(main, ["configure-mcp", "opencode"])

    assert result.exit_code == 0, result.output
    assert "opencode mcp auth parallel" in result.output
    assert "fixture-sensitive-response" not in result.output
    assert not (setup.home / ".local/share/opencode/mcp-auth.json").exists()
    if failure != "refresh":
        setup.refresh.assert_not_called()
    if failure == "registration":
        setup.provision.assert_not_called()
        setup.revoke.assert_not_called()
    else:
        assert setup.revoke.call_args.args[1].credential_id == "credential-fixture-opencode-1"
        setup.revoke.assert_called_once()


def test_claude_force_reports_provision_failure_without_changing_file_store(setup, monkeypatch):
    monkeypatch.setattr(mcp.sys, "platform", "linux")
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    setup.provision.side_effect = ServiceApiError(
        "fixture-sensitive-response",
        safe_reason="create OAuth credential: HTTP 401: Access token expired",
    )
    store = setup.home / ".claude/.credentials.json"
    store.parent.mkdir()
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
    store.write_text(content)

    result = setup.run(main, ["configure-mcp", "claude", "--force"])

    assert result.exit_code == 0, result.output
    assert (
        "Could not create a Parallel OAuth credential (create OAuth credential: HTTP 401: Access token expired)"
        in result.output
    )
    assert "claude mcp login parallel" in result.output
    assert "fixture-sensitive-response" not in result.output
    assert "fixture-old-key" not in result.output
    setup.provision.assert_called_once_with("fixture-control", "fixture-claude-1", AUDIENCE)
    setup.refresh.assert_not_called()
    setup.revoke.assert_not_called()
    assert store.read_text() == content


def test_mcp_retry_uses_new_client_registrations_even_when_cleanup_fails(setup, monkeypatch):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    setup.revoke.side_effect = OSError("fixture-sensitive-response")
    codex_dir = setup.home / ".codex"
    codex_dir.mkdir()
    (codex_dir / "config.toml").write_text('mcp_oauth_credentials_store = "file"\n')
    monkeypatch.setattr(mcp.sys, "platform", "linux")
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/agy" if name == "agy" else None)
    monkeypatch.setattr(mcp, "_agent_version", lambda _: (1, 0, 0))
    write = Mock(side_effect=PermissionError)
    monkeypatch.setattr(mcp.CredentialStore, "write", write)
    args = ["configure-mcp", *mcp.AGENTS, "--force"]

    for _ in range(2):
        result = setup.run(main, args)
        assert result.exit_code == 0, result.output
        assert result.output.count("Could not revoke the unused Parallel OAuth credential") == len(mcp.AGENTS)
        assert "fixture-sensitive-response" not in result.output
        assert "fixture-access-token" not in result.output

    ids = [request.args[1] for request in setup.provision.call_args_list]
    assert len(set(ids)) == setup.revoke.call_count == 2 * len(mcp.AGENTS)
    assert write.call_count == 2 * len(mcp.AGENTS)


def test_partial_store_failure_revokes_only_failed_agents_credential(setup, monkeypatch):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp, "_agent_version", lambda _: (1, 0, 0))
    write = mcp.CredentialStore.write

    def write_except_pi(store, key, force):
        if store.agent == "pi":
            raise PermissionError
        write(store, key, force)

    monkeypatch.setattr(mcp.CredentialStore, "write", write_except_pi)
    result = setup.run(main, ["configure-mcp", "opencode", "pi"])

    assert result.exit_code == 0, result.output
    assert "pi mcp login parallel" in result.output
    assert "Could not set up sign-in automatically. → sign in: pi mcp login parallel" in result.output
    assert not (setup.home / ".pi/agent/mcp-auth.json").exists()
    assert "fixture-access-token" in (setup.home / ".local/share/opencode/mcp-auth.json").read_text()
    setup.revoke.assert_called_once_with("fixture-control", setup.created["fixture-pi-1"])


def test_all_detects_only_installed_agents(setup, monkeypatch):
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/" + name if name in ("agy", "pi") else None)
    monkeypatch.setattr(mcp.subprocess, "run", Mock(return_value=SimpleNamespace(stdout="0.99.0\n")))
    result = setup.run(main, ["configure-mcp", "--all"])
    assert result.exit_code == 0, result.output
    assert "✓ Antigravity CLI" in result.output
    assert "✓ Pi" in result.output
    assert "– Codex" in result.output
    assert not (setup.home / ".codex").exists()


@pytest.mark.parametrize(("targets", "exit_code"), [(["pi", "claude"], 1), (["--all"], 0)])
def test_pi_without_native_mcp_is_skipped(setup, monkeypatch, targets, exit_code):
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/" + name if name in ("pi", "claude") else None)
    version = Mock(return_value=SimpleNamespace(stdout="0.85.0\n"))
    monkeypatch.setattr(mcp.subprocess, "run", version)
    monkeypatch.setenv("PARALLEL_API_KEY", "fixture-env-key")

    result = setup.run(main, ["configure-mcp", *targets])

    assert result.exit_code == exit_code, result.output
    assert "Update to Pi 0.99.0 or later" in result.output
    assert "✓ Claude Code" in result.output
    assert not (setup.home / ".pi").exists()
    assert "PARALLEL_API_KEY" not in version.call_args.kwargs["env"]
    setup.provision.assert_not_called()


def test_desktop_only_uses_native_oauth_even_with_api_key_auth(setup, monkeypatch):
    monkeypatch.setattr(mcp.sys, "platform", "darwin")
    monkeypatch.setenv("PARALLEL_API_KEY", "fixture-env-key")
    desktop_config = setup.home / "Library/Application Support/Claude/claude_desktop_config.json"
    desktop_config.parent.mkdir(parents=True)
    desktop_config.write_text('{"mcpServers":{"other":{"command":"example"}}}')
    monkeypatch.setattr(ctypes, "CDLL", Mock(side_effect=AssertionError("unexpected Keychain framework access")))
    monkeypatch.setattr(mcp.subprocess, "run", Mock(side_effect=AssertionError("unexpected subprocess")))
    result = setup.run(main, ["configure-mcp", *mcp.DESKTOP_TARGETS, "--force"])

    assert result.exit_code == 0, result.output
    assert f"Add custom connector. Name it Parallel, enter {mcp.LOGIN_URL}" in result.output
    assert "Settings → MCP servers" in result.output
    assert "Customizations → Installed → MCP Servers" in result.output
    assert desktop_config.read_text() == '{"mcpServers":{"other":{"command":"example"}}}'
    codex = setup.home / ".codex/config.toml"
    anti = setup.home / ".gemini/config/mcp_config.json"
    assert tomlkit.parse(codex.read_text()).unwrap()["mcp_servers"]["parallel"] == {"url": mcp.LOGIN_URL}
    assert json.loads(anti.read_text()) == {"mcpServers": {"parallel": {"serverUrl": mcp.LOGIN_URL}}}
    assert "fixture-env-key" not in result.output
    assert not (setup.home / ".codex/.credentials.json").exists()
    assert not (setup.home / ".gemini/antigravity-cli/mcp_oauth_tokens.json").exists()
    setup.control.assert_not_called()
    setup.provision.assert_not_called()


def test_all_detects_macos_desktop_apps_without_treating_shared_configs_as_cli_installs(setup, monkeypatch):
    monkeypatch.setattr(mcp.sys, "platform", "darwin")
    is_dir = Path.is_dir
    monkeypatch.setattr(Path, "is_dir", lambda path: path.parent != Path("/Applications") and is_dir(path))
    for app in ("Claude", "Codex", "Antigravity"):
        (setup.home / f"Applications/{app}.app").mkdir(parents=True)
    first = setup.run(main, ["configure-mcp", "--all"])
    second = setup.run(main, ["configure-mcp", "--all", "--force"])

    for result in (first, second):
        assert result.exit_code == 0, result.output
        assert "✗ Claude Desktop" in result.output
        assert "✓ Codex app" in result.output
        assert "✓ Antigravity app" in result.output
        assert "  – Codex" in result.output.splitlines()
        assert "– Antigravity CLI" in result.output
    setup.control.assert_not_called()
    setup.provision.assert_not_called()


def test_all_detects_windows_desktop_apps(setup, monkeypatch):
    monkeypatch.setattr(mcp.sys, "platform", "win32")
    roaming = setup.home / "roaming"
    local = setup.home / "local"
    monkeypatch.setenv("APPDATA", str(roaming))
    monkeypatch.setenv("LOCALAPPDATA", str(local))
    (roaming / "Claude").mkdir(parents=True)
    (local / "Packages/OpenAI.Codex_2p2nqsd0c76g0").mkdir(parents=True)
    exe = local / "Programs/Antigravity/Antigravity.exe"
    exe.parent.mkdir(parents=True)
    exe.touch()
    result = setup.run(main, ["configure-mcp", "--all"])

    assert result.exit_code == 0, result.output
    assert all(mcp.AGENT_LABELS[name] in result.output for name in mcp.DESKTOP_TARGETS)
    assert not (roaming / "Claude/claude_desktop_config.json").exists()
    setup.provision.assert_not_called()


def test_all_detects_linux_desktop_executables_without_provisioning(setup, monkeypatch):
    monkeypatch.setattr(mcp.sys, "platform", "linux")
    executables = {"claude-desktop", "chatgpt", "antigravity"}
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/" + name if name in executables else None)
    result = setup.run(main, ["configure-mcp", "--all"])

    assert result.exit_code == 0, result.output
    assert all(mcp.AGENT_LABELS[name] in result.output for name in mcp.DESKTOP_TARGETS)
    assert "– Antigravity CLI" in result.output
    setup.control.assert_not_called()
    setup.provision.assert_not_called()


@pytest.mark.parametrize("authenticated", [True, False])
def test_shared_desktop_and_cli_configs_written_once_preserving_cli_auth(setup, monkeypatch, authenticated):
    monkeypatch.setattr(mcp.sys, "platform", "linux")
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/agy" if name == "agy" else None)
    if authenticated:
        setup.control.side_effect = None
        setup.control.return_value = "fixture-control"
    codex = setup.home / ".codex/config.toml"
    codex.parent.mkdir()
    codex.write_text('mcp_oauth_credentials_store = "file"\n[mcp_servers.other]\ncommand = "example"\n')
    write = Mock(side_effect=mcp.AgentConfig.write)
    monkeypatch.setattr(mcp.AgentConfig, "write", lambda config, url: write(config, url))
    result = setup.run(
        main, ["configure-mcp", "codex-desktop", "codex", "antigravity", "antigravity-desktop", "--force"]
    )

    assert result.exit_code == 0, result.output
    assert all(
        f"✓ {mcp.AGENT_LABELS[name]}" in result.output
        for name in ("codex", "codex-desktop", "antigravity", "antigravity-desktop")
    )
    assert write.call_count == 2
    assert tomlkit.parse(codex.read_text()).unwrap()["mcp_servers"]["other"] == {"command": "example"}
    if authenticated:
        _assert_provisioned_for(setup, "codex antigravity")
        assert "Settings → MCP servers" in result.output
        assert "Customizations → Installed → MCP Servers" in result.output
        assert all(call.args[1] == mcp.LOGIN_URL for call in write.call_args_list)
    else:
        setup.provision.assert_not_called()
        assert "unauthenticated, free Parallel MCP" in result.output
        assert "parallel-cli configure-mcp codex-desktop --force" in result.output
        assert all(call.args[1] == mcp.MCP_URL for call in write.call_args_list)


@pytest.mark.parametrize("installed", [False, True])
def test_antigravity_cli_uses_current_config_with_an_existing_legacy_ide_file(setup, monkeypatch, installed):
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/agy" if installed and name == "agy" else None)
    legacy = setup.home / ".gemini/antigravity/mcp_config.json"
    current = setup.home / ".gemini/config/mcp_config.json"
    legacy.parent.mkdir(parents=True)
    original = '{"mcpServers":{"other":{"command":"example"}}}'
    legacy.write_text(original)

    result = setup.run(main, ["configure-mcp", "antigravity"])

    assert result.exit_code == 0, result.output
    entry = {"serverUrl": mcp.MCP_URL}
    if installed:
        assert json.loads(current.read_text()) == {"mcpServers": {"parallel": entry}}
        assert legacy.read_text() == original
    else:
        assert not current.exists()
        assert json.loads(legacy.read_text()) == {"mcpServers": {"other": {"command": "example"}, "parallel": entry}}


def test_antigravity_accepts_current_cli_jsonc_config(setup):
    config = setup.home / ".gemini/config/mcp_config.json"
    config.parent.mkdir(parents=True)
    config.write_text(
        '// Antigravity config\n{"mcpServers": {"other": {"command": "example",}, '
        '"parallel": {"serverUrl": "https://other.invalid/mcp"},},}\n'
    )
    before = config.read_bytes()
    args = ["configure-mcp", "antigravity"]

    skipped = setup.run(main, args)
    assert skipped.exit_code == 0, skipped.output
    assert "↺ Antigravity CLI" in skipped.output
    assert config.read_bytes() == before

    replaced = setup.run(main, [*args, "--force"])
    assert replaced.exit_code == 0, replaced.output
    assert json.loads(config.read_text()) == {
        "mcpServers": {"other": {"command": "example"}, "parallel": {"serverUrl": mcp.MCP_URL}}
    }


def test_no_targets_does_not_check_auth(setup, monkeypatch):
    monkeypatch.setattr(mcp, "_installed", lambda *args: False)
    result = setup.run(main, ["configure-mcp", "--all"])
    assert result.exit_code == 0
    assert result.output.startswith("Not installed\n")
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


def test_flat_opencode_config_preserves_other_entries(setup, monkeypatch):
    monkeypatch.setenv("PARALLEL_API_KEY", "fixture-env-key")
    path = setup.home / ".config/opencode/opencode.jsonc"
    path.parent.mkdir(parents=True)
    path.write_text('// OpenCode config\n{"mcp": {"other": {"type": "remote", "url": "https://example.com"},},}')
    result = setup.run(main, ["configure-mcp", "opencode"])
    assert result.exit_code == 0, result.output
    servers = json5.loads(path.read_text())["mcp"]
    assert path.read_text().startswith("// OpenCode config\n")
    assert servers["other"] == {"type": "remote", "url": "https://example.com"}
    assert servers["parallel"] == {"url": mcp.MCP_URL, "type": "remote", "oauth": False}


def test_opencode_preserves_raw_substitutions_and_escaped_braces(setup):
    path = setup.home / ".config/opencode/opencode.jsonc"
    path.parent.mkdir(parents=True)
    original = r"""{
  // OpenCode resolves substitutions before it parses JSONC.
  "username": "{file:./café.txt}",
  "instructions": ["\u007bfile:./literal.txt}"],
  "mcp": {
    "servers": {
      "parallel": {"type": "remote", "url": "https://example.invalid/mcp"}
      /* Preserve neighboring trivia when removing the duplicate. */
    },
    "parallel": {"type": "remote", "url": "https://example.invalid/mcp"}
  }
}
"""
    path.write_text(original, encoding="utf-8")
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"

    result = setup.run(main, ["configure-mcp", "opencode", "--force"])

    assert result.exit_code == 0, result.output
    changed = path.read_text(encoding="utf-8")
    assert '"username": "{file:./café.txt}"' in changed
    assert r'"instructions": ["\u007bfile:./literal.txt}"]' in changed
    assert "/* Preserve neighboring trivia when removing the duplicate. */" in changed
    servers = json5.loads(changed)["mcp"]
    assert servers == {"servers": {}, "parallel": {"type": "remote", "url": mcp.LOGIN_URL}}
    _assert_provisioned_for(setup, "opencode")


@pytest.mark.parametrize("options", [[], ["--force"]])
@pytest.mark.parametrize(
    ("document", "has_literal_entry"),
    [
        ('{"{env:FIXTURE_SCOPE}": {"parallel": {"enabled": false}}}', False),
        ('{"mcp": {"{env:FIXTURE_NAME}": {"enabled": false}}}', False),
        ('{"mcp": {"servers": {"{file:./name.txt}": {"enabled": false}}}}', False),
        ('{"mcp": {"parallel": {"enabled": false}, "servers": {"{env:FIXTURE_NAME}": {"enabled": false}}}}', True),
    ],
)
def test_opencode_substituted_keys_leave_all_layers_intact(setup, monkeypatch, document, has_literal_entry, options):
    directory = setup.home / ".config/opencode"
    directory.mkdir(parents=True)
    lower = directory / "config.json"
    upper = directory / "opencode.jsonc"
    monkeypatch.setenv("FIXTURE_SCOPE", "mcp")
    monkeypatch.setenv("FIXTURE_NAME", "parallel")
    (directory / "name.txt").write_text("parallel")
    lower.write_text(document)
    upper.write_text('{"autoupdate": false}')
    before = (lower.read_bytes(), upper.read_bytes())

    result = setup.run(main, ["configure-mcp", "opencode", "--verbose", *options])

    if has_literal_entry and not options:
        assert result.exit_code == 0, result.output
        assert "↺ OpenCode" in result.output
    else:
        assert result.exit_code == 1, result.output
        assert str(lower.resolve()) in result.output
        assert "Edit the OpenCode config directly" in result.output
    assert (lower.read_bytes(), upper.read_bytes()) == before
    setup.control.assert_not_called()
    setup.provision.assert_not_called()


@pytest.mark.parametrize("force", [False, True])
def test_opencode_inline_config_leaves_files_untouched(setup, monkeypatch, force):
    directory = setup.home / ".config/opencode"
    directory.mkdir(parents=True)
    path = directory / "opencode.jsonc"
    original = b'{"autoupdate": false}\n'
    path.write_bytes(original)
    monkeypatch.setenv(
        "OPENCODE_CONFIG_CONTENT",
        '{"mcp":{"parallel":{"type":"remote","url":"https://private-fixture.invalid"}}}',
    )

    options = ["--force", "claude"] if force else []
    result = setup.run(main, ["configure-mcp", "opencode", *options])

    assert result.exit_code == 1, result.output
    assert "unset OPENCODE_CONFIG_CONTENT" in result.output
    assert "private-fixture.invalid" not in result.output
    assert path.read_bytes() == original
    if force:
        assert "✓ Claude Code" in result.output
    else:
        setup.control.assert_not_called()
    setup.provision.assert_not_called()


def test_opencode_preserves_existing_parallel_in_lower_priority_config(setup):
    directory = setup.home / ".config/opencode"
    directory.mkdir(parents=True)
    lower = directory / "opencode.json"
    upper = directory / "opencode.jsonc"
    existing = {"type": "remote", "url": "https://example.invalid/mcp", "headers": {"X-Fixture": "dummy-only"}}
    lower.write_text(json.dumps({"mcp": {"parallel": existing}}))
    upper.write_text('{"autoupdate": false}')
    before = (lower.read_bytes(), upper.read_bytes())

    result = setup.run(main, ["configure-mcp", "opencode"])

    assert result.exit_code == 0, result.output
    assert "↺ OpenCode" in result.output
    assert (lower.read_bytes(), upper.read_bytes()) == before
    setup.control.assert_not_called()


def test_opencode_uses_compatible_layout_without_a_client_on_path(setup):
    path = setup.home / ".config/opencode/opencode.json"
    path.parent.mkdir(parents=True)
    path.write_text('{"autoupdate": false}')

    result = setup.run(main, ["configure-mcp", "--all"])

    assert result.exit_code == 0, result.output
    assert json.loads(path.read_text())["mcp"]["parallel"]["url"] == mcp.MCP_URL


def test_opencode_multi_file_force_preserves_config_if_replacement_cannot_be_written(setup, monkeypatch):
    directory = setup.home / ".config/opencode"
    directory.mkdir(parents=True)
    lower = directory / "opencode.json"
    upper = directory / "opencode.jsonc"
    existing = {"type": "remote", "url": "https://example.invalid/mcp", "headers": {"X-Fixture": "dummy-only"}}
    for path in (lower, upper):
        path.write_text(json.dumps({"mcp": {"parallel": existing}}))
    before = (lower.read_bytes(), upper.read_bytes())
    write = mcp._write_private

    def fail_target_write(path, content):
        if path == upper.resolve():
            raise PermissionError
        write(path, content)

    monkeypatch.setattr(mcp, "_write_private", fail_target_write)

    result = setup.run(main, ["configure-mcp", "opencode", "--force", "--verbose"])

    assert result.exit_code == 1
    assert (lower.read_bytes(), upper.read_bytes()) == before
    assert str(lower.resolve()) in result.output
    assert str(upper.resolve()) in result.output
    assert "dummy-only" not in result.output
    setup.control.assert_not_called()


def test_opencode_force_replaces_both_parallel_entries_in_one_file(setup, monkeypatch):
    directory = setup.home / ".config/opencode"
    directory.mkdir(parents=True)
    lower = directory / "config.json"
    upper = directory / "opencode.jsonc"
    custom = setup.home / "custom.json"
    monkeypatch.setenv("OPENCODE_CONFIG", str(custom))
    existing = {"type": "remote", "url": "https://example.invalid/mcp", "headers": {"X-Fixture": "dummy-only"}}
    other = {"type": "local", "command": ["example"]}
    lower.write_text(json.dumps({"mcp": {"other": other}}))
    upper.write_text(json.dumps({"mcp": {"servers": {"another": other}}}))
    custom.write_text(json.dumps({"mcp": {"parallel": existing, "servers": {"parallel": existing, "more": other}}}))
    before = (lower.read_bytes(), upper.read_bytes())

    result = setup.run(main, ["configure-mcp", "opencode", "--force"])

    assert result.exit_code == 0, result.output
    assert "✓ OpenCode" in result.output
    assert (lower.read_bytes(), upper.read_bytes()) == before
    data = json.loads(custom.read_text())["mcp"]
    assert data["parallel"] == {"type": "remote", "url": mcp.MCP_URL, "oauth": False}
    assert data["servers"] == {"more": other}


def test_opencode_force_stops_before_replacing_url_if_a_lower_layer_is_invalid(setup):
    directory = setup.home / ".config/opencode"
    directory.mkdir(parents=True)
    lower = directory / "config.json"
    upper = directory / "opencode.jsonc"
    existing = {"type": "remote", "url": "https://example.invalid/mcp", "headers": {"X-Fixture": "dummy-only"}}
    lower.write_text('{"mcp": false}')
    upper.write_text(json.dumps({"mcp": {"servers": {"parallel": existing}}}))
    before = (lower.read_bytes(), upper.read_bytes())
    result = setup.run(main, ["configure-mcp", "opencode", "--force", "--verbose"])

    assert result.exit_code == 1
    assert f"({lower.resolve()})" in result.output
    assert (lower.read_bytes(), upper.read_bytes()) == before
    setup.provision.assert_not_called()


@pytest.mark.parametrize("options", [[], ["--force"]])
def test_opencode_preserves_credentials_for_another_server_url(setup, options):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    store = setup.home / ".local/share/opencode/mcp-auth.json"
    store.parent.mkdir(parents=True)
    other = {"tokens": {"accessToken": "unrelated-key"}, "serverUrl": "https://other.example.invalid/mcp"}
    store.write_text(json.dumps({"parallel": other}))
    before = store.read_bytes()

    result = setup.run(main, ["configure-mcp", "opencode", *options])

    assert result.exit_code == 0, result.output
    assert "opencode mcp auth parallel" in result.output
    assert "unrelated-key" not in result.output
    assert store.read_bytes() == before
    setup.provision.assert_not_called()


@pytest.mark.parametrize("force", [False, True])
@pytest.mark.parametrize("version", [(0, 99, 2), (1, 0, 0)])
def test_pi_legacy_url_credentials_are_preserved(setup, monkeypatch, force, version):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp, "_agent_version", lambda _: version)
    store = setup.home / ".pi/agent/mcp-auth.json"
    store.parent.mkdir(parents=True)
    existing = {"tokens": {"access_token": "legacy-key", "token_type": "Bearer"}}
    store.write_text(json.dumps({mcp.LOGIN_URL: existing}))
    before = store.read_bytes()

    result = setup.run(main, ["configure-mcp", "pi", *(["--force"] if force else [])])

    assert result.exit_code == 0, result.output
    if force:
        _assert_provisioned_for(setup, "pi")
        entries = json.loads(store.read_text())
        new = _expected_entry("pi")
        if version < (1, 0, 0):
            assert entries == {mcp.LOGIN_URL: new}
        else:
            assert entries == {mcp.LOGIN_URL: existing, f"mcp__parallel|{mcp.LOGIN_URL}": new}
    else:
        setup.provision.assert_not_called()
        assert store.read_bytes() == before
        assert "kept existing sign-in" in result.output


@pytest.mark.parametrize("version", [(0, 99, 0), (0, 99, 2), (1, 0, 0)])
def test_pi_uses_the_detected_versions_native_key(setup, monkeypatch, version):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/pi" if name == "pi" else None)
    version_check = Mock(return_value=SimpleNamespace(stdout=".".join(map(str, version))))
    monkeypatch.setattr(mcp.subprocess, "run", version_check)
    store = setup.home / ".pi/agent/mcp-auth.json"
    store.parent.mkdir(parents=True)
    unrelated = {"tokens": {"access_token": "fixture-other-key", "token_type": "Bearer"}}
    store.write_text(json.dumps({"https://other.invalid/mcp": unrelated}))

    result = setup.run(main, ["configure-mcp", "pi"])

    assert result.exit_code == 0, result.output
    _assert_provisioned_for(setup, "pi")
    version_check.assert_called_once()
    native_key = mcp.LOGIN_URL if version < (1, 0, 0) else f"mcp__parallel|{mcp.LOGIN_URL}"
    assert json.loads(store.read_text()) == {
        "https://other.invalid/mcp": unrelated,
        native_key: _expected_entry("pi"),
    }


def test_pi_unknown_version_leaves_credentials_to_native_sign_in(setup):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    store = setup.home / ".pi/agent/mcp-auth.json"
    store.parent.mkdir(parents=True)
    content = '{"https://other.invalid/mcp":{"tokens":{"access_token":"fixture-other-key"}}}'
    store.write_text(content)

    result = setup.run(main, ["configure-mcp", "pi", "--force"])

    assert result.exit_code == 0, result.output
    assert "pi mcp login parallel" in result.output
    assert json.loads(store.with_name("mcp.json").read_text())["mcpServers"]["parallel"] == {"url": mcp.LOGIN_URL}
    assert store.read_text() == content
    setup.provision.assert_not_called()


@pytest.mark.parametrize("imported", [True, False])
def test_opencode_v2_imports_oauth_through_stdin(setup, monkeypatch, imported):
    setup.control.side_effect = None
    setup.control.return_value = "fixture-control"
    monkeypatch.setattr(mcp.shutil, "which", lambda name: "/bin/opencode" if name == "opencode" else None)
    run = Mock(
        side_effect=[
            SimpleNamespace(stdout="opencode v2.4.3\n"),
            SimpleNamespace(stderr="Imported 1 credential\n" if imported else "Imported 0 credentials\n"),
            SimpleNamespace(),
        ]
    )
    monkeypatch.setattr(mcp.subprocess, "run", run)

    result = setup.run(main, ["configure-mcp", "opencode", "--force"])

    assert result.exit_code == 0, result.output
    assert str(setup.home) not in result.output
    assert not (setup.home / ".local/share/opencode/mcp-auth.json").exists()
    invocation = run.call_args_list[1]
    assert invocation.args[0] == ["/bin/opencode", "auth", "import"]
    [entry] = json.loads(invocation.kwargs["input"])
    assert entry["integrationID"] == "mcp_70f626149c88b188"
    assert entry["active"] is True
    assert entry["value"] == {
        "type": "oauth",
        "methodID": entry["integrationID"],
        "access": "fixture-access-token",
        "refresh": "fixture-rotated-opencode-1",
        "expires": (NOW + 3600) * 1000,
        "metadata": {
            "serverUrl": mcp.LOGIN_URL,
            "tokenType": "Bearer",
            "issuer": ISSUER,
            "scope": "*",
            "client": {"client_id": "fixture-opencode-1", "token_endpoint_auth_method": "none"},
            "discovery": {"authorizationServer": ISSUER, "resource": mcp.LOGIN_URL},
        },
    }
    assert "fixture-access-token" not in result.output
    if imported:
        assert "✓ OpenCode  signed in" in result.output
        assert run.call_args.args[0] == ["/bin/opencode", "api", "POST", f"/api/credential/{entry['id']}/activate"]
        assert run.call_args.kwargs["stdin"] == subprocess.DEVNULL
        setup.revoke.assert_not_called()
    else:
        assert "→ sign in: opencode mcp auth parallel" in result.output
        assert run.call_count == 2
        setup.revoke.assert_called_once_with("fixture-control", setup.created["fixture-opencode-1"])
