"""Install the Parallel MCP in user-level coding agent configuration."""

import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import unicodedata
from collections.abc import Callable, MutableMapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Any
from uuid import uuid4

if sys.platform != "win32":
    import pwd

import click
import json5
import tomlkit
from tomlkit.exceptions import TOMLKitError

from parallel_web_tools.core.auth import (
    ReauthenticationRequired,
    TokenResponse,
    get_control_api_access_token,
    refresh_access_token,
    register_client,
)
from parallel_web_tools.core.endpoints import get_api_url, get_platform_url
from parallel_web_tools.core.service import ServiceApiError, delete_oauth_credential, provision_cli_oauth_credential
from parallel_web_tools.core.service_types import CreateOAuthCredentialResponse

AGENTS = ("codex", "claude", "antigravity", "pi", "opencode")
DESKTOP_TARGETS = ("claude-desktop", "codex-desktop", "antigravity-desktop")
SHARED_CONFIG = {"codex-desktop": "codex", "antigravity-desktop": "antigravity"}
AGENT_LABELS = dict(
    zip(
        (*AGENTS, *DESKTOP_TARGETS),
        ("Codex", "Claude Code", "Antigravity CLI", "Pi", "OpenCode", "Claude Desktop", "Codex app", "Antigravity app"),
        strict=True,
    )
)
MCP_URL = "https://mcp.parallel.ai/mcp"
LOGIN_URL = f"{MCP_URL}?login"
SIGN_IN = {
    "codex": "codex mcp login parallel",
    "claude": "claude mcp login parallel",
    "antigravity": "open /mcp in agy and select Authenticate for parallel",
    "pi": "pi mcp login parallel",
    "opencode": "opencode mcp auth parallel",
}
DESKTOP_SIGN_IN = {
    "codex-desktop": "in Codex, open Settings → MCP servers and select Authenticate for parallel",
    "antigravity-desktop": "in Antigravity, open Customizations → Installed → MCP Servers and select Authenticate for parallel",
}
CLAUDE_CREDENTIAL_FIELDS = frozenset(
    {
        "claudeAiOauth",
        "mcpOAuth",
        "mcpOAuthClientConfig",
        "pluginSecrets",
        "mcpXaaIdp",
        "mcpXaaIdpConfig",
        "enterpriseGateway",
        "accountGrant",
    }
)


@dataclass
class AgentConfig:
    name: str
    path: Path
    data: MutableMapping[str, Any]
    servers: MutableMapping[str, Any]

    def write(self, url: str) -> None:
        entry: dict[str, Any] = {"url": url}
        if self.name == "antigravity":
            entry = {"serverUrl": url}
        elif self.name == "claude":
            entry["type"] = "http"
        self.servers["parallel"] = entry
        content = tomlkit.dumps(self.data) if self.name == "codex" else json.dumps(self.data, indent=2) + "\n"
        _write_private(self.path, content)


_JSON5_TRIVIA = re.compile(r"(?:[\s\ufeff]+|//[^\r\n\u2028\u2029]*|/\*[\s\S]*?\*/)*")
_OPENCODE_SUBSTITUTION = re.compile(r"\{(?:env|file):[^}]+\}")
_JSON5_KEY = re.compile(r"""("(?:\\[\s\S]|[^"\\])*"|'(?:\\[\s\S]|[^'\\])*'|[^\s\ufeff:/]+)""")


class SubstitutedOpenCodeKey(ValueError):
    pass


@dataclass(frozen=True)
class Json5Member:
    start: int
    value_start: int
    end: int
    comma: int | None


def _json5_members(source: str, opening: int) -> dict[str, Json5Member]:
    """Find member spans in an object already validated by json5.loads."""
    members = {}
    position = _json5_trivia_end(source, opening + 1)
    while source[position : position + 1] != "}":
        key = _JSON5_KEY.match(source, position)
        if key is None:
            raise ValueError("Expected a configuration key")
        if _OPENCODE_SUBSTITUTION.search(key[0]):
            raise SubstitutedOpenCodeKey
        name = next(iter(json5.loads("{" + key[0] + ":null}")))
        colon = _json5_trivia_end(source, key.end())
        value_start = _json5_trivia_end(source, colon + 1)
        _, error, end = json5.parse(source, start=value_start, consume_trailing=False)
        if error:
            raise ValueError("Expected a configuration value")
        delimiter = _json5_trivia_end(source, end)
        comma = delimiter if source[delimiter] == "," else None
        members[name] = Json5Member(position, value_start, end, comma)
        position = _json5_trivia_end(source, comma + 1) if comma is not None else delimiter
    return members


def _json5_trivia_end(source: str, position: int) -> int:
    match = _JSON5_TRIVIA.match(source, position)
    assert match is not None
    return match.end()


@dataclass
class OpenCodeConfig(AgentConfig):
    source: str
    nested: bool = False
    has_envelope: bool = False

    def validate_keys(self) -> None:
        if not _OPENCODE_SUBSTITUTION.search(self.source):
            return
        root = _json5_members(self.source, _json5_trivia_end(self.source, 0))
        if "mcp" in root:
            mcp = _json5_members(self.source, root["mcp"].value_start)
            if self.has_envelope:
                _json5_members(self.source, mcp["servers"].value_start)

    def write(self, url: str) -> None:
        entry: dict[str, Any] = {"url": url, "type": "remote"}
        if url != LOGIN_URL:
            entry["oauth"] = False
        _write_private(self.path, self._with_parallel(entry))

    def _with_parallel(self, entry: dict[str, Any]) -> str:
        if not self.source.strip():
            return json.dumps({"mcp": {"parallel": entry}}, indent=2) + "\n"

        # OpenCode substitutes variables before parsing JSONC. Keep the original
        # spelling of unrelated values, including Unicode paths and escapes.
        opening = _json5_trivia_end(self.source, 0)
        members = _json5_members(self.source, opening)
        if "mcp" not in members:
            return self._insert(opening, members, "mcp", {"parallel": entry})

        opening = members["mcp"].value_start
        members = _json5_members(self.source, opening)
        if self.nested:
            opening = members["servers"].value_start
            members = _json5_members(self.source, opening)
        parallel = members.get("parallel")
        if parallel is None:
            return self._insert(opening, members, "parallel", entry)

        edits = [(parallel.value_start, parallel.end, json.dumps(entry))]
        if self.has_envelope and not self.nested and "parallel" in self.data["mcp"]["servers"]:
            nested = _json5_members(self.source, members["servers"].value_start)
            duplicate = nested["parallel"]
            comma = duplicate.comma
            if comma is None:
                comma = next(
                    (member.comma for member in reversed(nested.values()) if member.start < duplicate.start), None
                )
            edits.append((duplicate.start, duplicate.end, ""))
            if comma is not None:
                edits.append((comma, comma + 1, ""))
        content = self.source
        for start, end, replacement in sorted(edits, reverse=True):
            content = content[:start] + replacement + content[end:]
        return content

    def _insert(self, opening: int, members: dict[str, Json5Member], name: str, value: dict[str, Any]) -> str:
        position = opening + 1
        suffix = self.source[position:]
        linebreak = re.match(r"\r?\n[ \t]*", suffix)
        padding = linebreak[0] if linebreak else " "
        if linebreak and not members:
            padding += "  "
        entry = f'{padding}"{name}": {json.dumps(value)}'
        delimiter = "," if members else " " if suffix.startswith("}") else ""
        return self.source[:position] + entry + delimiter + suffix


class InvalidOpenCodeConfig(ValueError):
    def __init__(self, path: Path, *, substituted_key: bool = False):
        self.path = path
        self.substituted_key = substituted_key


@dataclass(frozen=True)
class ClaudeKeychainItem:
    service: str
    account: str

    def read(self) -> dict[str, Any]:
        value = self._security(["find-generic-password", "-a", self.account, "-w", "-s", self.service]).strip()
        if re.fullmatch(r"(?:[0-9a-fA-F]{2})+", value):
            value = bytes.fromhex(value).decode("utf-8")
        data = json.loads(value, object_pairs_hook=_unique_object)
        if not isinstance(data, dict) or "keychainOverflow" in data:
            raise ValueError("Unsupported Claude credential document")
        return data

    def write(self, data: dict[str, Any]) -> None:
        value = json.dumps(data, separators=(",", ":"), ensure_ascii=True).encode("ascii").hex()
        command = f'add-generic-password -U -a "{self.account}" -s "{self.service}" -X "{value}"\n'
        if len(command.encode("utf-8")) <= 4032:
            self._security(["-i"], command=command)
        else:
            self._security(["add-generic-password", "-U", "-a", self.account, "-s", self.service, "-X", value])

    @staticmethod
    def _security(args: list[str], *, command: str | None = None) -> str:
        try:
            result = subprocess.run(
                ["/usr/bin/security", *args],
                input=command,
                stdin=subprocess.DEVNULL if command is None else None,
                capture_output=True,
                encoding="utf-8",
                timeout=15,
            )
        except subprocess.TimeoutExpired:
            raise OSError("security timed out") from None
        if result.returncode:
            raise OSError("security failed")
        return result.stdout


@dataclass(frozen=True)
class AgentOAuth:
    client_id: str
    token_endpoint: str
    tokens: TokenResponse = field(repr=False)
    expires_at: int
    scope: str

    def entry(self, agent: str) -> dict[str, Any]:
        issuer = self.token_endpoint.removesuffix("/token")
        access_token, refresh_token = self.tokens.access_token, self.tokens.refresh_token
        if agent == "codex":
            return {
                "server_name": "parallel",
                "server_url": LOGIN_URL,
                "issuer": issuer,
                "client_id": self.client_id,
                "access_token": access_token,
                "refresh_token": refresh_token,
                "expires_at": self.expires_at * 1000,
                "scopes": self.scope.split(),
            }
        if agent == "claude":
            return {
                "serverName": "parallel",
                "serverUrl": LOGIN_URL,
                "clientId": self.client_id,
                "accessToken": access_token,
                "refreshToken": refresh_token,
                "expiresAt": self.expires_at * 1000,
                "scope": self.scope,
                "issuer": issuer,
                "discoveryState": {"authorizationServerUrl": issuer, "oauthMetadataFound": True},
            }
        if agent == "opencode":
            return {
                "serverUrl": LOGIN_URL,
                "clientInfo": {"clientId": self.client_id},
                "tokens": {
                    "accessToken": access_token,
                    "refreshToken": refresh_token,
                    "expiresAt": self.expires_at,
                    "scope": self.scope,
                },
            }
        if agent == "antigravity":
            return {
                "client_id": self.client_id,
                "token_url": self.token_endpoint,
                "auth_style": 1,
                "token": {
                    "access_token": access_token,
                    "refresh_token": refresh_token,
                    "token_type": self.tokens.token_type,
                    "expiry": datetime.fromtimestamp(self.expires_at, timezone.utc).isoformat().replace("+00:00", "Z"),
                },
            }
        return {
            "clientInformation": {"client_id": self.client_id, "token_endpoint_auth_method": "none"},
            "tokens": {
                "access_token": access_token,
                "refresh_token": refresh_token,
                "token_type": self.tokens.token_type,
                "expires_in": self.tokens.expires_in,
                "scope": self.scope,
            },
            "tokensExpireAt": self.expires_at * 1000,
            "discovery": {"authorizationServerUrl": issuer},
        }


@dataclass(frozen=True)
class CredentialStore:
    agent: str
    path: Path
    entry_key: str
    fields: frozenset[str]
    section: str | None = None
    keychain: ClaudeKeychainItem | None = None

    def read(self) -> tuple[dict[str, Any], dict[str, Any]]:
        data = self.keychain.read() if self.keychain else self._file_data()
        if self.section and data and CLAUDE_CREDENTIAL_FIELDS.isdisjoint(data):
            raise ValueError("Unrecognized Claude credential document")
        entries = data.setdefault(self.section, {}) if self.section else data
        if not isinstance(entries, dict) or any(
            not isinstance(entry, dict) or (entry and self.fields.isdisjoint(entry)) for entry in entries.values()
        ):
            raise ValueError("Unrecognized credential store")
        if self.agent == "codex" and any(
            not all(isinstance(entry.get(field), str) for field in self.fields) for entry in entries.values()
        ):
            raise ValueError("Unrecognized Codex credential entry")
        return data, entries

    def _file_data(self) -> dict[str, Any]:
        try:
            if not stat.S_ISREG(self.path.lstat().st_mode):
                raise ValueError("Expected a regular credential file")
            data = json.loads(self.path.read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
        except FileNotFoundError:
            return {}
        if not isinstance(data, dict):
            raise ValueError("Expected a credential object")
        return data

    def writable(self) -> bool:
        parent = next(parent for parent in self.path.resolve().parents if parent.exists())
        return parent.is_dir() and os.access(parent, os.W_OK | os.X_OK)

    def matching_keys(self, entries: dict[str, Any], *, include_legacy: bool = False) -> list[str]:
        if self.agent != "codex":
            if (
                self.agent == "opencode"
                and self.entry_key in entries
                and entries[self.entry_key].get("serverUrl") != LOGIN_URL
            ):
                raise ValueError("OpenCode credentials belong to another server URL")
            if self.entry_key in entries:
                return [self.entry_key]
            if self.agent == "pi" and include_legacy and LOGIN_URL in entries:
                return [LOGIN_URL]
            return []
        matches = [
            key
            for key, entry in entries.items()
            if not entry.get("executor_owned")
            and entry["server_name"] == "parallel"
            and entry["server_url"] == LOGIN_URL
        ]
        if self.entry_key in entries and self.entry_key not in matches:
            raise ValueError("Unexpected credential at the Parallel credential key")
        return matches

    def write(self, oauth: AgentOAuth, force: bool) -> None:
        data, entries = self.read()
        matching = self.matching_keys(entries, include_legacy=not force)
        if matching and not force:
            raise ValueError("Parallel credentials already exist")
        for entry_key in matching:
            del entries[entry_key]
        entries[self.entry_key] = oauth.entry(self.agent)
        if self.keychain:
            self.keychain.write(data)
        else:
            _write_private(self.path, json.dumps(data, indent=2) + "\n")

    def prepare_write(self, force: bool) -> Callable[[AgentOAuth], None] | None:
        _, entries = self.read()
        matching = self.matching_keys(entries, include_legacy=not force)
        if not self.keychain and not self.writable():
            raise PermissionError
        if matching and not force:
            return None
        return partial(self.write, force=force)


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("credential store JSON contains duplicate keys")
    return data


def _claude_keychain() -> ClaudeKeychainItem | None:
    if any(os.environ.get(name) for name in ("CLAUDE_CODE_CUSTOM_OAUTH_URL", "USE_LOCAL_OAUTH", "USE_STAGING_OAUTH")):
        return None
    directory = os.environ.get("CLAUDE_SECURESTORAGE_CONFIG_DIR", os.environ.get("CLAUDE_CONFIG_DIR", ""))
    service = "Claude Code-credentials"
    if directory:
        service += "-" + hashlib.sha256(unicodedata.normalize("NFC", directory).encode()).hexdigest()[:8]
    try:
        account = os.environ.get("USER") or (pwd.getpwuid(os.getuid()).pw_name if sys.platform != "win32" else "")
    except (OSError, KeyError):
        account = ""
    if not re.fullmatch(r"[a-zA-Z0-9._-]+", account):
        account = "claude-code-user"
    return ClaudeKeychainItem(service, account)


def _credential_store(config: AgentConfig, pi_version: tuple[int, int, int] | None) -> CredentialStore | None:
    name = config.name
    home = Path.home()
    if name in ("codex", "claude"):
        payload = {"type": "http", "url": LOGIN_URL, "headers": {}}
        digest = hashlib.sha256(json.dumps(payload, separators=(",", ":"), sort_keys=name == "codex").encode())
        entry_key = f"parallel|{digest.hexdigest()[:16]}"
        if name == "codex":
            mode = config.data.get("mcp_oauth_credentials_store", "auto")
            if mode != "file":
                return None
            return CredentialStore(
                name,
                config.path.with_name(".credentials.json"),
                entry_key,
                frozenset({"server_name", "server_url", "client_id", "access_token"}),
            )
        keychain = _claude_keychain() if sys.platform == "darwin" else None
        if sys.platform == "darwin" and keychain is None:
            return None
        directory = _env_path("CLAUDE_CONFIG_DIR", home / ".claude")
        return CredentialStore(
            name,
            directory / ".credentials.json",
            entry_key,
            frozenset({"serverName", "serverUrl", "accessToken", "clientId", "discoveryState"}),
            "mcpOAuth",
            keychain,
        )
    if name == "antigravity":
        if config.path.parent.name == "antigravity" or not _antigravity_cli_installed():
            return None
        directory = home / ".gemini" / "antigravity-cli"
        return CredentialStore(name, directory / "mcp_oauth_tokens.json", LOGIN_URL, frozenset({"token"}))
    if name == "pi":
        if pi_version is None:
            return None
        # Pi 0.99 shares OAuth credentials by URL. Pi 1.0 scopes them by server name and URL.
        entry_key = LOGIN_URL if pi_version < (1, 0, 0) else f"mcp__parallel|{LOGIN_URL}"
        return CredentialStore(
            name,
            config.path.with_name("mcp-auth.json"),
            entry_key,
            frozenset({"tokens", "clientInformation", "codeVerifier", "tokensExpireAt", "discovery", "oauthState"}),
        )
    data_home = _env_path("XDG_DATA_HOME", home / ".local" / "share")
    return CredentialStore(
        name,
        data_home / "opencode" / "mcp-auth.json",
        "parallel",
        frozenset({"tokens", "clientInfo", "codeVerifier", "oauthState", "serverUrl"}),
    )


def _write_opencode_v2(binary: str, oauth: AgentOAuth) -> None:
    integration = "mcp_" + hashlib.sha1(f"parallel\0{LOGIN_URL}".encode(), usedforsecurity=False).hexdigest()[:16]
    credential_id = f"cred_{uuid4().hex}"
    issuer = oauth.token_endpoint.removesuffix("/token")
    document = [
        {
            "id": credential_id,
            "integrationID": integration,
            "label": "Parallel",
            "active": True,
            "value": {
                "type": "oauth",
                "methodID": integration,
                "access": oauth.tokens.access_token,
                "refresh": oauth.tokens.refresh_token,
                "expires": oauth.expires_at * 1000,
                "metadata": {
                    "serverUrl": LOGIN_URL,
                    "tokenType": oauth.tokens.token_type,
                    "issuer": issuer,
                    "scope": oauth.scope,
                    "client": {"client_id": oauth.client_id, "token_endpoint_auth_method": "none"},
                    "discovery": {"authorizationServer": issuer, "resource": LOGIN_URL},
                },
            },
        }
    ]
    env = {key: value for key, value in os.environ.items() if key != "PARALLEL_API_KEY"}
    imported = subprocess.run(
        [binary, "auth", "import"],
        input=json.dumps(document),
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
        env=env,
    )
    if "Imported 1 credential" not in imported.stderr:
        raise ValueError("OpenCode did not import the OAuth credential")

    def api(method: str, path: str) -> None:
        subprocess.run(
            [binary, "api", method, path],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
            env=env,
        )

    path = f"/api/credential/{credential_id}"
    try:
        api("POST", f"{path}/activate")
    except (OSError, subprocess.SubprocessError):
        try:
            api("DELETE", path)
        except (OSError, subprocess.SubprocessError):
            pass
        raise


def _write_private(path: Path, content: str) -> None:
    path = path.resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as stream:
            stream.write(content)
        os.replace(temp_name, path)
    finally:
        Path(temp_name).unlink(missing_ok=True)


def _env_path(name: str, default: Path) -> Path:
    value = os.environ.get(name)
    return Path(value).expanduser() if value else default


def _paths(opencode: Path) -> dict[str, Path]:
    home = Path.home()
    claude_dir = _env_path("CLAUDE_CONFIG_DIR", home)
    codex = _env_path("CODEX_HOME", home / ".codex") / "config.toml"
    antigravity_desktop = home / ".gemini" / "config" / "mcp_config.json"
    antigravity = antigravity_desktop
    legacy_antigravity = home / ".gemini" / "antigravity" / "mcp_config.json"
    if not antigravity.exists() and legacy_antigravity.exists() and not _antigravity_cli_installed():
        antigravity = legacy_antigravity
    return {
        "codex": codex,
        "claude": claude_dir / ".claude.json",
        "antigravity": antigravity,
        "pi": _env_path("PI_CODING_AGENT_DIR", home / ".pi" / "agent") / "mcp.json",
        "opencode": opencode,
        "codex-desktop": codex,
        "antigravity-desktop": antigravity_desktop,
    }


def _opencode_paths() -> tuple[Path, list[Path]]:
    home = Path.home()
    global_dir = _env_path("XDG_CONFIG_HOME", home / ".config") / "opencode"
    global_files = [global_dir / filename for filename in ("config.json", "opencode.json", "opencode.jsonc")]
    default = next((path for path in reversed(global_files) if path.is_file()), global_dir / "opencode.json")
    candidates = list(global_files)
    custom = os.environ.get("OPENCODE_CONFIG")
    if custom:
        default = Path(custom).expanduser()
        candidates.append(default)
    candidates.extend(home / ".opencode" / name for name in ("opencode.json", "opencode.jsonc"))
    config_dir = os.environ.get("OPENCODE_CONFIG_DIR")
    if config_dir:
        directory = Path(config_dir).expanduser()
        overrides = [directory / name for name in ("opencode.json", "opencode.jsonc")]
        candidates.extend(overrides)
        if not custom:
            default = next((path for path in reversed(overrides) if path.is_file()), overrides[0])
    return default, [path for path in candidates if path.exists()]


def _claude_desktop_config() -> Path | None:
    home = Path.home()
    if sys.platform == "darwin":
        root = home / "Library" / "Application Support"
    elif sys.platform == "win32":
        root = _env_path("APPDATA", home / "AppData" / "Roaming")
    elif sys.platform.startswith("linux"):
        root = _env_path("XDG_CONFIG_HOME", home / ".config")
    else:
        return None
    return root / "Claude" / "claude_desktop_config.json"


def _desktop_installed(name: str) -> bool:
    home = Path.home()
    if name == "claude-desktop":
        config = _claude_desktop_config()
        if config is not None and config.parent.is_dir():
            return True
    if name == "antigravity-desktop" and (home / ".gemini" / "antigravity").is_dir():
        return True
    if sys.platform == "darwin":
        bundles = {
            "claude-desktop": ("Claude.app",),
            "codex-desktop": ("Codex.app", "ChatGPT.app"),
            "antigravity-desktop": ("Antigravity.app",),
        }
        return any(
            (root / bundle).is_dir()
            for root in (Path("/Applications"), home / "Applications")
            for bundle in bundles[name]
        )
    if sys.platform.startswith("linux"):
        executable = {
            "claude-desktop": "claude-desktop",
            "codex-desktop": "chatgpt",
            "antigravity-desktop": "antigravity",
        }
        return shutil.which(executable[name]) is not None
    if sys.platform == "win32":
        local = _env_path("LOCALAPPDATA", home / "AppData" / "Local")
        if name == "codex-desktop" and any(
            (local / "Packages" / f"OpenAI.{package}_2p2nqsd0c76g0").is_dir()
            for package in ("Codex", "ChatGPT-Desktop")
        ):
            return True
        programs = local / "Programs"
        executables = {
            "claude-desktop": (("Claude", "Claude.exe"),),
            "codex-desktop": (("Codex", "Codex.exe"), ("ChatGPT", "ChatGPT.exe")),
            "antigravity-desktop": (("Antigravity", "Antigravity.exe"),),
        }
        aliases = {
            "claude-desktop": ("claude-desktop.exe",),
            "codex-desktop": ("ChatGPT.exe",),
            "antigravity-desktop": ("Antigravity.exe",),
        }
        return any((programs / directory / exe).is_file() for directory, exe in executables[name]) or any(
            shutil.which(alias) for alias in aliases[name]
        )
    return False


def _detected_targets(paths: dict[str, Path]) -> list[str]:
    desktop = [name for name in DESKTOP_TARGETS if _desktop_installed(name)]
    shared = {SHARED_CONFIG[name] for name in desktop if name in SHARED_CONFIG}
    cli = []
    for name in AGENTS:
        if name in shared:
            installed = _antigravity_cli_installed() if name == "antigravity" else bool(shutil.which(name))
        else:
            installed = _installed(name, paths[name])
        if installed:
            cli.append(name)
    return cli + desktop


def _installed(name: str, path: Path) -> bool:
    if shutil.which(name) or path.is_file():
        return True
    if name == "antigravity":
        return bool(
            _antigravity_cli_installed()
            or (Path.home() / ".gemini" / "antigravity").is_dir()
            or Path("/Applications/Antigravity.app").is_dir()
        )
    return False


def _antigravity_cli_installed() -> bool:
    home = Path.home()
    return bool(shutil.which("agy") or (home / ".local" / "bin" / "agy").is_file())


def _agent_version(name: str) -> tuple[int, int, int] | None:
    binary = shutil.which(name)
    if binary:
        env = {key: value for key, value in os.environ.items() if key != "PARALLEL_API_KEY"}
        try:
            result = subprocess.run(
                [binary, "--version"], capture_output=True, text=True, timeout=5, check=True, env=env
            )
        except (OSError, subprocess.SubprocessError):
            return None
        version = re.search(r"\bv?(\d+)\.(\d+)\.(\d+)\b", result.stdout)
        if version:
            major, minor, patch = map(int, version.groups())
            return major, minor, patch
    return None


def _load_config(name: str, path: Path) -> AgentConfig:
    try:
        with path.open(encoding="utf-8", newline="" if name == "opencode" else None) as stream:
            content = stream.read()
    except FileNotFoundError:
        content = ""
    if name == "codex":
        data = tomlkit.parse(content)
    elif not content.strip():
        data = {}
    elif name in ("opencode", "antigravity"):
        data = json5.loads(content, allow_duplicate_keys=False)
    else:
        data = json.loads(content)
    if not isinstance(data, MutableMapping):
        raise ValueError("Expected an object")
    parent_key = {"codex": "mcp_servers", "opencode": "mcp"}.get(name, "mcpServers")
    servers = _mapping(data, parent_key)
    if name == "opencode" and "servers" in servers:
        nested = _mapping(servers, "servers")
        if not any(key in nested and not isinstance(nested[key], MutableMapping) for key in ("type", "enabled")):
            # OpenCode prefers the flat entry when both layouts define the same name.
            if "parallel" in servers:
                return OpenCodeConfig(name, path, data, servers, content, has_envelope=True)
            return OpenCodeConfig(name, path, data, nested, content, nested=True, has_envelope=True)
    if name == "opencode":
        return OpenCodeConfig(name, path, data, servers, content)
    return AgentConfig(name, path, data, servers)


def _load_opencode(default: Path, layers: list[Path], force: bool) -> tuple[AgentConfig, list[Path]]:
    # Keep the last precedence position when multiple paths refer to the same file.
    paths = list(dict.fromkeys(path.resolve() for path in reversed(layers)))
    default = default.resolve()
    if default not in paths:
        paths.append(default)
    configs = []
    for path in reversed(paths):
        try:
            config = _load_config("opencode", path)
            assert isinstance(config, OpenCodeConfig)
            configs.append(config)
        except (OSError, ValueError) as exc:
            raise InvalidOpenCodeConfig(path) from exc
    existing = [config for config in configs if "parallel" in config.servers]
    if force or not existing:
        for config in configs:
            try:
                config.validate_keys()
            except ValueError as exc:
                raise InvalidOpenCodeConfig(
                    config.path, substituted_key=isinstance(exc, SubstitutedOpenCodeKey)
                ) from exc
    if existing:
        return existing[-1], [config.path for config in existing[:-1]]
    return next(config for config in configs if config.path == default), []


def _mapping(parent: MutableMapping[str, Any], key: str) -> MutableMapping[str, Any]:
    value = parent.setdefault(key, {})
    if not isinstance(value, MutableMapping):
        raise ValueError("Expected a server map")
    return value


def _control_token() -> str | None:
    env_key = bool(os.environ.get("PARALLEL_API_KEY"))
    if not env_key:
        try:
            return get_control_api_access_token()
        except ReauthenticationRequired:
            pass
        except Exception:
            raise click.ClickException(
                "Could not validate the Parallel login. Try again or run parallel-cli login."
            ) from None
    unset = "Unset PARALLEL_API_KEY, " if env_key else ""
    login = "then run" if env_key else "Run"
    click.echo(
        f"Warning: Configuring the unauthenticated, free Parallel MCP. {unset}{login} parallel-cli login "
        "and rerun configure-mcp with --force to enable authenticated MCP.",
        err=True,
    )
    return None


def _sign_in(name: str, *, automatic_setup_failed: bool = False) -> str:
    reason = "Could not set up sign-in automatically. " if automatic_setup_failed else ""
    return f"{reason}→ sign in: {SIGN_IN[name]}"


def _seed_credentials(config: AgentConfig, token: str, force: bool, pi_version: tuple[int, int, int] | None) -> str:
    name = config.name
    try:
        version = _agent_version(name) if name == "opencode" else None
        if version and version[0] != 1:
            binary = shutil.which(name) if version[0] == 2 else None
            if not binary:
                return _sign_in(name)
            write = partial(_write_opencode_v2, binary)
        else:
            store = _credential_store(config, pi_version)
            if store is None:
                return _sign_in(name)
            write = store.prepare_write(force)
    except (OSError, ValueError):
        return _sign_in(name, automatic_setup_failed=True)
    if write is None:
        return "kept existing sign-in"
    return _set_up_agent_oauth(name, token, write)


def _set_up_agent_oauth(name: str, token: str, write: Callable[[AgentOAuth], None]) -> str:
    created: CreateOAuthCredentialResponse | None = None
    stored = False
    try:
        client_id = register_client(f"parallel-cli MCP - {name}")
        audience = get_api_url()
        created = provision_cli_oauth_credential(token, client_id, audience)
        endpoint = f"{get_platform_url()}/getServiceKeys/token"
        if (created.client_id, created.audience, created.token_endpoint) != (client_id, audience, endpoint):
            raise ValueError("Unexpected OAuth credential binding")
        issued_at = int(time.time())
        tokens = refresh_access_token(created.refresh_token, client_id, endpoint)
        if not tokens.access_token or not tokens.refresh_token or tokens.expires_in <= 0:
            raise ValueError("Incomplete OAuth token response")
        write(
            AgentOAuth(
                client_id, endpoint, tokens, issued_at + tokens.expires_in, tokens.scope or " ".join(created.scopes)
            )
        )
        stored = True
        return "signed in"
    except Exception as exc:
        if isinstance(exc, ServiceApiError) and exc.safe_reason:
            click.echo(f"{name}: Could not create a Parallel OAuth credential ({exc.safe_reason}).", err=True)
        return _sign_in(name, automatic_setup_failed=True)
    finally:
        if created is not None and not stored:
            try:
                delete_oauth_credential(token, created)
            except Exception:
                click.echo(
                    f"{name}: Could not revoke the unused Parallel OAuth credential. Revoke it in Parallel Platform.",
                    err=True,
                )


@click.command()
@click.argument("agents", nargs=-1, type=click.Choice((*AGENTS, *DESKTOP_TARGETS)))
@click.option("--all", "all_agents", is_flag=True, help="Configure all detected agents.")
@click.option("--force", is_flag=True, help="Replace existing Parallel MCP entries.")
@click.option("--verbose", is_flag=True, help="Show configuration paths.")
def configure_mcp(agents: tuple[str, ...], all_agents: bool, force: bool, verbose: bool) -> None:
    """Set up the Parallel MCP in coding agents and desktop apps."""
    if all_agents == bool(agents):
        raise click.UsageError("Specify one or more agents or --all, but not both.")
    opencode_path, opencode_layers = _opencode_paths()
    paths = _paths(opencode_path)
    names = _detected_targets(paths) if all_agents else list(dict.fromkeys(agents))
    added: dict[str, str] = {}
    existing: dict[str, str] = {}
    missing = {name: "" for name in (*AGENTS, *DESKTOP_TARGETS) if all_agents and name not in names}
    skipped: dict[str, str] = {}

    def location(path: Path) -> str:
        return f" ({path})" if verbose else ""

    if "claude-desktop" in names:
        skipped["claude-desktop"] = (
            "Manual setup: Customize → Connectors → + Add → Add custom connector. "
            f"Name it Parallel, enter {LOGIN_URL}, choose Sign in now, and finish in your browser. "
            "On Team or Enterprise, ask an owner to add it in Organization settings → Connectors."
        )
    groups: dict[tuple[str, Path], list[str]] = {}
    for name in names:
        if name != "claude-desktop":
            groups.setdefault((SHARED_CONFIG.get(name, name), paths[name]), []).append(name)

    pending = []
    failed = False
    pi_version = _agent_version("pi") if "pi" in names else None
    for (name, path), targets in groups.items():
        if name == "pi" and pi_version is not None and pi_version < (0, 99, 0):
            skipped.update(dict.fromkeys(targets, "Update to Pi 0.99.0 or later to configure Parallel MCP."))
            failed |= not all_agents
            continue
        if name == "opencode" and os.environ.get("OPENCODE_CONFIG_CONTENT"):
            skipped.update(
                dict.fromkeys(targets, "Edit the inline config directly, or unset OPENCODE_CONFIG_CONTENT and retry.")
            )
            failed = True
            continue
        try:
            if name == "opencode":
                config, shadowed = _load_opencode(path, opencode_layers, force)
            else:
                config, shadowed = _load_config(name, path), []
        except (OSError, ValueError, TOMLKitError) as exc:
            if isinstance(exc, InvalidOpenCodeConfig):
                path = exc.path
            if isinstance(exc, InvalidOpenCodeConfig) and exc.substituted_key:
                reason = (
                    f"Found a substituted configuration or MCP server name{location(path)}. "
                    "Edit the OpenCode config directly, or replace the substituted name with a literal name and retry."
                )
            else:
                reason = f"could not read a valid configuration{location(path)}."
            skipped.update(dict.fromkeys(targets, reason))
            failed = True
            continue
        if "parallel" in config.servers and not force:
            entry = config.servers["parallel"]
            authenticated = isinstance(entry, MutableMapping) and LOGIN_URL in (
                entry.get("url"),
                entry.get("serverUrl"),
            )
            for target in targets:
                sign_in = f"→ sign in: {DESKTOP_SIGN_IN[target]}" if authenticated and target in DESKTOP_SIGN_IN else ""
                existing[target] = f"{sign_in}{location(config.path)}".strip()
        elif shadowed:
            files = " (" + ", ".join(str(file) for file in [*shadowed, config.path]) + ")" if verbose else ""
            reason = (
                f"Parallel MCP is defined in multiple files{files}. "
                "Keep the Parallel entry in one file, then retry with --force."
            )
            skipped.update(dict.fromkeys(targets, reason))
            failed = True
        else:
            pending.append((config, targets))
    if pending:
        token = _control_token() if any(config.name in targets for config, targets in pending) else None
        for config, targets in pending:
            cli = config.name in targets
            url = LOGIN_URL if token or not cli else MCP_URL
            try:
                config.write(url)
            except (OSError, ValueError, TOMLKitError):
                skipped.update(dict.fromkeys(targets, f"could not write configuration{location(config.path)}."))
                failed = True
            else:
                if cli:
                    status = _seed_credentials(config, token, force, pi_version) if token else "free (not signed in)"
                    added[config.name] = status + location(config.path)
                for name in targets:
                    if name in DESKTOP_SIGN_IN:
                        status = f"→ sign in: {DESKTOP_SIGN_IN[name]}"
                        if url != LOGIN_URL:
                            status = (
                                "shares the CLI's free MCP entry → sign in: "
                                f"run parallel-cli configure-mcp {name} --force"
                            )
                        added[name] = status + location(config.path)
    for title, icon, rows in (
        ("Added", "✓", added),
        ("Already set up (use --force to replace)", "↺", existing),
        ("Not installed", "–", missing),
        ("Not applied", "✗", skipped),
    ):
        if rows:
            click.echo(title)
            width = max(len(AGENT_LABELS[name]) for name in rows)
            for name, detail in rows.items():
                click.echo(f"  {icon} {AGENT_LABELS[name]:<{width}}  {detail}".rstrip())
    if failed:
        raise click.ClickException("Some agents could not be configured.")
