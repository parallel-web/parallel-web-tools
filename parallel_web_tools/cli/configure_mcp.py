"""Install the Parallel MCP in user-level coding agent configuration."""

import ctypes
import getpass
import hashlib
import json
import os
import re
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
import unicodedata
from collections.abc import Callable, Iterator, MutableMapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from functools import cache
from pathlib import Path
from typing import Any

import click
import json5
import tomlkit
from tomlkit.exceptions import TOMLKitError

from parallel_web_tools.core.auth import ReauthenticationRequired, get_control_api_access_token
from parallel_web_tools.core.service import ServiceApiError, create_cli_mcp_key, delete_cli_mcp_key

AGENTS = ("codex", "claude", "antigravity", "pi", "opencode")
MAX_KEY_NAME_LENGTH = 64
MCP_URL = "https://mcp.parallel.ai/mcp"
LOGIN_URL = f"{MCP_URL}?login"
SIGN_IN = {
    "codex": "codex mcp login parallel",
    "claude": "claude mcp login parallel",
    "antigravity": "open the agent's MCP manager and authenticate the parallel server",
    "pi": "pi mcp login parallel",
    "opencode": "opencode mcp auth parallel",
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
        elif self.name == "opencode":
            entry["type"] = "remote"
            if url != LOGIN_URL:
                entry["oauth"] = False
        self.servers["parallel"] = entry
        content = tomlkit.dumps(self.data) if self.name == "codex" else json.dumps(self.data, indent=2) + "\n"
        _write_private(self.path, content)


class CredentialStoreError(ValueError):
    """A credential store error safe to show without revealing credential data."""


@cache
def _keychain_frameworks() -> tuple[ctypes.CDLL, ctypes.CDLL]:
    pointer = ctypes.c_void_p
    pointer_out = ctypes.POINTER(pointer)
    length = ctypes.c_uint32
    name = ctypes.c_char_p
    names = (pointer, length, name, length, name)
    try:
        security = ctypes.CDLL("/System/Library/Frameworks/Security.framework/Security")
        core = ctypes.CDLL("/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation")
        for symbol, types in (
            ("SecKeychainCopyDomainDefault", (ctypes.c_int32, pointer_out)),
            ("SecKeychainFindGenericPassword", (*names, ctypes.POINTER(length), pointer_out, pointer_out)),
            ("SecKeychainItemFreeContent", (pointer, pointer)),
            ("SecKeychainItemModifyAttributesAndData", (pointer, pointer, length, pointer)),
            ("SecKeychainAddGenericPassword", (*names, length, pointer, pointer_out)),
        ):
            function = getattr(security, symbol)
            function.argtypes = types
            function.restype = ctypes.c_int32
        core.CFRelease.argtypes = (pointer,)
        core.CFRelease.restype = None
    except (AttributeError, OSError):
        raise CredentialStoreError("could not load the macOS Keychain framework functions") from None
    return security, core


def _check_keychain(status: int, action: str) -> None:
    if status:
        reason = {
            -25291: "Keychain unavailable",
            -25293: "access denied",
            -25294: "Keychain not found",
            -25295: "invalid Keychain",
            -25299: "item already exists",
            -25308: "user interaction not allowed (the Keychain may be locked)",
            -128: "user cancelled",
        }.get(status)
        detail = f"{reason}; " if reason else ""
        raise CredentialStoreError(f"could not {action} (macOS Keychain: {detail}OSStatus {status})")


@dataclass(frozen=True)
class MacKeychainItem:
    service: str
    account: str
    user_default_only: bool = False

    def read(self) -> str | None:
        with self.open() as (content, _):
            return content

    @contextmanager
    def open(self) -> Iterator[tuple[str | None, Callable[[str], None]]]:
        security, core = _keychain_frameworks()
        default = ctypes.c_void_p()
        item = ctypes.c_void_p()
        service = self.service.encode("utf-8")
        account = self.account.encode("utf-8")
        names = (len(service), service, len(account), account)

        def load_default() -> None:
            _check_keychain(
                security.SecKeychainCopyDomainDefault(0, ctypes.byref(default)),  # kSecPreferencesDomainUser
                "find the default user Keychain",
            )

        def save(value: str) -> None:
            data = value.encode("utf-8")
            if item:
                status = security.SecKeychainItemModifyAttributesAndData(item, None, len(data), data)
                _check_keychain(status, "update the Keychain item")
            else:
                status = security.SecKeychainAddGenericPassword(default, *names, len(data), data, None)
                _check_keychain(status, "create the Keychain item")

        try:
            if self.user_default_only:
                load_default()
            size = ctypes.c_uint32()
            data = ctypes.c_void_p()
            status = security.SecKeychainFindGenericPassword(
                default, *names, ctypes.byref(size), ctypes.byref(data), ctypes.byref(item)
            )
            if status == -25300:  # errSecItemNotFound
                if not default:
                    load_default()
                content = None
            else:
                _check_keychain(status, "read the Keychain item")
                try:
                    raw = ctypes.string_at(data, size.value) if size.value else b""
                finally:
                    if data:
                        _check_keychain(security.SecKeychainItemFreeContent(None, data), "release Keychain data")
                try:
                    content = raw.decode("utf-8")
                except UnicodeError:
                    raise CredentialStoreError("macOS Keychain item contains invalid UTF-8") from None
            yield content, save
        finally:
            if item:
                core.CFRelease(item)
            if default:
                core.CFRelease(default)


@dataclass(frozen=True)
class CredentialStore:
    agent: str
    path: Path
    entry_key: str
    fields: frozenset[str]
    section: str | None = None
    keychain: MacKeychainItem | None = None
    codex_auto: bool = False

    def read(self) -> tuple[dict[str, Any], dict[str, Any]]:
        if self.keychain:
            return self._keychain_data(self.keychain.read())
        return self._entries(self._file_data())

    def _keychain_data(self, content: str | None) -> tuple[dict[str, Any], dict[str, Any]]:
        if content is None:
            if self.agent == "claude" and os.path.lexists(self.path):
                raise CredentialStoreError("Claude Keychain item was not found and a credential file exists")
            if self.codex_auto:
                file_store = replace(self, keychain=None)
                if file_store.matching_keys(file_store.read()[1]):
                    raise CredentialStoreError("Codex is using its file store for Parallel")
        try:
            data = json.loads(content, object_pairs_hook=_unique_object) if content is not None else {}
        except json.JSONDecodeError:
            raise CredentialStoreError("macOS Keychain item is not valid JSON") from None
        if self.agent == "codex":
            if content is None:
                return {}, {}
            tokens = data.get("token_response") if isinstance(data, dict) else None
            if (
                not isinstance(tokens, dict)
                or not all(isinstance(tokens.get(field), str) for field in ("access_token", "token_type"))
                or data.get("server_name") != "parallel"
                or data.get("url") != LOGIN_URL
                or not isinstance(data.get("client_id"), str)
            ):
                raise CredentialStoreError("macOS Keychain item is not a recognized Codex credential")
            return {}, {self.entry_key: data}
        if isinstance(data, dict) and "keychainOverflow" in data:
            raise CredentialStoreError("Claude uses a split macOS Keychain item that cannot be merged")
        return self._entries(data)

    def _entries(self, data: Any) -> tuple[dict[str, Any], dict[str, Any]]:
        if not isinstance(data, dict):
            raise CredentialStoreError("credential store JSON is not an object")
        if self.section and data and CLAUDE_CREDENTIAL_FIELDS.isdisjoint(data):
            raise CredentialStoreError("credential store is not a recognized Claude credential document")
        entries = data.setdefault(self.section, {}) if self.section else data
        if not isinstance(entries, dict) or any(
            not isinstance(entry, dict) or (entry and self.fields.isdisjoint(entry)) for entry in entries.values()
        ):
            if self.section == "mcpOAuth":
                raise CredentialStoreError("Claude credential store contains an unrecognized mcpOAuth section")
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
        if self.keychain:
            return True
        parent = next(parent for parent in self.path.resolve().parents if parent.exists())
        return parent.is_dir() and os.access(parent, os.W_OK | os.X_OK)

    def matching_keys(self, entries: dict[str, Any]) -> list[str]:
        if self.agent != "codex" or self.keychain:
            return [self.entry_key] if self.entry_key in entries else []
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

    def write(self, key: str, force: bool) -> None:
        if self.keychain:
            with self.keychain.open() as (content, save):
                data = self._updated_data(key, force, *self._keychain_data(content))
                save(json.dumps(data, separators=(",", ":")))
        else:
            data = self._updated_data(key, force, *self.read())
            _write_private(self.path, json.dumps(data, indent=2) + "\n")

    def _updated_data(self, key: str, force: bool, data: dict[str, Any], entries: dict[str, Any]) -> dict[str, Any]:
        matching = self.matching_keys(entries)
        if matching and not force:
            raise CredentialStoreError("Parallel credentials now exist (use --force to replace them)")
        if self.agent == "codex" and self.keychain:
            return {
                "server_name": "parallel",
                "url": LOGIN_URL,
                "client_id": "parallel-cli",
                "token_response": {"access_token": key, "token_type": "bearer"},
            }
        if self.agent == "codex":
            entry: dict[str, Any] = {
                "server_name": "parallel",
                "server_url": LOGIN_URL,
                "client_id": "parallel-cli",
                "access_token": key,
            }
        elif self.agent == "claude":
            entry = {"serverName": "parallel", "serverUrl": LOGIN_URL, "accessToken": key}
        elif self.agent == "opencode":
            entry = {"serverUrl": LOGIN_URL, "tokens": {"accessToken": key}}
        else:
            token_field = "token" if self.agent == "antigravity" else "tokens"
            entry = {token_field: {"access_token": key, "token_type": "Bearer"}}
        for entry_key in matching:
            del entries[entry_key]
        entries[self.entry_key] = entry
        return data


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise CredentialStoreError("credential store JSON contains duplicate keys")
    return data


def _claude_keychain() -> MacKeychainItem:
    if os.environ.get("CLAUDE_CODE_CUSTOM_OAUTH_URL") or any(
        os.environ.get(name) for name in ("USE_LOCAL_OAUTH", "USE_STAGING_OAUTH")
    ):
        raise CredentialStoreError("Claude uses a non-default OAuth environment")
    directory = os.environ.get("CLAUDE_SECURESTORAGE_CONFIG_DIR", os.environ.get("CLAUDE_CONFIG_DIR", ""))
    service = "Claude Code-credentials"
    if directory:
        service += "-" + hashlib.sha256(unicodedata.normalize("NFC", directory).encode()).hexdigest()[:8]
    try:
        account = os.environ.get("USER") or getpass.getuser()
    except (KeyError, OSError):
        account = ""
    if not re.fullmatch(r"[a-zA-Z0-9._-]+", account):
        account = "claude-code-user"
    return MacKeychainItem(service, account)


def _credential_store(config: AgentConfig) -> CredentialStore | None:
    name = config.name
    home = Path.home()
    if name in ("codex", "claude"):
        payload = {"type": "http", "url": LOGIN_URL, "headers": {}}
        digest = hashlib.sha256(json.dumps(payload, separators=(",", ":"), sort_keys=name == "codex").encode())
        entry_key = f"parallel|{digest.hexdigest()[:16]}"
        if name == "codex":
            mode = config.data.get("mcp_oauth_credentials_store", "auto")
            keychain = None
            if mode != "file":
                if sys.platform != "darwin" or mode not in ("auto", "keyring"):
                    return None
                features = config.data.get("features", {})
                if not isinstance(features, MutableMapping) or features.get("secret_auth_storage"):
                    return None
                keychain = MacKeychainItem("Codex MCP Credentials", entry_key, user_default_only=True)
            return CredentialStore(
                name,
                config.path.with_name(".credentials.json"),
                entry_key,
                frozenset({"server_name", "server_url", "client_id", "access_token"}),
                keychain=keychain,
                codex_auto=mode == "auto" and keychain is not None,
            )
        keychain = _claude_keychain() if sys.platform == "darwin" else None
        dir_var = "CLAUDE_CONFIG_DIR"
        if keychain and "CLAUDE_SECURESTORAGE_CONFIG_DIR" in os.environ:
            dir_var = "CLAUDE_SECURESTORAGE_CONFIG_DIR"
        directory = _env_path(dir_var, home / ".claude")
        return CredentialStore(
            name,
            directory / ".credentials.json",
            entry_key,
            frozenset({"serverName", "serverUrl", "accessToken", "clientId", "discoveryState"}),
            "mcpOAuth",
            keychain=keychain,
        )
    if name == "antigravity":
        if config.path.parent.name == "antigravity" or not _antigravity_cli_installed():
            return None
        directory = home / ".gemini" / "antigravity-cli"
        return CredentialStore(name, directory / "mcp_oauth_tokens.json", LOGIN_URL, frozenset({"token"}))
    if name == "pi":
        return CredentialStore(
            name,
            config.path.with_name("mcp-auth.json"),
            f"mcp__parallel|{LOGIN_URL}",
            frozenset({"tokens", "clientInformation", "codeVerifier", "tokensExpireAt", "discovery", "oauthState"}),
        )
    data_home = _env_path("XDG_DATA_HOME", home / ".local" / "share")
    return CredentialStore(
        name,
        data_home / "opencode" / "mcp-auth.json",
        "parallel",
        frozenset({"tokens", "clientInfo", "codeVerifier", "oauthState", "serverUrl"}),
    )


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
            _antigravity_cli_installed()
            or (Path.home() / ".gemini" / "antigravity").is_dir()
            or Path("/Applications/Antigravity.app").is_dir()
        )
    return False


def _antigravity_cli_installed() -> bool:
    home = Path.home()
    return bool(shutil.which("agy") or (home / ".local" / "bin" / "agy").is_file())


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


def _sign_in(name: str, reason: str) -> None:
    click.echo(f"{name}: {reason}. To sign in to Parallel, {SIGN_IN[name]}.", err=True)


def _seed_credentials(configs: list[AgentConfig], token: str, force: bool) -> None:
    stores = []
    for config in configs:
        try:
            store = _credential_store(config)
            if store is None:
                _sign_in(config.name, "credential store cannot be written by parallel-cli")
                continue
            _, entries = store.read()
            if not store.writable():
                raise PermissionError
            matching = store.matching_keys(entries)
        except CredentialStoreError as exc:
            _sign_in(config.name, str(exc))
            continue
        except (OSError, ValueError):
            _sign_in(config.name, "could not read a recognized credential store")
            continue
        if matching and not force:
            click.echo(f"{config.name}: kept existing Parallel MCP credentials (use --force to replace them).")
            continue
        stores.append(store)
    if not stores:
        return
    agents = " ".join(store.agent for store in stores)
    suffix = secrets.token_hex(8)
    key_name = f"parallel-cli MCP - {agents} - {suffix}"
    if len(key_name) > MAX_KEY_NAME_LENGTH:
        key_name = f"parallel-cli MCP - multiple agents - {suffix}"
    try:
        key = create_cli_mcp_key(token, key_name)
    except Exception as exc:
        reason = f" ({exc.safe_reason})" if isinstance(exc, ServiceApiError) and exc.safe_reason else ""
        click.echo(
            f"Warning: Could not create a Parallel API key{reason}. "
            "Sign in to Parallel from each agent to use the MCP.",
            err=True,
        )
        for store in stores:
            _sign_in(store.agent, "no key installed")
        return
    stored = False
    try:
        for store in stores:
            try:
                store.write(key.secret, force)
            except CredentialStoreError as exc:
                _sign_in(store.agent, str(exc))
            except (OSError, ValueError):
                _sign_in(store.agent, "could not safely update the credential store")
            else:
                stored = True
    finally:
        if not stored:
            try:
                delete_cli_mcp_key(token, key)
            except Exception:
                click.echo(
                    f'Warning: Could not delete unused Parallel API key "{key_name}". Revoke it in Parallel Platform.',
                    err=True,
                )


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
        token = _control_token()
        configured = []
        for config in pending:
            try:
                config.write(LOGIN_URL if token else MCP_URL)
            except (OSError, ValueError, TOMLKitError):
                click.echo(f"{config.name}: could not write configuration at {config.path}.", err=True)
                failed = True
            else:
                click.echo(f"{config.name}: configured Parallel MCP in {config.path}.")
                configured.append(config)
        if token:
            _seed_credentials(configured, token, force)
    if failed:
        raise click.ClickException("Some agents could not be configured.")
