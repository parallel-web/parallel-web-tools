"""Service API client for parallel-cli.

Wraps the subset of ``/service/v1/*`` endpoints the CLI consumes:

- ``GET  /service/v1/apps``                            — list apps for the caller's org
- ``POST /service/v1/apps/{app_id}/oauth-credentials`` — create a product API OAuth credential
- ``DELETE /service/v1/apps/{app_id}/oauth-credentials/{credential_id}`` — revoke an OAuth credential
- ``GET  /service/v1/balance``                         — read the org's prepaid balance
- ``POST /service/v1/balance/add``                     — charge Stripe and top up balance
- ``GET  /service/v1/usage``                           — read the org's billed usage

Request and response shapes are parsed with the Pydantic models in
:mod:`parallel_web_tools.core.service_types` (auto-generated from the OpenAPI
spec; regenerate with ``scripts/generate_service_types.py``).
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from datetime import date
from typing import Any

from pydantic import ValidationError

from parallel_web_tools.core.endpoints import PARALLEL_CLI_APP_NAME, PRODUCT_API_SCOPES, get_service_api_url
from parallel_web_tools.core.service_types import (
    AddBalanceRequest,
    AppItem,
    BalanceResponse,
    CreateOAuthCredentialRequest,
    CreateOAuthCredentialResponse,
    GetAppsForOrgResponseModel,
    UsageResponse,
)


class ServiceApiError(Exception):
    """Raised when the service API returns an error or an unexpected payload."""

    def __init__(self, message: str, *, safe_reason: str | None = None, status_code: int | None = None):
        super().__init__(message)
        self.safe_reason = safe_reason
        self.status_code = status_code


def _safe_http_reason(status: int, body_text: str) -> str:
    try:
        payload = json.loads(body_text)
    except (ValueError, RecursionError):
        payload = None
    detail = payload.get("detail") if isinstance(payload, dict) else None
    reason = f"HTTP {status}"
    if isinstance(detail, str) and detail in {
        "Access token expired",
        "Invalid access token",
        "Invalid access token claims",
        "Missing or malformed Authorization header",
        "Token missing required scopes",
        "This operation is disabled for Vercel-managed organizations. "
        "Please manage your resources through the Vercel dashboard.",
        "Internal server error",
    }:
        return f"{reason}: {detail}"
    return reason


def _request(
    method: str,
    path: str,
    access_token: str,
    body: dict | None = None,
    timeout: int = 30,
) -> Any:
    url = f"{get_service_api_url()}{path}"
    data = json.dumps(body).encode() if body is not None else None
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
    }
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read().decode()
            return json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        body_text = e.read().decode(errors="replace")
        reason = _safe_http_reason(e.code, body_text)
        if method == "GET" and path == "/service/v1/apps":
            reason = f"list apps: {reason}"
        elif method == "POST" and path.endswith("/oauth-credentials"):
            reason = f"create OAuth credential: {reason}"
            raise ServiceApiError(reason, safe_reason=reason) from None
        elif method == "DELETE" and "/oauth-credentials/" in path:
            reason = f"delete OAuth credential: {reason}"
            raise ServiceApiError(reason, safe_reason=reason) from None
        raise ServiceApiError(
            f"{method} {path} failed: {e.code} - {body_text}", safe_reason=reason, status_code=e.code
        ) from e


def get_usage(
    access_token: str, start_date: date, end_date: date, interval: str
) -> tuple[dict[str, Any], UsageResponse]:
    """Return the raw and parsed billed usage for the caller's organization."""
    query = urllib.parse.urlencode(
        {"start_date": start_date.isoformat(), "end_date": end_date.isoformat(), "interval": interval}
    )
    data = _request("GET", f"/service/v1/usage?{query}", access_token)
    try:
        return data, UsageResponse.model_validate(data)
    except ValidationError as e:
        raise ServiceApiError(f"Unexpected /service/v1/usage response: {e}") from e


def list_apps(access_token: str) -> list[AppItem]:
    """Return all apps for the caller's org."""
    data = _request("GET", "/service/v1/apps", access_token)
    try:
        resp = GetAppsForOrgResponseModel.model_validate(data or {})
    except ValidationError as e:
        raise ServiceApiError(
            f"Unexpected /service/v1/apps response: {e}", safe_reason="Account Service returned an invalid app list"
        ) from e
    return resp.apps or []


def create_oauth_credential(
    access_token: str,
    app_id: str,
    client_id: str,
    audience: str,
    scopes: list[str],
) -> CreateOAuthCredentialResponse:
    """Create a product API OAuth credential on the given app.

    The response holds a rotating refresh token, returned only once, and the
    ``token_endpoint`` to exchange it at.
    """
    body = CreateOAuthCredentialRequest(client_id=client_id, audience=audience, scopes=scopes).model_dump()
    data = _request("POST", f"/service/v1/apps/{app_id}/oauth-credentials", access_token, body=body)
    try:
        return CreateOAuthCredentialResponse.model_validate(data)
    except ValidationError:
        raise ServiceApiError(
            "Unexpected create OAuth credential response",
            safe_reason="Account Service returned an invalid OAuth credential response",
        ) from None


def delete_oauth_credential(access_token: str, credential: CreateOAuthCredentialResponse) -> None:
    """Revoke the credential by ID, including after refresh-token rotation."""
    app_id = urllib.parse.quote(credential.app_id, safe="")
    credential_id = urllib.parse.quote(credential.credential_id, safe="")
    _request("DELETE", f"/service/v1/apps/{app_id}/oauth-credentials/{credential_id}", access_token)


def get_balance(access_token: str) -> BalanceResponse:
    """Return the caller's current org balance."""
    data = _request("GET", "/service/v1/balance", access_token)
    try:
        return BalanceResponse.model_validate(data)
    except ValidationError as e:
        raise ServiceApiError(f"Unexpected /service/v1/balance response: {e}") from e


def add_balance(access_token: str, amount_cents: int, idempotency_key: str) -> BalanceResponse:
    """Charge the org's payment method and top up the prepaid balance.

    Returns the updated :class:`BalanceResponse`. ``idempotency_key`` must be
    high-entropy; the server dedupes repeat charges for at least 24h when the
    same key is submitted.
    """
    body = AddBalanceRequest(amount_cents=amount_cents, idempotency_key=idempotency_key).model_dump()
    data = _request("POST", "/service/v1/balance/add", access_token, body=body)
    try:
        return BalanceResponse.model_validate(data)
    except ValidationError as e:
        raise ServiceApiError(f"Unexpected /service/v1/balance/add response: {e}") from e


def provision_cli_oauth_credential(access_token: str, client_id: str, audience: str) -> CreateOAuthCredentialResponse:
    """Find the ``parallel-cli Users`` app and create a product API OAuth credential on it.

    The refresh token in the result is only returned once, so the caller must
    persist it immediately.
    """
    return create_oauth_credential(
        access_token, _cli_app_id(access_token), client_id, audience, list(PRODUCT_API_SCOPES)
    )


def _cli_app_id(access_token: str) -> str:
    apps = list_apps(access_token)
    match = next((a for a in apps if a.app_name == PARALLEL_CLI_APP_NAME), None)
    if match is None:
        raise ServiceApiError(
            f"No app named {PARALLEL_CLI_APP_NAME!r} found for this org. "
            "It should be auto-created during device authorization; contact support if missing.",
            safe_reason=f"the selected org has no {PARALLEL_CLI_APP_NAME!r} app",
        )
    return match.app_id
