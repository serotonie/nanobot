# pyright: reportMissingTypeStubs=false
"""Read account quotas without exposing credentials or upstream response bodies."""

from __future__ import annotations

import math
from typing import cast

import httpx
from loguru import logger
from oauth_cli_kit import get_token as get_codex_token
from oauth_cli_kit.providers import OPENAI_CODEX_PROVIDER
from oauth_cli_kit.storage import FileTokenStorage

from nanobot.config.loader import resolve_config_env_vars
from nanobot.config.schema import Config
from nanobot.providers.github_copilot_provider import get_github_copilot_login_status

_CODEX_URL = "https://chatgpt.com/backend-api/wham/usage"
_COPILOT_URL = "https://api.github.com/copilot_internal/user"


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def _mapping(value: object) -> dict[str, object] | None:
    if not isinstance(value, dict):
        return None
    return {key: item for key, item in cast(dict[object, object], value).items() if isinstance(key, str)}


def _codex_windows(payload: dict[str, object]) -> list[dict[str, object]]:
    limits = _mapping(payload.get("rate_limit"))
    if limits is None:
        return []
    windows: list[dict[str, object]] = []
    for key in ("primary_window", "secondary_window"):
        window = _mapping(limits.get(key))
        if window is None:
            continue
        used = _number(window.get("used_percent"))
        seconds = _number(window.get("limit_window_seconds"))
        reset = _number(window.get("reset_at"))
        if used is None or not 0 <= used <= 100 or seconds is None or seconds <= 0:
            continue
        if reset is not None and not 0 <= reset <= 253402300799:
            reset = None
        windows.append({
            "period_seconds": seconds,
            "remaining_percent": 100 - used,
            "reset_at": reset,
        })
    return windows


def _copilot_windows(payload: dict[str, object]) -> list[dict[str, object]]:
    snapshots = _mapping(payload.get("quota_snapshots"))
    premium = _mapping(snapshots.get("premium_interactions")) if snapshots else None
    if premium is None:
        return []
    unlimited = premium.get("unlimited") is True
    total = _number(premium.get("entitlement"))
    remaining = _number(premium.get("remaining"))
    if not unlimited and (total is None or total <= 0 or remaining is None or remaining < 0):
        return []
    reset = payload.get("quota_reset_date")
    return [{
        "period": "monthly",
        "remaining": remaining,
        "total": total,
        "unlimited": unlimited,
        "reset_date": reset if isinstance(reset, str) else None,
    }]


def _fetch(url: str, headers: dict[str, str], proxy: str | None) -> dict[str, object]:
    with httpx.Client(
        timeout=8.0, proxy=proxy, follow_redirects=False, trust_env=proxy is None,
    ) as client:
        response = client.get(url, headers=headers)
        response.raise_for_status()
        payload = response.json()
    result = _mapping(payload)
    if result is None:
        raise ValueError("Unexpected quota response")
    return result


def _codex(config: Config) -> dict[str, object]:
    provider = "openai_codex"
    try:
        storage = FileTokenStorage(token_filename=OPENAI_CODEX_PROVIDER.token_filename)
        if not storage.load():
            return {"provider": provider, "status": "not_connected", "windows": []}
        proxy = config.network.resolve_proxy(config.providers.openai_codex.use_proxy)
        token = get_codex_token(proxy=proxy)
        if not token.access or not token.account_id:
            return {"provider": provider, "status": "error", "windows": []}
        payload = _fetch(_CODEX_URL, {
            "Authorization": f"Bearer {token.access}",
            "chatgpt-account-id": token.account_id,
            "User-Agent": "nanobot",
        }, proxy)
        windows = _codex_windows(payload)
        return {"provider": provider, "status": "ok" if windows else "unavailable", "windows": windows}
    except (httpx.HTTPError, OSError, RuntimeError, ValueError) as exc:
        logger.warning("Codex quota lookup failed ({})", type(exc).__name__)
        return {"provider": provider, "status": "error", "windows": []}


def _copilot(config: Config) -> dict[str, object]:
    provider = "github_copilot"
    try:
        token = get_github_copilot_login_status()
        if not token or not token.access:
            return {"provider": provider, "status": "not_connected", "windows": []}
        proxy = config.network.resolve_proxy(config.providers.github_copilot.use_proxy)
        payload = _fetch(_COPILOT_URL, {
            "Authorization": f"token {token.access}",
            "Accept": "application/json",
            "User-Agent": "nanobot",
            "Editor-Version": "vscode/1.99.0",
            "Editor-Plugin-Version": "copilot-chat/0.26.0",
        }, proxy)
        windows = _copilot_windows(payload)
        return {"provider": provider, "status": "ok" if windows else "unavailable", "windows": windows}
    except (httpx.HTTPError, OSError, RuntimeError, ValueError) as exc:
        logger.warning("Copilot quota lookup failed ({})", type(exc).__name__)
        return {"provider": provider, "status": "error", "windows": []}


def provider_quotas(config: Config) -> dict[str, object]:
    resolved = resolve_config_env_vars(config)
    return {"providers": [
        _codex(resolved),
        {"provider": "gemini", "status": "unavailable", "windows": []},
        {"provider": "orcarouter", "status": "unavailable", "windows": []},
        _copilot(resolved),
    ]}
