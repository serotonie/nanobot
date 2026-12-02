# pyright: reportMissingTypeStubs=false
"""Read account quotas without exposing credentials or upstream response bodies."""

from __future__ import annotations

import math
from concurrent.futures import Future, ThreadPoolExecutor, wait
from decimal import Decimal, DecimalException
from typing import cast

import httpx
from loguru import logger
from oauth_cli_kit import get_token as get_codex_token
from oauth_cli_kit.providers import OPENAI_CODEX_PROVIDER
from oauth_cli_kit.storage import FileTokenStorage

from nanobot.config.loader import resolve_config_env_vars
from nanobot.config.schema import Config, ProviderConfig
from nanobot.providers.github_copilot_provider import get_github_copilot_login_status
from nanobot.providers.registry import PROVIDERS

_CODEX_URL = "https://chatgpt.com/backend-api/wham/usage"
_COPILOT_URL = "https://api.github.com/copilot_internal/user"
_ORCAROUTER_BALANCE_URL = "https://api.orcarouter.ai/v1/tools/balance"
_OPENROUTER_BASE = "https://openrouter.ai/api/v1"
_DEEPSEEK_BASES = {"https://api.deepseek.com", "https://api.deepseek.com/v1"}
_LOOKUP_TIMEOUT_SECONDS = 15.0
_EXECUTOR = ThreadPoolExecutor(max_workers=16, thread_name_prefix="provider-quota")


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def _decimal_number(value: object, *, divisor: int = 1) -> float | None:
    if not isinstance(value, str):
        return None
    try:
        amount = Decimal(value) / divisor
        number = float(amount)
    except (DecimalException, ValueError, OverflowError):
        return None
    return number if amount.is_finite() and math.isfinite(number) and number >= 0 else None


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


def _orcarouter(config: Config) -> dict[str, object]:
    provider = "orcarouter"
    settings = config.providers.orcarouter
    if not settings.api_key:
        return {"provider": provider, "status": "not_connected", "windows": []}
    if settings.api_base and settings.api_base.rstrip("/") != "https://api.orcarouter.ai/v1":
        return {"provider": provider, "status": "unavailable", "windows": []}
    try:
        proxy = config.network.resolve_proxy(settings.use_proxy)
        payload = _fetch(
            _ORCAROUTER_BALANCE_URL,
            {"Authorization": f"Bearer {settings.api_key}"},
            proxy,
        )
        data = _mapping(payload.get("data"))
        if payload.get("success") is not True or data is None:
            raise ValueError("Unexpected OrcaRouter balance response")
        wallet = _number(data.get("wallet_usd"))
        spendable = _number(data.get("spendable_usd"))
        if wallet is None or spendable is None or spendable < 0:
            raise ValueError("Invalid OrcaRouter balance")
        return {
            "provider": provider,
            "status": "ok",
            "windows": [],
            "balance": {"wallet_usd": wallet, "tools_spendable_usd": spendable},
        }
    except (httpx.HTTPError, OSError, RuntimeError, ValueError) as exc:
        logger.warning("OrcaRouter balance lookup failed ({})", type(exc).__name__)
        return {"provider": provider, "status": "error", "windows": []}


def _openrouter(config: Config) -> dict[str, object]:
    settings = config.providers.openrouter
    result: dict[str, object] = {"provider": "openrouter", "status": "unavailable", "windows": []}
    if not settings.api_key:
        return {**result, "status": "not_connected"}
    if settings.api_base and settings.api_base.rstrip("/") != _OPENROUTER_BASE:
        return result
    try:
        payload = _fetch(
            f"{_OPENROUTER_BASE}/key",
            {"Authorization": f"Bearer {settings.api_key}"},
            config.network.resolve_proxy(settings.use_proxy),
        )
        data = _mapping(payload.get("data"))
        if data is None:
            raise ValueError("Unexpected OpenRouter key response")
        windows: list[dict[str, object]] = []
        total, remaining = _number(data.get("limit")), _number(data.get("limit_remaining"))
        if total is not None and total > 0 and remaining is not None and remaining >= 0:
            windows.append({"kind": "key_budget", "total": total, "remaining": remaining})
        free = _mapping(data.get("free_model_daily_requests"))
        if free:
            total, remaining = _number(free.get("limit")), _number(free.get("remaining"))
            if total is not None and total > 0 and remaining is not None and remaining >= 0:
                windows.append({"kind": "free_requests", "period": "daily", "total": total, "remaining": remaining})
        return {**result, "status": "ok" if windows else "unavailable", "windows": windows}
    except (httpx.HTTPError, OSError, RuntimeError, ValueError) as exc:
        logger.warning("OpenRouter quota lookup failed ({})", type(exc).__name__)
        return {**result, "status": "error"}


def _deepseek(config: Config) -> dict[str, object]:
    settings = config.providers.deepseek
    result: dict[str, object] = {"provider": "deepseek", "status": "unavailable", "windows": []}
    if not settings.api_key:
        return {**result, "status": "not_connected"}
    if settings.api_base and settings.api_base.rstrip("/") not in _DEEPSEEK_BASES:
        return result
    try:
        payload = _fetch(
            "https://api.deepseek.com/user/balance",
            {"Authorization": f"Bearer {settings.api_key}"},
            config.network.resolve_proxy(settings.use_proxy),
        )
        raw_balances = payload.get("balance_infos")
        if not isinstance(raw_balances, list):
            raise ValueError("Unexpected DeepSeek balance response")
        balances: list[dict[str, object]] = []
        for item in cast(list[object], raw_balances):
            entry = _mapping(item)
            if not entry or entry.get("currency") not in ("USD", "CNY"):
                continue
            number = _decimal_number(entry.get("total_balance"))
            if number is not None:
                balances.append({"currency": entry["currency"], "amount": number})
        return {**result, "status": "ok" if balances else "unavailable", "balances": balances}
    except (httpx.HTTPError, OSError, RuntimeError, ValueError) as exc:
        logger.warning("DeepSeek balance lookup failed ({})", type(exc).__name__)
        return {**result, "status": "error"}


def _novita(config: Config) -> dict[str, object]:
    settings = config.providers.novita
    result: dict[str, object] = {"provider": "novita", "status": "unavailable", "windows": []}
    if not settings.api_key:
        return {**result, "status": "not_connected"}
    if settings.api_base and settings.api_base.rstrip("/") != "https://api.novita.ai/openai":
        return result
    try:
        payload = _fetch(
            "https://api.novita.ai/openapi/v1/billing/balance/detail",
            {"Authorization": f"Bearer {settings.api_key}", "Content-Type": "application/json"},
            config.network.resolve_proxy(settings.use_proxy),
        )
        balances: list[dict[str, object]] = []
        for field, kind in (("availableBalance", "available_credit"), ("cashBalance", "cash")):
            amount = _decimal_number(payload.get(field), divisor=10000)
            if amount is not None:
                balances.append({"currency": "USD", "amount": amount, "kind": kind})
        return {**result, "status": "ok" if balances else "unavailable", "balances": balances}
    except (httpx.HTTPError, OSError, RuntimeError, ValueError) as exc:
        logger.warning("Novita balance lookup failed ({})", type(exc).__name__)
        return {**result, "status": "error"}


def _custom_lookup(config: Config, name: str, settings: ProviderConfig) -> dict[str, object]:
    base = (settings.api_base or "").rstrip("/")
    known = {
        _OPENROUTER_BASE: ("openrouter", _openrouter),
        "https://api.deepseek.com": ("deepseek", _deepseek),
        "https://api.deepseek.com/v1": ("deepseek", _deepseek),
        "https://api.orcarouter.ai/v1": ("orcarouter", _orcarouter),
        "https://api.novita.ai/openai": ("novita", _novita),
    }
    entry = known.get(base)
    if not entry or not settings.api_key:
        return {"provider": name, "status": "unavailable", "windows": [], "label": settings.display_name or name}
    field, lookup = entry
    providers = config.providers.model_copy(update={field: settings})
    result = lookup(config.model_copy(update={"providers": providers}))
    return {**result, "provider": name, "label": settings.display_name or name}


def provider_quotas(config: Config) -> dict[str, object]:
    resolved = resolve_config_env_vars(config)
    custom: list[tuple[str, ProviderConfig]] = [
        (name, settings)
        for name, settings in (resolved.providers.model_extra or {}).items()
        if isinstance(settings, ProviderConfig) and settings.api_base and settings.api_base.strip()
    ]
    if resolved.providers.custom.api_base and resolved.providers.custom.api_base.strip():
        custom.insert(0, ("custom", resolved.providers.custom))
    jobs: list[tuple[str, str | None, Future[dict[str, object]]]] = [
        ("openai_codex", None, _EXECUTOR.submit(_codex, resolved)),
        ("orcarouter", None, _EXECUTOR.submit(_orcarouter, resolved)),
        ("github_copilot", None, _EXECUTOR.submit(_copilot, resolved)),
        ("openrouter", None, _EXECUTOR.submit(_openrouter, resolved)),
        ("deepseek", None, _EXECUTOR.submit(_deepseek, resolved)),
        ("novita", None, _EXECUTOR.submit(_novita, resolved)),
    ]
    jobs.extend(
        (name, settings.display_name or name, _EXECUTOR.submit(_custom_lookup, resolved, name, settings))
        for name, settings in custom
    )
    done, pending = wait([future for _, _, future in jobs], timeout=_LOOKUP_TIMEOUT_SECONDS)
    if pending:
        logger.warning("{} provider quota lookups timed out", len(pending))
        for future in pending:
            future.cancel()
    results: list[dict[str, object]] = []
    for name, label, future in jobs:
        if future in done:
            results.append(future.result())
        else:
            result: dict[str, object] = {"provider": name, "status": "error", "windows": []}
            if label is not None:
                result["label"] = label
            results.append(result)
    providers: list[dict[str, object]] = [
        results[0],
        {"provider": "gemini", "status": "unavailable", "windows": []},
        *results[1:],
    ]
    covered = {"custom", "openai_codex", "gemini", "orcarouter", "github_copilot", "openrouter", "deepseek", "novita"}
    for spec in PROVIDERS:
        if spec.name in covered:
            continue
        settings = getattr(resolved.providers, spec.name, None)
        if isinstance(settings, ProviderConfig) and (settings.api_key or settings.api_base):
            providers.append({"provider": spec.name, "status": "unavailable", "windows": [], "label": spec.display_name or spec.name})
    return {"providers": providers}
