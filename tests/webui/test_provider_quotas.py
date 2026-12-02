from threading import Event
from time import monotonic
from types import SimpleNamespace

import httpx
import pytest

from nanobot.config.schema import Config
from nanobot.webui import provider_quotas as quotas


def test_codex_only_returns_valid_windows_without_private_payload(monkeypatch):
    token = SimpleNamespace(access="secret-token", account_id="secret-account")
    monkeypatch.setattr(quotas, "FileTokenStorage", lambda **_: SimpleNamespace(load=lambda: token))
    monkeypatch.setattr(quotas, "get_codex_token", lambda **_: token)
    monkeypatch.setattr(quotas, "_fetch", lambda *_: {
        "email": "private@example.test",
        "rate_limit": {
            "primary_window": {"used_percent": 30, "limit_window_seconds": 18000, "reset_at": 1234},
            "secondary_window": {"used_percent": 101, "limit_window_seconds": 604800},
        },
    })
    result = quotas._codex(Config())
    assert result == {"provider": "openai_codex", "status": "ok", "windows": [{
        "remaining_percent": 70, "period_seconds": 18000, "reset_at": 1234,
    }]}
    assert "secret" not in repr(result)


def test_copilot_returns_premium_quota_and_handles_disconnected_and_failure(monkeypatch):
    monkeypatch.setattr(quotas, "get_github_copilot_login_status", lambda: None)
    assert quotas._copilot(Config())["status"] == "not_connected"
    monkeypatch.setattr(
        quotas, "get_github_copilot_login_status", lambda: SimpleNamespace(access="secret"),
    )
    monkeypatch.setattr(quotas, "_fetch", lambda *_: {
        "quota_reset_date": "2027-01-01",
        "quota_snapshots": {"premium_interactions": {"entitlement": 300, "remaining": 145}},
    })
    result = quotas._copilot(Config())
    assert result["windows"] == [{
        "period": "monthly", "remaining": 145, "total": 300,
        "unlimited": False, "reset_date": "2027-01-01",
    }]
    assert "secret" not in repr(result)

    def fail(*_):
        raise httpx.ConnectError("secret")

    monkeypatch.setattr(quotas, "_fetch", fail)
    assert quotas._copilot(Config()) == {
        "provider": "github_copilot", "status": "error", "windows": [],
    }


def test_missing_quota_data_is_not_treated_as_unlimited():
    assert quotas._copilot_windows({"quota_snapshots": {}}) == []
    assert quotas._copilot_windows({"quota_snapshots": {
        "premium_interactions": {"entitlement": 0, "remaining": 0},
    }}) == []


def test_orcarouter_reports_wallet_and_tool_spending_without_private_fields(monkeypatch):
    config = Config.model_validate({"providers": {"orcarouter": {"apiKey": "fixture-key"}}})
    calls = []

    def fetch(url, headers, proxy):
        calls.append((url, headers, proxy))
        return {"success": True, "data": {
            "wallet_usd": -0.5, "spendable_usd": 2.5, "private_field": "secret",
        }}

    monkeypatch.setattr(quotas, "_fetch", fetch)
    result = quotas._orcarouter(config)
    assert result == {
        "provider": "orcarouter", "status": "ok", "windows": [],
        "balance": {"wallet_usd": -0.5, "tools_spendable_usd": 2.5},
    }
    assert calls[0][0] == "https://api.orcarouter.ai/v1/tools/balance"
    assert calls[0][1]["Authorization"] == "Bearer fixture-key"
    assert "secret" not in repr(result)


def test_orcarouter_missing_or_invalid_balance_is_not_reported_as_zero(monkeypatch):
    assert quotas._orcarouter(Config())["status"] == "not_connected"
    config = Config.model_validate({"providers": {"orcarouter": {"apiKey": "fixture"}}})
    for data in ({}, {"wallet_usd": 0, "spendable_usd": -1},
                 {"wallet_usd": True, "spendable_usd": 0}):
        monkeypatch.setattr(quotas, "_fetch", lambda *_, data=data: {"success": True, "data": data})
        assert quotas._orcarouter(config)["status"] == "error"


def test_openrouter_key_budget_and_free_quota_are_filtered(monkeypatch):
    config = Config.model_validate({"providers": {"openrouter": {"apiKey": "fixture"}}})
    monkeypatch.setattr(quotas, "_fetch", lambda *_: {"data": {
        "label": "secret", "limit": 20, "limit_remaining": 3,
        "free_model_daily_requests": {"limit": 50, "remaining": 10},
    }})
    result = quotas._openrouter(config)
    assert result["windows"] == [
        {"kind": "key_budget", "total": 20, "remaining": 3},
        {"kind": "free_requests", "period": "daily", "total": 50, "remaining": 10},
    ]
    assert "secret" not in repr(result)
    monkeypatch.setattr(quotas, "_fetch", lambda *_: {"data": {
        "limit": None, "limit_remaining": None,
    }})
    assert quotas._openrouter(config)["status"] == "unavailable"


def test_deepseek_balance_and_invalid_values(monkeypatch):
    config = Config.model_validate({"providers": {"deepseek": {"apiKey": "fixture"}}})
    monkeypatch.setattr(quotas, "_fetch", lambda *_: {"balance_infos": [
        {"currency": "USD", "total_balance": "1.25", "secret": "private"},
        {"currency": "CNY", "total_balance": "NaN"},
        {"currency": [], "total_balance": "1"},
    ]})
    result = quotas._deepseek(config)
    assert result["balances"] == [{"currency": "USD", "amount": 1.25}]
    assert "private" not in repr(result)


def test_novita_balance_uses_documented_units_and_filters_private_fields(monkeypatch):
    config = Config.model_validate({"providers": {"novita": {"apiKey": "fixture"}}})
    calls = []

    def fetch(url, headers, proxy):
        calls.append((url, headers, proxy))
        return {
            "availableBalance": "1000000", "cashBalance": "800000",
            "creditLimit": "200000", "private": "secret",
        }

    monkeypatch.setattr(quotas, "_fetch", fetch)
    result = quotas._novita(config)
    assert result["balances"] == [
        {"currency": "USD", "amount": 100, "kind": "available_credit"},
        {"currency": "USD", "amount": 80, "kind": "cash"},
    ]
    assert calls[0][0] == "https://api.novita.ai/openapi/v1/billing/balance/detail"
    assert "secret" not in repr(result)
    monkeypatch.setattr(quotas, "_fetch", lambda *_: {
        "availableBalance": "1e999999999", "cashBalance": "NaN",
    })
    assert quotas._novita(config)["status"] == "unavailable"


def test_alternate_bases_never_forward_credentials_to_official_apis(monkeypatch):
    def forbidden(*_):
        raise AssertionError("unexpected network request")

    monkeypatch.setattr(quotas, "_fetch", forbidden)
    config = Config.model_validate({"providers": {
        "openrouter": {"apiKey": "fixture", "apiBase": "https://example.test/v1"},
        "deepseek": {"apiKey": "fixture", "apiBase": "https://example.test/v1"},
        "orcarouter": {"apiKey": "fixture", "apiBase": "https://example.test/v1"},
        "novita": {"apiKey": "fixture", "apiBase": "https://example.test/v1"},
    }})
    assert all(lookup(config)["status"] == "unavailable" for lookup in (
        quotas._openrouter, quotas._deepseek, quotas._orcarouter, quotas._novita,
    ))


def test_configured_unsupported_and_custom_providers_are_explicit(monkeypatch):
    config = Config.model_validate({"providers": {
        "anthropic": {"apiKey": "fixture"},
        "my-provider": {"apiKey": "fixture", "apiBase": "https://example.test/v1", "displayName": "My provider"},
    }})
    for name in ("_codex", "_copilot", "_orcarouter", "_openrouter", "_deepseek", "_novita"):
        monkeypatch.setattr(
            quotas, name,
            lambda _config, name=name: {"provider": name, "status": "not_connected", "windows": []},
        )
    providers = quotas.provider_quotas(config)["providers"]
    assert isinstance(providers, list)
    assert {"provider": "anthropic", "label": "Anthropic", "status": "unavailable", "windows": []} in providers
    assert {"provider": "my-provider", "label": "My provider", "status": "unavailable", "windows": []} in providers


def test_removed_and_incomplete_custom_connections_have_no_quota(monkeypatch):
    config = Config.model_validate({"providers": {
        "removed": {},
        "key-only": {"apiKey": "fixture"},
        "local": {"apiBase": "http://localhost:8000/v1"},
    }})
    for name in ("_codex", "_copilot", "_orcarouter", "_openrouter", "_deepseek", "_novita"):
        monkeypatch.setattr(
            quotas, name,
            lambda _config, name=name: {"provider": name, "status": "not_connected", "windows": []},
        )
    providers = quotas.provider_quotas(config)["providers"]
    names = {item["provider"] for item in providers}
    assert "removed" not in names
    assert "key-only" not in names
    assert "local" in names


def test_custom_provider_with_exact_known_base_uses_its_own_key(monkeypatch):
    config = Config.model_validate({"providers": {"custom-router": {
        "apiKey": "custom-key", "apiBase": "https://openrouter.ai/api/v1/", "displayName": "Router",
    }}})
    calls = []

    def fetch(url, headers, proxy):
        calls.append((url, headers, proxy))
        return {"data": {"limit": 10, "limit_remaining": 2}}

    monkeypatch.setattr(quotas, "_fetch", fetch)
    settings = config.providers.model_extra["custom-router"]
    result = quotas._custom_lookup(config, "custom-router", settings)
    assert result == {
        "provider": "custom-router", "label": "Router", "status": "ok",
        "windows": [{"kind": "key_budget", "total": 10, "remaining": 2}],
    }
    assert calls[0][1]["Authorization"] == "Bearer custom-key"
    settings.api_base = "https://openrouter.ai.example.test/api/v1"
    assert quotas._custom_lookup(config, "custom-router", settings)["status"] == "unavailable"
    assert len(calls) == 1


@pytest.mark.parametrize(("base", "url", "payload"), [
    ("https://openrouter.ai/api/v1", "https://openrouter.ai/api/v1/key",
     {"data": {"limit": 10, "limit_remaining": 2}}),
    ("https://api.deepseek.com", "https://api.deepseek.com/user/balance",
     {"balance_infos": [{"currency": "USD", "total_balance": "1"}]}),
    ("https://api.deepseek.com/v1", "https://api.deepseek.com/user/balance",
     {"balance_infos": [{"currency": "USD", "total_balance": "1"}]}),
    ("https://api.orcarouter.ai/v1", "https://api.orcarouter.ai/v1/tools/balance",
     {"success": True, "data": {"wallet_usd": 1, "spendable_usd": 1}}),
    ("https://api.novita.ai/openai", "https://api.novita.ai/openapi/v1/billing/balance/detail",
     {"availableBalance": "10000"}),
])
def test_custom_known_bases_keep_identity_key_and_proxy(monkeypatch, base, url, payload):
    config = Config.model_validate({
        "network": {"proxy": "http://proxy.example:8080"},
        "providers": {"custom-test": {
            "apiKey": "custom-key", "apiBase": base, "useProxy": True, "displayName": "My connection",
        }},
    })
    calls = []

    def fetch(target, headers, proxy):
        calls.append((target, headers["Authorization"], proxy))
        return payload

    monkeypatch.setattr(quotas, "_fetch", fetch)
    settings = config.providers.model_extra["custom-test"]
    result = quotas._custom_lookup(config, "custom-test", settings)
    assert result["provider"] == "custom-test"
    assert result["label"] == "My connection"
    assert result["status"] == "ok"
    assert calls == [(url, "Bearer custom-key", "http://proxy.example:8080")]

    def fail(*_):
        raise httpx.ConnectError("private")

    monkeypatch.setattr(quotas, "_fetch", fail)
    result = quotas._custom_lookup(config, "custom-test", settings)
    assert result == {"provider": "custom-test", "label": "My connection", "status": "error", "windows": []}


@pytest.mark.parametrize("base", [
    "https://openrouter.ai.example.test/api/v1",
    "https://openrouter.ai@evil.example/api/v1",
    "http://openrouter.ai/api/v1",
    "https://api.deepseek.com/v1?redirect=evil",
])
def test_custom_unknown_or_misleading_base_never_sends_key(monkeypatch, base):
    config = Config.model_validate({"providers": {"custom-test": {"apiKey": "secret", "apiBase": base}}})
    monkeypatch.setattr(quotas, "_fetch", lambda *_: pytest.fail("unexpected network request"))
    settings = config.providers.model_extra["custom-test"]
    assert quotas._custom_lookup(config, "custom-test", settings)["status"] == "unavailable"


def test_custom_known_base_without_key_never_makes_request(monkeypatch):
    config = Config.model_validate({"providers": {"custom-test": {"apiBase": "https://openrouter.ai/api/v1"}}})
    monkeypatch.setattr(quotas, "_fetch", lambda *_: pytest.fail("unexpected network request"))
    settings = config.providers.model_extra["custom-test"]
    assert quotas._custom_lookup(config, "custom-test", settings)["status"] == "unavailable"


def test_many_slow_custom_lookups_return_explicit_errors_before_deadline(monkeypatch):
    config = Config.model_validate({"providers": {
        f"custom-{i}": {"apiKey": "fixture", "apiBase": "https://openrouter.ai/api/v1"}
        for i in range(24)
    }})
    release = Event()
    monkeypatch.setattr(quotas, "_LOOKUP_TIMEOUT_SECONDS", 0.2)
    for name in ("_codex", "_copilot", "_orcarouter", "_openrouter", "_deepseek", "_novita"):
        monkeypatch.setattr(
            quotas, name,
            lambda _config, name=name: {"provider": name, "status": "not_connected", "windows": []},
        )

    def blocked(_config, name, _settings):
        release.wait(timeout=5)
        return {"provider": name, "status": "ok", "windows": []}

    monkeypatch.setattr(quotas, "_custom_lookup", blocked)
    start = monotonic()
    try:
        providers = quotas.provider_quotas(config)["providers"]
        assert monotonic() - start < 2
        assert isinstance(providers, list)
        custom = [item for item in providers if item["provider"].startswith("custom-")]
        assert len(custom) == 24
        assert all(item["status"] == "error" for item in custom)
        assert all(item["label"] == item["provider"] for item in custom)
    finally:
        release.set()
