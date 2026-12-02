from types import SimpleNamespace

import httpx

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
