from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from nanobot.config.loader import load_config, save_config
from nanobot.config.quota_alerts import update_quota_alerts
from nanobot.config.schema import Config
from nanobot.webui import quota_alerts


def _payload(percent):
    return {"providers": [{
        "provider": "openai_codex", "status": "ok",
        "windows": [{"period_seconds": 18000, "remaining_percent": percent}],
    }]}


@pytest.mark.asyncio
async def test_alert_is_persistent_rearmed_on_recovery_and_retries_failed_send(tmp_path, monkeypatch):
    config_path = tmp_path / "config.json"
    config = Config()
    update_quota_alerts(config, {"enabled": True, "signal_recipient": "+123", "interval_s": 60})
    save_config(config, config_path)
    channel = SimpleNamespace(send=AsyncMock())
    channels = SimpleNamespace(get_channel=lambda name: channel if name == "signal" else None)
    current = _payload(19)
    monkeypatch.setattr(quota_alerts, "provider_quotas", lambda _: current)
    monitor = quota_alerts.QuotaAlertMonitor(config_path, channels)
    await monitor.check()
    assert channel.send.await_count == 1
    assert channel.send.await_args.args[0].chat_id == "+123"
    assert "+123" not in monitor.state_path.read_text()
    await quota_alerts.QuotaAlertMonitor(config_path, channels).check()
    assert channel.send.await_count == 1
    current["providers"][0]["status"] = "error"
    await monitor.check()
    current["providers"][0]["status"] = "ok"
    await monitor.check()
    assert channel.send.await_count == 1
    current["providers"][0]["windows"][0]["remaining_percent"] = 20
    await monitor.check()
    current["providers"][0]["windows"][0]["remaining_percent"] = 19
    channel.send.side_effect = RuntimeError("offline")
    with pytest.raises(RuntimeError):
        await monitor.check()
    channel.send.side_effect = None
    await monitor.check()
    assert channel.send.await_count == 3


@pytest.mark.asyncio
async def test_unavailable_or_unlimited_quotas_do_not_alert(tmp_path, monkeypatch):
    config_path = tmp_path / "config.json"
    config = Config()
    update_quota_alerts(config, {"enabled": True, "signal_recipient": "+123"})
    save_config(config, config_path)
    channel = SimpleNamespace(send=AsyncMock())
    channels = SimpleNamespace(get_channel=lambda _: channel)
    monkeypatch.setattr(quota_alerts, "provider_quotas", lambda _: {"providers": [
        {"provider": "github_copilot", "status": "ok", "windows": [
            {"period": "monthly", "unlimited": True, "remaining": 0, "total": 10},
        ]},
        {"provider": "orcarouter", "status": "ok", "windows": [], "balance": {"wallet_usd": 0}},
        {"provider": "gemini", "status": "unavailable", "windows": []},
    ]})
    await quota_alerts.QuotaAlertMonitor(config_path, channels).check()
    channel.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_alert_is_not_sent_if_settings_change_during_lookup(tmp_path, monkeypatch):
    config_path = tmp_path / "config.json"
    config = Config()
    update_quota_alerts(config, {"enabled": True, "signal_recipient": "+123"})
    save_config(config, config_path)
    channel = SimpleNamespace(send=AsyncMock())
    channels = SimpleNamespace(get_channel=lambda _: channel)

    def lookup(_config):
        config.gateway.quota_alerts.enabled = False
        save_config(config, config_path)
        return _payload(1)

    monkeypatch.setattr(quota_alerts, "provider_quotas", lookup)
    await quota_alerts.QuotaAlertMonitor(config_path, channels).check()
    channel.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_alert_is_not_sent_if_provider_changes_during_lookup(tmp_path, monkeypatch):
    config_path = tmp_path / "config.json"
    config = Config()
    update_quota_alerts(config, {"enabled": True, "signal_recipient": "+123"})
    save_config(config, config_path)
    channel = SimpleNamespace(send=AsyncMock())

    def lookup(_config):
        config.providers.openrouter.api_key = "new-key"
        save_config(config, config_path)
        return _payload(1)

    monkeypatch.setattr(quota_alerts, "provider_quotas", lookup)
    await quota_alerts.QuotaAlertMonitor(
        config_path, SimpleNamespace(get_channel=lambda _: channel),
    ).check()
    channel.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_invalid_saved_state_is_not_overwritten(tmp_path, monkeypatch):
    config_path = tmp_path / "config.json"
    config = Config()
    update_quota_alerts(config, {"enabled": True, "signal_recipient": "+123"})
    save_config(config, config_path)
    channel = SimpleNamespace(send=AsyncMock())
    monitor = quota_alerts.QuotaAlertMonitor(config_path, SimpleNamespace(get_channel=lambda _: channel))
    monitor.state_path.write_text("{", encoding="utf-8")
    monkeypatch.setattr(quota_alerts, "provider_quotas", lambda _: _payload(1))
    with pytest.raises(ValueError):
        await monitor.check()
    assert monitor.state_path.read_text() == "{"
    channel.send.assert_not_awaited()


def test_alert_settings_validation_is_atomic(tmp_path):
    config = Config()
    with pytest.raises(ValueError):
        update_quota_alerts(config, {"enabled": True})
    assert not config.gateway.quota_alerts.enabled
    with pytest.raises(ValueError):
        update_quota_alerts(config, {"threshold_percent": 0})
    path = tmp_path / "config.json"
    update_quota_alerts(config, {"enabled": True, "signal_recipient": " group ", "threshold_percent": 15})
    save_config(config, path)
    restored = load_config(path).gateway.quota_alerts
    assert restored.enabled and restored.signal_recipient == "group" and restored.threshold_percent == 15


def test_quota_alert_cli_updates_the_same_configuration(tmp_path):
    from typer.testing import CliRunner

    from nanobot.cli.commands import app

    path = tmp_path / "config.json"
    save_config(Config(), path)
    result = CliRunner().invoke(app, [
        "quota-alerts", "--config", str(path), "--enabled", "--recipient", "+123",
        "--threshold", "15", "--interval", "60",
    ])
    assert result.exit_code == 0, result.output
    settings = load_config(path).gateway.quota_alerts
    assert settings.enabled and settings.signal_recipient == "+123" and settings.threshold_percent == 15
    assert "+123" not in result.output
