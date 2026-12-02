"""Periodic, persistent threshold alerts for observable provider quotas."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
from pathlib import Path
from typing import TYPE_CHECKING, cast

import httpx
from loguru import logger

from nanobot.bus.events import OutboundMessage
from nanobot.config.loader import load_config
from nanobot.config.schema import QuotaAlertsConfig
from nanobot.utils.file_io import write_text_atomic
from nanobot.webui.provider_quotas import provider_quotas

if TYPE_CHECKING:
    from nanobot.channels.manager import ChannelManager


def _observations(payload: dict[str, object]) -> list[tuple[str, float]]:
    result: list[tuple[str, float]] = []
    providers = payload.get("providers")
    if not isinstance(providers, list):
        return result
    for raw_provider in cast(list[object], providers):
        if not isinstance(raw_provider, dict):
            continue
        provider = cast(dict[str, object], raw_provider)
        name, windows = provider.get("provider"), provider.get("windows")
        if provider.get("status") != "ok" or not isinstance(name, str) or not isinstance(windows, list):
            continue
        for raw_window in cast(list[object], windows):
            if not isinstance(raw_window, dict):
                continue
            window = cast(dict[str, object], raw_window)
            if window.get("unlimited") is True:
                continue
            period = window.get("period_seconds") or window.get("period") or window.get("kind")
            if not isinstance(period, (str, int, float)) or isinstance(period, bool):
                continue
            value = window.get("remaining_percent")
            if value is None:
                remaining, total = window.get("remaining"), window.get("total")
                if (
                    isinstance(remaining, (int, float)) and not isinstance(remaining, bool)
                    and isinstance(total, (int, float)) and not isinstance(total, bool) and total > 0
                ):
                    value = 100 * remaining / total
            if not isinstance(value, (int, float)) or isinstance(value, bool) or not math.isfinite(value):
                continue
            kind = window.get("kind") if isinstance(window.get("kind"), str) else "quota"
            result.append((f"{name}:{kind}:{period}", max(0, min(100, float(value)))))
    return result


class QuotaAlertMonitor:
    def __init__(self, config_path: Path, channels: ChannelManager) -> None:
        self.config_path = config_path
        self.channels = channels
        self.state_path = config_path.with_name(f"{config_path.name}.quota-alerts.json")

    def _load_state(self) -> set[str]:
        if not self.state_path.exists():
            return set()
        data: object = json.loads(self.state_path.read_text(encoding="utf-8"))
        if not isinstance(data, list) or not all(isinstance(item, str) for item in cast(list[object], data)):
            raise ValueError("Invalid quota alert state")
        return set(cast(list[str], data))

    def _save_state(self, state: set[str]) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        write_text_atomic(self.state_path, json.dumps(sorted(state)))

    @staticmethod
    def _key(settings: QuotaAlertsConfig, name: str) -> str:
        identity = f"{settings.signal_recipient}\0{settings.threshold_percent}\0{name}"
        return hashlib.sha256(identity.encode()).hexdigest()

    async def check(self) -> int:
        config = await asyncio.to_thread(load_config, self.config_path)
        settings = config.gateway.quota_alerts
        if not settings.enabled:
            return settings.interval_s
        channel = self.channels.get_channel("signal")
        if channel is None:
            logger.warning("Quota alerts enabled but Signal channel is unavailable")
            return settings.interval_s
        state = await asyncio.to_thread(self._load_state)
        payload = await asyncio.to_thread(provider_quotas, config)
        latest = await asyncio.to_thread(load_config, self.config_path)
        if latest != config:
            return latest.gateway.quota_alerts.interval_s
        observations = _observations(payload)
        for name, percent in observations:
            key = self._key(settings, name)
            if percent >= settings.threshold_percent and key in state:
                state.remove(key)
                await asyncio.to_thread(self._save_state, state)
            elif percent < settings.threshold_percent and key not in state:
                message = (
                    f"Quota alert: {name} has {percent:.1f}% remaining "
                    f"(threshold {settings.threshold_percent}%)."
                )
                await channel.send(OutboundMessage(
                    channel="signal", chat_id=settings.signal_recipient, content=message,
                ))
                state.add(key)
                await asyncio.to_thread(self._save_state, state)
        return settings.interval_s

    async def run(self) -> None:
        while True:
            try:
                delay = await self.check()
            except (OSError, ValueError, RuntimeError, httpx.HTTPError):
                logger.exception("Quota alert check failed; retrying in 60 seconds")
                delay = 60
            await asyncio.sleep(delay)
