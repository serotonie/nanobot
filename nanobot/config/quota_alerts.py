"""Validated updates to quota alert configuration."""

from typing import Any

from pydantic import ValidationError

from nanobot.config.schema import Config, QuotaAlertsConfig


def update_quota_alerts(config: Config, values: dict[str, Any]) -> dict[str, Any]:
    allowed = {"enabled", "signal_recipient", "threshold_percent", "interval_s"}
    if values.keys() - allowed:
        raise ValueError("Unknown quota alert setting")
    candidate = {**config.gateway.quota_alerts.model_dump(), **values}
    try:
        updated = QuotaAlertsConfig.model_validate(candidate, strict=True)
    except ValidationError as exc:
        error = exc.errors(include_input=False, include_url=False)[0]
        raise ValueError(f"{'.'.join(map(str, error['loc']))}: {error['msg']}") from None
    config.gateway.quota_alerts = updated
    return updated.model_dump()
