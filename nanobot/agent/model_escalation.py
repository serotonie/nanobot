from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, MutableMapping
from typing import Any, cast

from nanobot.session.goal_state import goal_state_raw, parse_goal_state
from nanobot.session.model_selection import SESSION_MODEL_KEYS, SessionModelPreset

AUTO_MODEL_ESCALATION_METADATA_KEY = "_nanobot_model_escalation"
_EXTERNAL_FAILURE = re.compile(
    r"\b(authentication|unauthorized|forbidden|permission (?:denied|error)|quota|"
    r"rate[\s-]?limit|429|timeout|timed out|network (?:error|failure|unavailable|is unreachable)|"
    r"connection (?:refused|reset|failed|error|timed out)|service unavailable|"
    r"temporarily unavailable|authentification|non autorisé|limite de débit|réseau|"
    r"connexion (?:refusée|perdue|expirée)|délai dépassé|service indisponible)\b",
    re.IGNORECASE,
)


def _set_preset(metadata: MutableMapping[str, Any], preset: str | None) -> None:
    selection = SessionModelPreset.from_metadata(metadata)
    for key in SESSION_MODEL_KEYS:
        metadata.pop(key, None)
    metadata.update(SessionModelPreset(preset, selection.overrides).metadata_update())


def failed_tool_signature(
    tool_events: list[dict[str, str]],
    session_metadata: Mapping[str, object],
) -> str | None:
    failed_tools = sorted({
        event["name"]
        for event in tool_events
        if event.get("status") == "error"
        and isinstance(event.get("name"), str)
        and event["name"]
        and not _EXTERNAL_FAILURE.search(event.get("detail", ""))
    })
    if not failed_tools:
        return None

    goal = parse_goal_state(goal_state_raw(session_metadata))
    objective = goal.get("objective") if goal and goal.get("status") == "active" else None
    identity = objective.strip().casefold() if isinstance(objective, str) else ""
    if not identity:
        identity = ",".join(failed_tools)
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def update_model_escalation(
    metadata: MutableMapping[str, Any],
    *,
    chain: list[str],
    failure_turns: int,
    base_preset: str,
    active_preset: str,
    session_preset: str | None,
    tool_events: list[dict[str, str]],
) -> str | None:
    """Persist a session-local tier change after repeated same-goal tool failures."""
    raw_state = metadata.get(AUTO_MODEL_ESCALATION_METADATA_KEY)
    state = cast(dict[str, Any], raw_state) if isinstance(raw_state, dict) else None

    managed_preset = state.get("preset") if state is not None else None
    managed = (
        isinstance(managed_preset, str)
        and (
            managed_preset == session_preset
            or (
                managed_preset == chain[0]
                and session_preset is None
            )
        )
        and managed_preset == active_preset
        and managed_preset in chain
    )
    if state is not None and not managed:
        metadata.pop(AUTO_MODEL_ESCALATION_METADATA_KEY, None)
        state = None

    goal = parse_goal_state(goal_state_raw(metadata))
    if (
        managed
        and goal is not None
        and goal.get("status") in {"completed", "cancelled"}
    ):
        _set_preset(metadata, None)
        metadata.pop(AUTO_MODEL_ESCALATION_METADATA_KEY, None)
        return chain[0]

    if not managed:
        if session_preset is not None or base_preset != chain[0] or active_preset != chain[0]:
            return None
        tier = 0
        failures = 0
        previous_signature = None
    else:
        assert state is not None
        tier_value = state.get("tier")
        failure_value = state.get("failures")
        tier = (
            tier_value
            if isinstance(tier_value, int) and not isinstance(tier_value, bool)
            else chain.index(active_preset)
        )
        tier = min(max(tier, 0), len(chain) - 1)
        failures = (
            failure_value
            if isinstance(failure_value, int) and not isinstance(failure_value, bool)
            else 0
        )
        previous_signature = state.get("failure_signature")

    signature = failed_tool_signature(tool_events, metadata)
    if signature is None:
        if managed:
            metadata[AUTO_MODEL_ESCALATION_METADATA_KEY] = {
                "preset": active_preset,
                "tier": tier,
                "failures": 0,
                "failure_signature": None,
            }
        return None

    failures = failures + 1 if signature == previous_signature else 1
    if failures >= failure_turns and tier < len(chain) - 1:
        next_tier = tier + 1
        next_preset = chain[next_tier]
        _set_preset(metadata, next_preset)
        metadata[AUTO_MODEL_ESCALATION_METADATA_KEY] = {
            "preset": next_preset,
            "tier": next_tier,
            "failures": 0,
            "failure_signature": None,
        }
        return next_preset

    metadata[AUTO_MODEL_ESCALATION_METADATA_KEY] = {
        "preset": active_preset,
        "tier": tier,
        "failures": failures,
        "failure_signature": signature,
    }
    return None
