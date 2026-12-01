from nanobot.agent.model_escalation import update_model_escalation
from nanobot.providers.model_options import ModelOptions
from nanobot.session.model_selection import SESSION_MODEL_PRESET_METADATA_KEY, SessionModelPreset

CHAIN = ["nestor", "nestor-expert", "nestor-deep"]
FAILED_TOOL = {"name": "mcp_tomtom_routing", "status": "error", "detail": "Invalid parameters"}


def _update(metadata, *, active="nestor", session_preset=None, events=None):
    return update_model_escalation(
        metadata,
        chain=CHAIN,
        failure_turns=2,
        base_preset="nestor",
        active_preset=active,
        session_preset=session_preset,
        tool_events=[FAILED_TOOL] if events is None else events,
    )


def test_escalates_one_tier_after_two_same_goal_tool_failure_turns() -> None:
    metadata = {
        "goal_state": {
            "status": "active",
            "objective": "Plan travel between work locations",
        }
    }

    assert _update(metadata) is None
    assert _update(metadata) == "nestor-expert"
    assert SessionModelPreset.from_metadata(metadata).base_preset == "nestor-expert"

    assert _update(
        metadata,
        active="nestor-expert",
        session_preset="nestor-expert",
    ) is None
    assert _update(
        metadata,
        active="nestor-expert",
        session_preset="nestor-expert",
    ) == "nestor-deep"


def test_external_tool_failure_does_not_escalate_and_manual_preset_is_respected() -> None:
    metadata = {}

    assert _update(
        metadata,
        events=[{"name": "web_search", "status": "error", "detail": "Network error"}],
    ) is None
    assert not metadata

    metadata[SESSION_MODEL_PRESET_METADATA_KEY] = "nestor-expert"
    assert _update(metadata, active="nestor-expert", session_preset="nestor-expert") is None
    assert SessionModelPreset.from_metadata(metadata).base_preset == "nestor-expert"


def test_successful_turn_resets_consecutive_failure_count() -> None:
    metadata = {}

    assert _update(metadata) is None
    assert _update(metadata, events=[]) is None
    assert _update(metadata) is None
    assert _update(metadata) == "nestor-expert"
    assert SessionModelPreset.from_metadata(metadata).base_preset == "nestor-expert"


def test_escalation_preserves_session_model_options() -> None:
    metadata = SessionModelPreset(overrides=ModelOptions(reasoning_effort="high")).metadata_update()

    assert _update(metadata) is None
    assert _update(metadata) == "nestor-expert"
    selection = SessionModelPreset.from_metadata(metadata)
    assert selection.base_preset == "nestor-expert"
    assert selection.overrides.reasoning_effort == "high"


def test_completed_goal_restores_the_configured_starting_preset() -> None:
    metadata = {
        SESSION_MODEL_PRESET_METADATA_KEY: "nestor-expert",
        "_nanobot_model_escalation": {
            "preset": "nestor-expert",
            "tier": 1,
            "failures": 0,
            "failure_signature": None,
        },
        "goal_state": {"status": "completed", "objective": "Plan travel"},
    }

    assert _update(
        metadata,
        active="nestor-expert",
        session_preset="nestor-expert",
        events=[],
    ) == "nestor"
    assert SessionModelPreset.from_metadata(metadata).base_preset is None
    assert "_nanobot_model_escalation" not in metadata

    metadata["goal_state"] = {"status": "active", "objective": "Another task"}
    assert _update(metadata) is None
    assert _update(metadata) == "nestor-expert"
