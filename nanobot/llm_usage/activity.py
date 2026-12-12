from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from loguru import logger

from nanobot.events import AgentEvent
from nanobot.llm_usage.context import current_llm_usage_source

if TYPE_CHECKING:
    from nanobot.providers.base import LLMProvider

_lock = threading.Lock()
_active: dict[str, dict[str, object]] = {}
_revision = 0
_listeners: set[Callable[[dict[str, object]], None]] = set()


@dataclass(frozen=True)
class ProviderActivityChanged(AgentEvent):
    snapshot: dict[str, object]


def _snapshot_locked(*, recorded: bool = False) -> dict[str, object]:
    return {
        "revision": _revision,
        "active": [entry.copy() for entry in _active.values()],
        "recorded": recorded,
    }


def activity_snapshot() -> dict[str, object]:
    with _lock:
        return _snapshot_locked()


def subscribe_activity(listener: Callable[[dict[str, object]], None]) -> Callable[[], None]:
    with _lock:
        _listeners.add(listener)

    def unsubscribe() -> None:
        with _lock:
            _listeners.discard(listener)

    return unsubscribe


def _changed(*, recorded: bool = False) -> tuple[dict[str, object], tuple[Callable[[dict[str, object]], None], ...]]:
    global _revision
    _revision += 1
    return _snapshot_locked(recorded=recorded), tuple(_listeners)


def _notify(snapshot: dict[str, object], listeners: tuple[Callable[[dict[str, object]], None], ...]) -> None:
    for listener in listeners:
        try:
            listener(snapshot)
        except Exception:
            logger.exception("failed to publish LLM activity")


def notify_recorded() -> None:
    with _lock:
        snapshot, listeners = _changed(recorded=True)
    _notify(snapshot, listeners)


@contextmanager
def track_call(provider: LLMProvider, kwargs: dict[str, Any], *, stream: bool) -> Generator[None]:
    if not provider.has_llm_call_observer:
        yield
        return
    try:
        call_id = uuid.uuid4().hex
        model = kwargs.get("model")
        entry: dict[str, object] = {
            "id": call_id,
            "started_at_ms": time.time_ns() // 1_000_000,
            "provider": provider.provider_name[:120],
            "model": (model if isinstance(model, str) and model else provider.get_default_model())[:240],
            "source": current_llm_usage_source(),
            "stream": stream,
        }
        with _lock:
            _active[call_id] = entry
            snapshot, listeners = _changed()
        _notify(snapshot, listeners)
    except Exception:
        logger.exception("failed to track active LLM call")
        yield
        return
    try:
        yield
    finally:
        with _lock:
            _active.pop(call_id, None)
            snapshot, listeners = _changed()
        _notify(snapshot, listeners)


def active_calls() -> list[dict[str, object]]:
    with _lock:
        return [entry.copy() for entry in _active.values()]
