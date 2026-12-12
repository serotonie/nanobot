from __future__ import annotations

import errno
import os
import re
import time
from hashlib import sha256
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from agent.runner_helpers import make_run_spec
from nanobot.config.schema import AgentDefaults
from nanobot.providers.base import LLMResponse, LLMUsage, ToolCallRequest

_MAX_TOOL_RESULT_CHARS = AgentDefaults().max_tool_result_chars


async def test_tool_result_offload_normalization_and_preview_budgets(tmp_path):
    from nanobot.agent.context_governance import ContextGovernanceConfig, ContextGovernor
    from nanobot.agent.tools.filesystem import ReadFileTool
    from nanobot.agent.tools.registry import ToolRegistry
    from nanobot.agent.tools.search import GrepTool
    from nanobot.utils.helpers import maybe_persist_tool_result

    # 1. Unrecognized result list blocks are not partially offloaded
    for idx, invalid_block in enumerate([42, ["nested"], {}, {"type": "text", "text": 42}]):
        case_dir = tmp_path / f"invalid_{idx}"
        case_dir.mkdir()
        result = [{"type": "text", "text": "x" * 20_000}, invalid_block]
        config = ContextGovernanceConfig(
            provider=MagicMock(), model="test", tools=ToolRegistry(), workspace=case_dir,
            session_key="invalid", max_tool_result_chars=2048,
        )
        assert ContextGovernor.normalize_tool_result(config, "call", "custom", result) is result
        assert list(case_dir.iterdir()) == []

    # 2. Offload preview uses budget and retains both head and tail
    content = "FIRST MATCH\n" + "x" * 20000 + "\n(use offset=250 to continue)"
    for budget in (2048, 16000):
        case_dir = tmp_path / f"budget_{budget}"
        case_dir.mkdir()
        result = maybe_persist_tool_result(case_dir, "search", "call", content, max_chars=budget)
        assert budget - 10 <= len(result) <= budget
        assert "FIRST MATCH" in result
        assert "use offset=250 to continue" in result
        assert "Read the saved file" in result
        assert (case_dir / ".nanobot/tool-results/search/call.txt").read_text(encoding="utf-8") == content

    # 3. Tiny budget keeps complete readable reference and is idempotent
    tiny_dir = tmp_path / "tiny"
    tiny_dir.mkdir()
    tools = ToolRegistry()
    reader = ReadFileTool(workspace=tiny_dir, allowed_dir=tiny_dir)
    tools.register(reader)
    session_key = "review-session-0123456789-0123456789"
    call_id = "call_012345678901234567890123456789"
    config = ContextGovernanceConfig(
        provider=MagicMock(), model="test", tools=tools, workspace=tiny_dir,
        session_key=session_key, max_tool_result_chars=64,
    )
    raw = "y" * 20_000
    reference = ContextGovernor.normalize_tool_result(config, call_id, "exec", raw)
    assert reference.startswith("[truncated: ") and reference.endswith("]")
    path = reference.removeprefix("[truncated: ").removesuffix("]")
    assert raw in await reader.execute(path=path)
    assert ContextGovernor.normalize_tool_result(config, call_id, "exec", reference) == reference
    assert (tiny_dir / path).read_text(encoding="utf-8") == raw

    # 4. Grep page survives default result normalization without offloading
    grep_dir = tmp_path / "grep"
    grep_dir.mkdir()
    (grep_dir / "source.txt").write_text(
        "\n".join(f"needle {n} " + "x" * 100 for n in range(200)), encoding="utf-8",
    )
    page = await GrepTool(workspace=grep_dir).execute(pattern="needle", head_limit=0)
    config = ContextGovernanceConfig(
        provider=MagicMock(), model="test", tools=ToolRegistry(), workspace=grep_dir,
        session_key="search", max_tool_result_chars=_MAX_TOOL_RESULT_CHARS,
    )
    normalized = ContextGovernor.normalize_tool_result(config, "call", "grep", page)
    assert "use offset=" in normalized
    assert len(normalized) <= _MAX_TOOL_RESULT_CHARS
    assert normalized == page
    assert not (grep_dir / ".nanobot/tool-results").exists()


<<<<<<< HEAD
@pytest.mark.parametrize(
    "call_id", ["call_big", "call_" + "x" * 453, "call_" + "界" * 150 + "|fc_123"],
)
async def test_runner_persists_large_tool_results_for_follow_up_calls(tmp_path, call_id):
=======
def test_persist_tool_result_pruning_atomicity_and_cleanup_errors(monkeypatch, tmp_path):
    from nanobot.utils.helpers import maybe_persist_tool_result

    # 1. Prunes old session buckets, retains recent buckets, leaves no temp files
    prune_dir = tmp_path / "prune"
    prune_dir.mkdir()
    root = prune_dir / ".nanobot" / "tool-results"
    old_bucket = root / "old_session"
    recent_bucket = root / "recent_session"
    old_bucket.mkdir(parents=True)
    recent_bucket.mkdir(parents=True)
    (old_bucket / "old.txt").write_text("old", encoding="utf-8")
    (recent_bucket / "recent.txt").write_text("recent", encoding="utf-8")

    stale = time.time() - (8 * 24 * 60 * 60)
    os.utime(old_bucket, (stale, stale))
    os.utime(old_bucket / "old.txt", (stale, stale))

    persisted = maybe_persist_tool_result(
        prune_dir, "current:session", "call_big", "x" * 5000, max_chars=64,
    )
    assert "truncated" in persisted
    assert ".nanobot" in persisted
    assert not old_bucket.exists()
    assert recent_bucket.exists()
    assert (root / "current_session" / "call_big.txt").exists()
    assert list((root / "current_session").glob("*.tmp")) == []

    # 2. Cleanup errors are logged without failing persistence
    err_dir = tmp_path / "cleanup_err"
    err_dir.mkdir()
    warnings: list[str] = []
    with monkeypatch.context() as mp:
        mp.setattr(
            "nanobot.utils.helpers._cleanup_tool_result_buckets",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("busy")),
        )
        mp.setattr(
            "nanobot.utils.helpers.logger.exception",
            lambda message, *args: warnings.append(message.format(*args)),
        )
        persisted = maybe_persist_tool_result(
            err_dir, "current:session", "call_big", "x" * 5000, max_chars=64,
        )
    assert "truncated" in persisted
    assert ".nanobot" in persisted
    assert warnings and "Failed to clean stale tool result buckets" in warnings[0]


async def test_runner_persists_large_results_skips_read_file_and_handles_failure(tmp_path):
>>>>>>> 55265dcede0f97d79f2c68ad61aaa6164d4fe9b3
    from nanobot.agent.loop import AgentLoop
    from nanobot.agent.runner import AgentRunner
    from nanobot.agent.tools.filesystem import ReadFileTool
    from nanobot.session.manager import Session

    # 1. Large non-read_file tool result is persisted, readable, saved, and replayed stably
    ws1 = tmp_path / "persist"
    ws1.mkdir()
    provider = MagicMock()
    captured_second_call: list[dict] = []
    call_count = {"n": 0}

    async def chat_stream_with_retry(*, messages, **kwargs):
        call_count["n"] += 1
        if call_count["n"] == 1:
            return LLMResponse(
                content="working",
                tool_calls=[ToolCallRequest(id=call_id, name="list_dir", arguments={"path": "."})],
                usage=LLMUsage.reported(input_tokens=5, output_tokens=3),
            )
        captured_second_call[:] = messages
        return LLMResponse(content="done", tool_calls=[], usage=None)

    provider.chat_stream_with_retry = chat_stream_with_retry
    tools = MagicMock()
    tools.get_definitions.return_value = []
    tools.execute = AsyncMock(return_value="x" * 20_000)

    result = await AgentRunner().run(make_run_spec(
        provider,
        initial_messages=[{"role": "user", "content": "do task"}],
        tools=tools,
        model="test-model",
        max_iterations=2,
        workspace=ws1,
        session_key="test:runner",
        max_tool_result_chars=2048,
    ))
    assert result.final_content == "done"
    tool_message = next(msg for msg in captured_second_call if msg.get("role") == "tool")
    assert len(tool_message["content"]) <= 2048
    assert "[tool output persisted]" in tool_message["content"]
    assert "Result truncated. Read the saved file" in tool_message["content"]
    assert "tool-results" in tool_message["content"]
<<<<<<< HEAD
    assert tool_message["tool_call_id"] == call_id
    assistant = next(msg for msg in captured_second_call if msg.get("tool_calls"))
    assert assistant["tool_calls"][0]["id"] == call_id
    persisted_path = next((tmp_path / ".nanobot" / "tool-results").glob("*/*.txt"))
    assert str(persisted_path) in tool_message["content"]
    assert persisted_path.read_text(encoding="utf-8") == "x" * 20_000

    from nanobot.agent.tools.filesystem import ReadFileTool

    readback = await ReadFileTool(workspace=tmp_path).execute(
        path=str(persisted_path)
=======
    persisted_path = ws1 / ".nanobot" / "tool-results" / "test_runner" / "call_big.txt"
    assert persisted_path.read_text(encoding="utf-8") == "x" * 20_000
    readback = await ReadFileTool(workspace=ws1).execute(
        path=".nanobot/tool-results/test_runner/call_big.txt"
>>>>>>> 55265dcede0f97d79f2c68ad61aaa6164d4fe9b3
    )
    assert "x" * 20_000 in readback

    loop = AgentLoop.__new__(AgentLoop)
    session = Session(key="test:runner")
    loop._save_turn(session, result.messages, skip=1)
    persisted_tool = next(message for message in session.messages if message.get("role") == "tool")
    assert persisted_tool["content"] == tool_message["content"]

    replay_provider = MagicMock()
    replay_provider.chat_stream_with_retry = AsyncMock(
        return_value=LLMResponse(content="replayed", tool_calls=[], usage=None)
    )
    replay_tools = MagicMock()
    replay_tools.get_definitions.return_value = []
    replay_result = await AgentRunner().run(make_run_spec(
        replay_provider,
        initial_messages=[*session.get_history(), {"role": "user", "content": "continue"}],
        tools=replay_tools,
        model="test-model",
        max_iterations=1,
        workspace=ws1,
        session_key="test:runner",
        max_tool_result_chars=2048,
    ))
    replay_tool = next(
        message
        for message in replay_provider.chat_stream_with_retry.await_args.kwargs["messages"]
        if message.get("role") == "tool"
    )
    assert replay_result.final_content == "replayed"
    assert replay_tool["content"] == tool_message["content"]
    assert replay_tool["tool_call_id"] == call_id


@pytest.mark.parametrize(
    ("session_key", "call_id"),
    [
        ("session", "a" * 213),
        ("session", "a" * 214),
        ("session", "a" * 251),
        ("session", "a" * 458),
        ("session", "界" * 71),
        ("session", "界" * 72),
        ("s" * 255, "call"),
        ("s" * 256, "call"),
        ("界" * 85, "call"),
        ("界" * 150, "界" * 150),
    ],
)
def test_persist_tool_result_bounds_names_and_reuses_output(
    tmp_path, monkeypatch, session_key, call_id,
):
    from nanobot.utils import file_io
    from nanobot.utils.helpers import maybe_persist_tool_result

    temporary_names = []
    replace = Path.replace

    def checked_replace(source, target):
        temporary_names.append(source.name)
        assert len(source.name.encode("utf-8")) <= 255
        assert source.read_text(encoding="utf-8") == raw
        return replace(source, target)

    monkeypatch.setattr(file_io.Path, "replace", checked_replace)
    raw = "完整 output\n" * 1000
    reference = maybe_persist_tool_result(tmp_path, session_key, call_id, raw, max_chars=64)
    path = Path(reference.removeprefix("[truncated: ").removesuffix("]"))
    assert path.is_relative_to(tmp_path / ".nanobot" / "tool-results")
    assert len(path.parent.name.encode("utf-8")) <= 255
    assert len(path.name.encode("utf-8")) + 38 <= 255
    assert path.read_text(encoding="utf-8") == raw
    assert len(temporary_names) == 1
    assert list(path.parent.iterdir()) == [path]

    # A subsequent process can reuse the same file without rewriting it.
    monkeypatch.setattr(file_io.Path, "replace", lambda *_: pytest.fail("rewrote tool result"))
    assert maybe_persist_tool_result(
        tmp_path, session_key, call_id, raw, max_chars=64,
    ) == reference
    assert path.read_text(encoding="utf-8") == raw


@pytest.mark.parametrize("component", ["session", "call"])
@pytest.mark.parametrize(
    "identifiers",
    [
        ["a:b", "a/b", "a_b"],
        [" " + "name", "name"],
        ["x" * 458 + "a", "x" * 458 + "b"],
        ["界" * 150 + "a", "界" * 150 + "b"],
        ["a:b", "~" + sha256(b"a:b").hexdigest()],
        [".", "..", "default"],
    ],
)
def test_persist_tool_result_keeps_distinct_identifiers_isolated(tmp_path, component, identifiers):
    from nanobot.utils.helpers import maybe_persist_tool_result

    paths = []
    for index, identifier in enumerate(identifiers):
        session_key = identifier if component == "session" else "session"
        call_id = identifier if component == "call" else "call"
        content = str(index) * 5000
        reference = maybe_persist_tool_result(tmp_path, session_key, call_id, content, max_chars=64)
        path = Path(reference.removeprefix("[truncated: ").removesuffix("]"))
        assert path.is_relative_to(tmp_path / ".nanobot" / "tool-results")
        paths.append(path)
    assert len(set(paths)) == len(identifiers)
    for index, path in enumerate(paths):
        assert path.read_text(encoding="utf-8") == str(index) * 5000


def test_persist_tool_result_preserves_ordinary_existing_names(tmp_path):
    from nanobot.utils.helpers import maybe_persist_tool_result

    path = tmp_path / ".nanobot/tool-results/session/call.txt"
    path.parent.mkdir(parents=True)
    content = "existing result\n" * 1000
    path.write_text(content, encoding="utf-8")
    reference = maybe_persist_tool_result(tmp_path, "session", "call", content, max_chars=64)
    assert reference == f"[truncated: {path}]"
    assert path.read_text(encoding="utf-8") == content


def test_persist_tool_result_propagates_atomic_write_errors(tmp_path, monkeypatch):
    from nanobot.utils import file_io
    from nanobot.utils.helpers import maybe_persist_tool_result

    def fail_replace(*_args):
        raise OSError(errno.ENOSPC, "disk full")

    monkeypatch.setattr(file_io.Path, "replace", fail_replace)
    with pytest.raises(OSError) as exc:
        maybe_persist_tool_result(tmp_path, "session", "x" * 458, "x" * 5000, max_chars=64)
    assert exc.value.errno == errno.ENOSPC
    assert list((tmp_path / ".nanobot/tool-results").glob("*/*")) == []

<<<<<<< HEAD

def test_persist_tool_result_prunes_old_session_buckets(tmp_path):
    from nanobot.utils.helpers import maybe_persist_tool_result

    root = tmp_path / ".nanobot" / "tool-results"
    old_bucket = root / "old_session"
    recent_bucket = root / "recent_session"
    old_bucket.mkdir(parents=True)
    recent_bucket.mkdir(parents=True)
    (old_bucket / "old.txt").write_text("old", encoding="utf-8")
    (recent_bucket / "recent.txt").write_text("recent", encoding="utf-8")

    stale = time.time() - (8 * 24 * 60 * 60)
    os.utime(old_bucket, (stale, stale))
    os.utime(old_bucket / "old.txt", (stale, stale))

    persisted = maybe_persist_tool_result(
        tmp_path,
        "current:session",
        "call_big",
        "x" * 5000,
        max_chars=64,
    )

    assert "truncated" in persisted
    assert ".nanobot" in persisted
    assert not old_bucket.exists()
    assert recent_bucket.exists()
    assert len(list(root.glob("*/call_big.txt"))) == 1


def test_persist_tool_result_leaves_no_temp_files(tmp_path):
    from nanobot.utils.helpers import maybe_persist_tool_result

    root = tmp_path / ".nanobot" / "tool-results"
    maybe_persist_tool_result(
        tmp_path,
        "current:session",
        "call_big",
        "x" * 5000,
        max_chars=64,
    )

    assert len(list(root.glob("*/call_big.txt"))) == 1
    assert list(root.glob("*/*.tmp")) == []


def test_persist_tool_result_logs_cleanup_failures(monkeypatch, tmp_path):
    from nanobot.utils.helpers import maybe_persist_tool_result

    warnings: list[str] = []

    monkeypatch.setattr(
        "nanobot.utils.helpers._cleanup_tool_result_buckets",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("busy")),
    )
    monkeypatch.setattr(
        "nanobot.utils.helpers.logger.exception",
        lambda message, *args: warnings.append(message.format(*args)),
    )

    persisted = maybe_persist_tool_result(
        tmp_path,
        "current:session",
        "call_big",
        "x" * 5000,
        max_chars=64,
    )

    assert "truncated" in persisted
    assert ".nanobot" in persisted
    assert warnings and "Failed to clean stale tool result buckets" in warnings[0]


async def test_read_file_result_is_not_offloaded(tmp_path):
    from nanobot.agent.runner import AgentRunner

    provider = MagicMock()
    captured_second_call: list[dict] = []
    call_count = {"n": 0}

    async def chat_stream_with_retry(*, messages, **kwargs):
        call_count["n"] += 1
        if call_count["n"] == 1:
            return LLMResponse(
                content="reading",
                tool_calls=[ToolCallRequest(id="call_rf", name="read_file", arguments={"path": "big.txt"})],
                usage=LLMUsage.reported(input_tokens=5, output_tokens=3),
            )
        captured_second_call[:] = messages
        return LLMResponse(content="done", tool_calls=[], usage=None)

    provider.chat_stream_with_retry = chat_stream_with_retry
    tools = MagicMock()
    tools.get_definitions.return_value = []
    tools.execute = AsyncMock(return_value="x" * 20_000)

    runner = AgentRunner()
    result = await runner.run(make_run_spec(provider,
        initial_messages=[{"role": "user", "content": "read big file"}],
        tools=tools,
        model="test-model",
        max_iterations=2,
        workspace=tmp_path,
        session_key="test:runner",
        max_tool_result_chars=2048,
    ))

    assert result.final_content == "done"
    tool_message = next(msg for msg in captured_second_call if msg.get("role") == "tool")
    assert "[tool output persisted]" not in tool_message["content"]
    assert len(tool_message["content"]) == 20_000
    offload_dir = tmp_path / ".nanobot" / "tool-results"
    assert not any(offload_dir.rglob("call_rf.txt")) if offload_dir.exists() else True


async def test_processed_tool_result_is_stable_for_persistence_and_replay(tmp_path):
    from nanobot.agent.loop import AgentLoop
    from nanobot.agent.runner import AgentRunner
    from nanobot.session.manager import Session

=======
    # 2. read_file results are not offloaded and remain stable across save and replay
    ws2 = tmp_path / "read_file"
    ws2.mkdir()
>>>>>>> 55265dcede0f97d79f2c68ad61aaa6164d4fe9b3
    raw_result = "start-" + ("x" * 20_000) + "-end-marker"
    rf_provider = MagicMock()
    rf_tools = MagicMock()
    rf_tools.get_definitions.return_value = []
    rf_tools.execute = AsyncMock(return_value=raw_result)
    rf_provider.chat_stream_with_retry = AsyncMock(side_effect=[
        LLMResponse(
            content="working",
            tool_calls=[ToolCallRequest(
                id="call_replay", name="read_file", arguments={"path": "large.txt"},
            )],
            usage=LLMUsage.reported(input_tokens=5, output_tokens=3),
        ),
        LLMResponse(content="done", tool_calls=[], usage=None),
    ])
    rf_result = await AgentRunner().run(make_run_spec(
        rf_provider,
        initial_messages=[{"role": "user", "content": "read large file"}],
        tools=rf_tools,
        model="test-model",
        max_iterations=2,
        workspace=ws2,
        session_key="test:replay",
        max_tool_result_chars=2048,
    ))
    assert rf_result.final_content == "done"
    request_tool = next(
        message for message in rf_provider.chat_stream_with_retry.await_args_list[1].kwargs["messages"]
        if message.get("role") == "tool"
    )
    assert "[tool output persisted]" not in request_tool["content"]
    assert request_tool["content"] == raw_result
    offload_dir = ws2 / ".nanobot" / "tool-results"
    assert not any(offload_dir.rglob("call_replay.txt")) if offload_dir.exists() else True

    rf_session = Session(key="test:replay")
    loop._save_turn(rf_session, rf_result.messages, skip=1)
    persisted_rf = next(message for message in rf_session.messages if message.get("role") == "tool")
    assert persisted_rf["content"] == raw_result

    rf_replay_provider = MagicMock()
    rf_replay_provider.chat_stream_with_retry = AsyncMock(
        return_value=LLMResponse(content="replayed", tool_calls=[], usage=None)
    )
    rf_replay_tools = MagicMock()
    rf_replay_tools.get_definitions.return_value = []
    rf_replay_result = await AgentRunner().run(make_run_spec(
        rf_replay_provider,
        initial_messages=[*rf_session.get_history(), {"role": "user", "content": "continue"}],
        tools=rf_replay_tools,
        model="test-model",
        max_iterations=1,
        workspace=ws2,
        session_key="test:replay",
        max_tool_result_chars=2048,
    ))
    rf_replay_tool = next(
        message for message in rf_replay_provider.chat_stream_with_retry.await_args.kwargs["messages"]
        if message.get("role") == "tool"
    )
    assert rf_replay_result.final_content == "replayed"
    assert rf_replay_tool["content"] == raw_result

    # 3. Runner keeps going when tool result persistence raises an error
    fail_provider = MagicMock()
    captured_fail_call: list[dict] = []
    fail_count = {"n": 0}

    async def fail_chat(*, messages, **kwargs):
        fail_count["n"] += 1
        if fail_count["n"] == 1:
            return LLMResponse(
                content="working",
                tool_calls=[ToolCallRequest(id="call_1", name="list_dir", arguments={"path": "."})],
                usage=LLMUsage.reported(input_tokens=5, output_tokens=3),
            )
        captured_fail_call[:] = messages
        return LLMResponse(content="done", tool_calls=[], usage=None)

    fail_provider.chat_stream_with_retry = fail_chat
    fail_tools = MagicMock()
    fail_tools.get_definitions.return_value = []
    fail_tools.execute = AsyncMock(return_value="tool result")

    with patch(
        "nanobot.agent.context_governance.maybe_persist_tool_result",
        side_effect=RuntimeError("disk full"),
    ):
        fail_result = await AgentRunner().run(make_run_spec(
            fail_provider,
            initial_messages=[{"role": "user", "content": "do task"}],
            tools=fail_tools,
            model="test-model",
            max_iterations=2,
            max_tool_result_chars=_MAX_TOOL_RESULT_CHARS,
        ))
    assert fail_result.final_content == "done"
    fail_tool_msg = next(msg for msg in captured_fail_call if msg.get("role") == "tool")
    assert fail_tool_msg["content"] == "tool result"


async def test_mixed_content_and_workspace_switch_reference_isolation(tmp_path):
    from nanobot.agent.context_governance import ContextGovernanceConfig, ContextGovernor
    from nanobot.agent.loop import AgentLoop
    from nanobot.agent.tools.filesystem import ReadFileTool
    from nanobot.agent.tools.registry import ToolRegistry
    from nanobot.security.workspace_access import (
        bind_workspace_scope,
        build_workspace_scope,
        reset_workspace_scope,
    )
    from nanobot.session.manager import Session
    from nanobot.utils.helpers import maybe_persist_tool_result

    # 1. Mixed text + image tool output survives model prep, save, and replay without mutating input
    mixed_dir = tmp_path / "mixed"
    mixed_dir.mkdir()
    tools = ToolRegistry()
    reader = ReadFileTool(workspace=mixed_dir, allowed_dir=mixed_dir)
    tools.register(reader)
    config = ContextGovernanceConfig(
        provider=MagicMock(), model="test", tools=tools, workspace=mixed_dir,
        session_key="mixed", max_tool_result_chars=2048,
    )
    raw = "start-" + "x" * 20_000 + "-end"
    image = {"type": "image_url", "image_url": {"url": "data:image/png;base64,aGVsbG8="}}
    messages = [
        {"role": "assistant", "content": "", "tool_calls": [{
            "id": "mixed", "type": "function",
            "function": {"name": "custom_image_tool", "arguments": "{}"},
        }]},
        {"role": "tool", "name": "custom_image_tool", "tool_call_id": "mixed",
         "content": [{"type": "text", "text": raw}, image]},
    ]
    governor = ContextGovernor()
    live = governor.prepare_messages_for_model(config, messages)
    reference = live[-1]["content"][0]["text"]
    assert len(reference) <= 2048
    assert live[-1]["content"][1] == image
    loop = AgentLoop.__new__(AgentLoop)
    session = Session(key="mixed")
    loop._save_turn(session, live, skip=0)
    replay = governor.prepare_messages_for_model(config, session.get_history())
    assert replay[-1]["content"][0]["text"] == reference
    assert "data:image" not in str(replay[-1]["content"])
    readback = await reader.execute(path=".nanobot/tool-results/mixed/mixed_text_0.txt")
    assert raw in readback
    assert messages[-1]["content"][0]["text"] == raw

<<<<<<< HEAD

async def test_existing_sanitized_bucket_reference_remains_readable(tmp_path):
    from nanobot.agent.context_governance import ContextGovernanceConfig, ContextGovernor
    from nanobot.agent.tools.filesystem import ReadFileTool
    from nanobot.agent.tools.registry import ToolRegistry

    path = tmp_path / ".nanobot/tool-results/test_runner/call_big.txt"
    path.parent.mkdir(parents=True)
    raw = "old output " * 1000
    path.write_text(raw, encoding="utf-8")
    reference = f"[truncated: {path}]"
    config = ContextGovernanceConfig(
        provider=MagicMock(), model="test", tools=ToolRegistry(), workspace=tmp_path,
        session_key="test:runner", max_tool_result_chars=64,
    )
    assert len(reference) > config.max_tool_result_chars
    assert ContextGovernor.normalize_tool_result(config, "call_big", "exec", reference) == reference
    assert list((tmp_path / ".nanobot/tool-results").iterdir()) == [path.parent]
    assert path.read_text(encoding="utf-8") == raw
    assert raw in await ReadFileTool(workspace=tmp_path).execute(path=str(path))


async def test_unverified_truncated_references_are_offloaded(tmp_path):
    from nanobot.agent.context_governance import ContextGovernanceConfig, ContextGovernor
    from nanobot.agent.tools.registry import ToolRegistry

    external_path = tmp_path / "outside.txt"
    external_path.write_text("not a saved tool result", encoding="utf-8")
    raw_results = [
        f"[truncated: {external_path}]",
        f"[truncated: {'x' * 128}]",
    ]
    config = ContextGovernanceConfig(
        provider=MagicMock(), model="test", tools=ToolRegistry(), workspace=tmp_path,
        session_key="test:runner", max_tool_result_chars=64,
    )

    for index, raw in enumerate(raw_results):
        assert len(raw) > config.max_tool_result_chars
        result = ContextGovernor.normalize_tool_result(config, f"call_{index}", "exec", raw)
        assert result != raw
        persisted_path = Path(result.removeprefix("[truncated: ").removesuffix("]"))
        assert persisted_path.parent.parent == (tmp_path / ".nanobot/tool-results").resolve()
        assert persisted_path.read_text(encoding="utf-8") == raw


async def test_tiny_budget_keeps_complete_readable_reference(tmp_path):
    from nanobot.agent.context_governance import ContextGovernanceConfig, ContextGovernor
    from nanobot.agent.tools.filesystem import ReadFileTool
    from nanobot.agent.tools.registry import ToolRegistry

    tools = ToolRegistry()
    reader = ReadFileTool(workspace=tmp_path, allowed_dir=tmp_path)
    tools.register(reader)
    session_key = "review-session-0123456789-0123456789"
    call_id = "call_012345678901234567890123456789"
    config = ContextGovernanceConfig(
        provider=MagicMock(), model="test", tools=tools, workspace=tmp_path,
        session_key=session_key, max_tool_result_chars=64,
    )
    raw = "y" * 20_000
    reference = ContextGovernor.normalize_tool_result(config, call_id, "exec", raw)
    assert reference.startswith("[truncated: ") and reference.endswith("]")
    path = reference.removeprefix("[truncated: ").removesuffix("]")
    assert raw in await reader.execute(path=path)
    assert ContextGovernor.normalize_tool_result(config, call_id, "exec", reference) == reference
    assert (tmp_path / path).read_text(encoding="utf-8") == raw


async def test_result_reference_survives_workspace_switch_without_bypassing_restriction(tmp_path):
    import re

    from nanobot.agent.tools.filesystem import ReadFileTool
    from nanobot.security.workspace_access import (
        bind_workspace_scope,
        build_workspace_scope,
        reset_workspace_scope,
    )
    from nanobot.utils.helpers import maybe_persist_tool_result

=======
    # 2. Result reference survives workspace switch without bypassing restricted mode
>>>>>>> 55265dcede0f97d79f2c68ad61aaa6164d4fe9b3
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    raw2 = "x" * 20_000
    reference2 = maybe_persist_tool_result(first, "session", "call", raw2, max_chars=2048)
    match = re.search(r"workspace path: (.+)", reference2)
    assert match is not None
    reader2 = ReadFileTool(workspace=first)
    for mode, expected in [("full", raw2), ("restricted", "Error")]:
        token = bind_workspace_scope(build_workspace_scope(second, mode))
        try:
            result = await reader2.execute(path=match[1], force=True)
            assert expected in result
        finally:
            reset_workspace_scope(token)
