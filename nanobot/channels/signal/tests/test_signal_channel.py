from __future__ import annotations

import asyncio
import base64
from contextlib import asynccontextmanager
from copy import deepcopy
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import unquote

import pytest

from nanobot.agent.tools.context import RequestContext, request_context
from nanobot.agent.tools.message import MessageTool
from nanobot.bus.delivery import DELIVERY_RUN_META, DeliveryRequest
from nanobot.bus.events import InboundMessage, OutboundMessage
from nanobot.bus.outbound_events import ProgressEvent, TurnFailureNotice
from nanobot.bus.queue import MessageBus
from nanobot.channels.outbox import DeliveryOutbox
from nanobot.channels.signal.runtime import (
    SignalChannel,
    SignalConfig,
    SignalDMConfig,
    SignalGroupConfig,
)
from nanobot.providers.base import GenerationSettings, LLMResponse


class _FakeResponse:
    def __init__(self, status_code: int = 200, body: dict | None = None) -> None:
        self.status_code = status_code
        self._body = body or {}

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self) -> dict:
        return self._body


class _FakeHTTPClient:
    """Minimal httpx.AsyncClient stand-in that records requests."""

    def __init__(self, *, default_response: dict | None = None) -> None:
        self.posts: list[dict] = []
        self.gets: list[str] = []
        self._response = _FakeResponse(body=default_response or {"result": {"timestamp": 123}})
        self.closed = False

    async def get(self, path: str) -> _FakeResponse:
        self.gets.append(path)
        return self._response

    async def post(self, path: str, *, json: dict) -> _FakeResponse:
        self.posts.append({"path": path, "json": json})
        return self._response

    async def aclose(self) -> None:
        self.closed = True


class _FakeSSEResponse:
    """Minimal stand-in for httpx Response under stream()."""

    def __init__(self, lines: list[str], status_code: int = 200) -> None:
        self.status_code = status_code
        self._lines = lines

    async def aiter_lines(self):
        for line in self._lines:
            yield line


def _fake_streaming_client(lines: list[str], *, status_code: int = 200) -> MagicMock:
    response = _FakeSSEResponse(lines, status_code=status_code)

    @asynccontextmanager
    async def _ctx(*_args, **_kwargs):
        yield response

    http = MagicMock()
    http.stream = lambda *a, **kw: _ctx(*a, **kw)
    return http


def _make_channel(
    *,
    phone_number: str = "+10000000000",
    dm_enabled: bool = True,
    dm_policy: str = "open",
    dm_allow_from: list[str] | None = None,
    group_enabled: bool = False,
    group_policy: str = "open",
    group_allow_from: list[str] | None = None,
    require_mention: bool = True,
    group_buffer_size: int = 20,
    attachments_dir: str | None = None,
) -> SignalChannel:
    config = SignalConfig(
        enabled=True,
        phone_number=phone_number,
        dm=SignalDMConfig(
            enabled=dm_enabled,
            policy=dm_policy,
            allow_from=dm_allow_from or [],
        ),
        group=SignalGroupConfig(
            enabled=group_enabled,
            policy=group_policy,
            allow_from=group_allow_from or [],
            require_mention=require_mention,
        ),
        group_message_buffer_size=group_buffer_size,
        attachments_dir=attachments_dir,
    )
    return SignalChannel(config, MessageBus())


def _make_channel_with_capture(**overrides) -> tuple[SignalChannel, list[dict]]:
    ch = _make_channel(**overrides)
    handled: list[dict] = []

    async def capture(**kwargs):
        handled.append(kwargs)

    async def noop_typing(chat_id):
        pass

    ch._publish_policy_checked_message = capture  # type: ignore[method-assign]
    ch._start_typing = noop_typing  # type: ignore[method-assign]
    return ch, handled


def _dm_envelope(
    *,
    source_number: str = "+19995550001",
    source_uuid: str | None = None,
    source_name: str | None = "Alice",
    message: str = "hello",
    attachments: list | None = None,
    reaction: dict | None = None,
    timestamp: int = 1000,
) -> dict:
    data_message: dict = {"message": message, "timestamp": timestamp}
    if attachments is not None:
        data_message["attachments"] = attachments
    if reaction is not None:
        data_message["reaction"] = reaction
    envelope: dict = {
        "sourceNumber": source_number,
        "sourceName": source_name,
        "dataMessage": data_message,
    }
    if source_uuid:
        envelope["sourceUuid"] = source_uuid
    return {"envelope": envelope}


def _group_envelope(
    *,
    source_number: str = "+19995550001",
    source_name: str = "Bob",
    group_id: str = "group123==",
    message: str = "hey group",
    mentions: list | None = None,
    timestamp: int = 2000,
    use_v2: bool = False,
) -> dict:
    group_obj = {"groupId": group_id}
    key = "groupV2" if use_v2 else "groupInfo"
    data_message: dict = {
        "message": message,
        "timestamp": timestamp,
        key: group_obj,
        "mentions": mentions or [],
    }
    return {
        "envelope": {
            "sourceNumber": source_number,
            "sourceName": source_name,
            "dataMessage": data_message,
        }
    }


def test_signal_id_normalization_and_sender_id_extraction() -> None:
    # _normalize_signal_id
    phone = SignalChannel._normalize_signal_id("+12345678901")
    assert "+12345678901" in phone and "12345678901" in phone
    assert "+12345678901" in SignalChannel._normalize_signal_id("12345678901")
    assert "some-uuid" in SignalChannel._normalize_signal_id("SOME-UUID")
    assert SignalChannel._normalize_signal_id("") == []
    assert "+1234" in SignalChannel._normalize_signal_id("  +1234  ")

    # _collect_sender_id_parts
    parts = SignalChannel._collect_sender_id_parts({"sourceNumber": "+15551234567", "sourceUuid": "uuid-abc"})
    assert "+15551234567" in parts and "uuid-abc" in parts
    deduped = SignalChannel._collect_sender_id_parts({"sourceNumber": "+15551234567", "source": "+15551234567"})
    assert deduped.count("+15551234567") == 1
    assert SignalChannel._collect_sender_id_parts({"sourceNumber": 12345, "sourceUuid": None}) == []
    assert SignalChannel._collect_sender_id_parts({}) == []

    # _primary_sender_id
    assert SignalChannel._primary_sender_id(["+1234", "uuid-abc"]) == "+1234"
    assert SignalChannel._primary_sender_id(["1234567890", "uuid-abc"]) == "1234567890"
    assert SignalChannel._primary_sender_id(["uuid-abc", "other"]) == "uuid-abc"


def test_group_id_extraction_detection_and_recipient_params() -> None:
    # _extract_group_id
    assert SignalChannel._extract_group_id({"groupId": "abc=="}, None) == "abc=="
    assert SignalChannel._extract_group_id(None, {"id": "xyz=="}) == "xyz=="
    assert SignalChannel._extract_group_id({"groupId": "first"}, {"groupId": "second"}) == "first"
    assert SignalChannel._extract_group_id(None, None) is None
    assert SignalChannel._extract_group_id("bad", 123) is None

    # _is_group_chat_id
    assert SignalChannel._is_group_chat_id("abc==") is True
    assert SignalChannel._is_group_chat_id("a" * 41) is True
    assert SignalChannel._is_group_chat_id("+12345678901") is False
    assert SignalChannel._is_group_chat_id("550e8400-e29b-41d4-a716-446655440000") is False

    # _recipient_params
    ch = _make_channel()
    assert ch._recipient_params("abc==") == {"groupId": "abc=="}
    assert ch._recipient_params("+12345678901") == {"recipient": ["+12345678901"]}


def test_mention_helpers_and_account_id_aliases() -> None:
    # _mention_id_candidates, _mention_span, _leading_placeholder_span
    assert "+1234567890" in SignalChannel._mention_id_candidates({"number": "+1234567890"})
    assert "some-uuid" in SignalChannel._mention_id_candidates({"uuid": "some-uuid"})
    assert SignalChannel._mention_span({"start": 0, "length": 5}) == (0, 5)
    assert SignalChannel._mention_span({"start": -1, "length": 5}) is None
    assert SignalChannel._mention_span({"start": 0, "length": 0}) is None
    assert SignalChannel._mention_span({}) is None
    assert SignalChannel._leading_placeholder_span("\ufffc hello") == (0, 1)
    assert SignalChannel._leading_placeholder_span("hello \ufffc") is None
    assert SignalChannel._leading_placeholder_span("") is None
    assert SignalChannel._leading_placeholder_span("hello") is None

    # Account ID aliases
    ch = _make_channel(phone_number="+10000000000")
    assert ch._id_matches_account("+10000000000")
    assert ch._id_matches_account("10000000000")
    ch._remember_account_id_alias("some-uuid-abc")
    assert ch._id_matches_account("some-uuid-abc")
    assert not ch._id_matches_account("+19999999999")
    assert not ch._id_matches_account(None)


def test_group_mention_detection_and_stripping() -> None:
    # _should_respond_in_group
    ch_no_req = _make_channel(phone_number="+10000000000", group_enabled=True, require_mention=False)
    assert ch_no_req._should_respond_in_group("anything", []) is True

    ch = _make_channel(phone_number="+10000000000", group_enabled=True, require_mention=True)
    assert ch._should_respond_in_group("hello", []) is False
    assert ch._should_respond_in_group("\ufffc hello", [{"number": "+10000000000", "start": 0, "length": 12}]) is True
    ch._remember_account_id_alias("bot-uuid-123")
    assert ch._should_respond_in_group("\ufffc hello", [{"uuid": "bot-uuid-123", "start": 0, "length": 8}]) is True
    assert ch._should_respond_in_group("\ufffc hello", [{"start": 0, "length": 1}]) is True
    assert ch._should_respond_in_group("hello \ufffc", [{"start": 5, "length": 1}]) is False
    assert ch._should_respond_in_group("\ufffc hello", []) is True
    assert ch._should_respond_in_group("hey +10000000000 help", []) is True

    # _strip_bot_mention
    assert ch._strip_bot_mention("\ufffc hello", [{"number": "+10000000000", "start": 0, "length": 1}]) == "hello"
    assert ch._strip_bot_mention("\ufffc hello", [{"start": 0, "length": 1}]) == "hello"
    assert ch._strip_bot_mention("\ufffc hello", []) == "hello"
    assert "\ufffc" in ch._strip_bot_mention("hello \ufffc world", [{"number": "+19999999999", "start": 6, "length": 1}])
    assert ch._strip_bot_mention("", []) == ""


def test_group_buffer_context_size_validation_and_truncation() -> None:
    ch = _make_channel(group_buffer_size=5)
    assert ch._get_group_buffer_context("unknown") == ""

    ch._add_to_group_buffer("g1", "Alice", "+1111", "first msg", 1000)
    assert ch._get_group_buffer_context("g1") == ""
    ch._add_to_group_buffer("g1", "Bob", "+2222", "second msg", 2000)
    ctx = ch._get_group_buffer_context("g1")
    assert "first msg" in ctx and "second msg" not in ctx

    ch_small = _make_channel(group_buffer_size=3)
    for i in range(10):
        ch_small._add_to_group_buffer("g1", "Alice", "+1111", f"msg{i}", i)
    assert len(ch_small._group_buffers["g1"]) == 3

    for bad_size in (0, -1):
        with pytest.raises(ValueError, match="group_message_buffer_size"):
            _make_channel(group_buffer_size=bad_size)

    ch_trunc = _make_channel(group_buffer_size=5)
    ch_trunc._add_to_group_buffer("g1", "Alice", "+1111", "x" * 500, 1000)
    ch_trunc._add_to_group_buffer("g1", "Bob", "+2222", "short", 2000)
    assert len(ch_trunc._get_group_buffer_context("g1").split("Alice: ", 1)[1]) <= 200


def test_allowlist_config_defaults_and_attachments_dir(tmp_path: Path) -> None:
    # is_allowed matrix
    assert _make_channel(dm_enabled=True, dm_policy="allowlist").is_allowed("+19995550001") is False
    assert _make_channel(dm_enabled=False, group_enabled=False).is_allowed("+19995550001") is False
    for expected, sender_id, allowed_id in [
        (True, "+19995550001|some-uuid", "*"),
        (True, "+19995550001|1872ba20-uuid", "+19995550001"),
        (True, "+19995550001|1872ba20-uuid", "1872ba20-uuid"),
        (False, "+19995550001|1872ba20-uuid", "+12223334444"),
    ]:
        ch = _make_channel(dm_policy="allowlist", dm_allow_from=[allowed_id])
        assert ch.is_allowed(sender_id) is expected

    composite = "+19995550001|1872ba20-uuid"
    assert _make_channel(dm_policy="allowlist", dm_allow_from=[composite]).is_allowed(composite) is True

    ch_grp = _make_channel(group_enabled=True, group_policy="allowlist", group_allow_from=["group-id-base64=="])
    assert "group-id-base64==" in ch_grp.config.allow_from

    # Config defaults and allow_from aggregation
    default_cfg = SignalConfig(phone_number="+10000000000")
    assert default_cfg.dm.enabled is True
    assert default_cfg.dm.policy == "allowlist"
    assert default_cfg.dm.allow_from == []
    assert default_cfg.group.enabled is False

    agg_cfg = SignalConfig(
        enabled=True,
        phone_number="+10000000000",
        dm=SignalDMConfig(enabled=True, policy="allowlist", allow_from=["+1111", "+2222"]),
        group=SignalGroupConfig(enabled=True, policy="allowlist", allow_from=["+3333", "+1111"]),
    )
    assert set(agg_cfg.allow_from) >= {"+1111", "+2222", "+3333"}
    assert agg_cfg.allow_from.count("+1111") == 1

    wildcard_cfg = SignalConfig(
        enabled=True,
        phone_number="+10000000000",
        dm=SignalDMConfig(enabled=True, policy="open", allow_from=["*"]),
        group=SignalGroupConfig(enabled=True, policy="open", allow_from=[]),
    )
    assert "*" in wildcard_cfg.allow_from

    # Attachments directory resolution
    assert _make_channel()._signal_attachments_dir() == Path.home() / ".local/share/signal-cli/attachments"
    assert _make_channel(attachments_dir=str(tmp_path / "custom"))._signal_attachments_dir() == tmp_path / "custom"
    assert _make_channel(attachments_dir="~/signal-attachments")._signal_attachments_dir() == Path.home() / "signal-attachments"


@pytest.mark.asyncio
async def test_end_to_end_dm_and_group_bus_routing() -> None:
    async def noop_typing(chat_id):
        pass

    # 1. Open DM policy publishes to bus
    ch1 = _make_channel(dm_enabled=True, dm_policy="open")
    ch1._start_typing = noop_typing  # type: ignore[method-assign]
    pub1: list[InboundMessage] = []
    ch1.bus.publish_inbound = AsyncMock(side_effect=pub1.append)  # type: ignore[method-assign]
    await ch1._handle_receive_notification(_dm_envelope(source_number="+19995550001", message="hello"))
    assert len(pub1) == 1 and pub1[0].content == "hello" and pub1[0].sender_id == "+19995550001"

    # 2. Denied allowlist DM triggers pairing (both alone and with group_policy="open")
    for group_open in (False, True):
        ch2 = _make_channel(
            dm_enabled=True, dm_policy="allowlist", dm_allow_from=[],
            group_enabled=group_open, group_policy="open",
        )
        ch2._http = _FakeHTTPClient()  # type: ignore[assignment]
        ch2._start_typing = noop_typing  # type: ignore[method-assign]
        pub2: list[InboundMessage] = []
        ch2.bus.publish_inbound = AsyncMock(side_effect=pub2.append)  # type: ignore[method-assign]
        await ch2._handle_receive_notification(_dm_envelope(source_number="+19995550002", message="hello"))
        assert pub2 == []
        assert len(ch2._http.posts) == 1  # type: ignore[attr-defined]
        sent_text = ch2._http.posts[0]["json"]["params"]["message"]  # type: ignore[attr-defined]
        assert "pairing" in sent_text.lower() or "pair" in sent_text.lower()

    # 3. Open group policy publishes to bus
    ch3 = _make_channel(group_enabled=True, group_policy="open", require_mention=False)
    ch3._start_typing = noop_typing  # type: ignore[method-assign]
    pub3: list[InboundMessage] = []
    ch3.bus.publish_inbound = AsyncMock(side_effect=pub3.append)  # type: ignore[method-assign]
    await ch3._handle_receive_notification(_group_envelope(group_id="grp==", message="hello group"))
    assert len(pub3) == 1 and "hello group" in pub3[0].content


class TestCheckInboundPolicy:
    def _call(
        self,
        ch: SignalChannel,
        *,
        sender_id: str = "+19995550001",
        sender_number: str = "+19995550001",
        group_id: str | None = None,
        is_group_message: bool = False,
        message_text: str = "hi",
        mentions: list | None = None,
        sender_name: str | None = "Alice",
        timestamp: int | None = 1000,
    ) -> tuple[bool, str]:
        return ch._check_inbound_policy(
            sender_id=sender_id, sender_number=sender_number, group_id=group_id,
            is_group_message=is_group_message, message_text=message_text,
            mentions=mentions or [], sender_name=sender_name, timestamp=timestamp,
        )

    def test_dm_open_allows(self):
        ch = _make_channel(dm_enabled=True, dm_policy="open")
        allowed, chat_id = self._call(ch)
        assert allowed is True
        assert chat_id == "+19995550001"

    def test_dm_disabled_blocks(self):
        ch = _make_channel(dm_enabled=False)
        allowed, _ = self._call(ch)
        assert allowed is False

    def test_dm_allowlist_blocks_unknown_sender(self):
        ch = _make_channel(dm_policy="allowlist", dm_allow_from=["+12223334444"])
        allowed, _ = self._call(ch, sender_id="+19995550001")
        assert allowed is False

    def test_dm_allowlist_allows_known_sender(self):
        ch = _make_channel(dm_policy="allowlist", dm_allow_from=["+19995550001"])
        allowed, _ = self._call(ch, sender_id="+19995550001")
        assert allowed is True

    def test_group_disabled_blocks(self):
        ch = _make_channel(group_enabled=False)
        allowed, _ = self._call(ch, is_group_message=True, group_id="g1")
        assert allowed is False

    def test_group_open_with_mention_allows(self):
        ch = _make_channel(
            group_enabled=True,
            group_policy="open",
            phone_number="+10000000000",
            require_mention=True,
        )
        allowed, chat_id = self._call(
            ch,
            is_group_message=True,
            group_id="g1",
            message_text="hello @bot",
            mentions=[{"number": "+10000000000", "start": 6, "length": 4}],
        )
        assert allowed is True
        assert chat_id == "g1"

    def test_group_open_without_mention_blocks(self):
        ch = _make_channel(group_enabled=True, group_policy="open", require_mention=True)
        allowed, _ = self._call(ch, is_group_message=True, group_id="g1", message_text="plain talk")
        assert allowed is False

    def test_group_command_bypasses_mention_requirement(self):
        ch = _make_channel(group_enabled=True, group_policy="open", require_mention=True)
        allowed, _ = self._call(ch, is_group_message=True, group_id="g1", message_text="/help")
        assert allowed is True

    def test_allowed_group_appends_to_buffer(self):
        ch = _make_channel(group_enabled=True, group_policy="open", require_mention=False)
        self._call(ch, is_group_message=True, group_id="g1", message_text="first")
        self._call(ch, is_group_message=True, group_id="g1", message_text="second")
        assert len(ch._group_buffers["g1"]) == 2

    def test_blocked_group_does_not_append_to_buffer(self):
        ch = _make_channel(group_enabled=False)
        self._call(ch, is_group_message=True, group_id="g1", message_text="hi")
        assert "g1" not in ch._group_buffers


class TestAttachmentsDir:
    def test_default_attachments_dir(self):
        ch = _make_channel()
        expected = Path.home() / ".local/share/signal-cli/attachments"
        assert ch._signal_attachments_dir() == expected

    def test_configured_attachments_dir(self, tmp_path):
        ch = _make_channel(attachments_dir=str(tmp_path / "custom"))
        assert ch._signal_attachments_dir() == tmp_path / "custom"

    def test_attachments_dir_expands_user(self):
        ch = _make_channel(attachments_dir="~/signal-attachments")
        assert ch._signal_attachments_dir() == Path.home() / "signal-attachments"


class TestAssembleInboundContent:
    @pytest.mark.asyncio
    async def test_transcribes_audio_attachment(self, tmp_path, monkeypatch):
        attachments_dir = tmp_path / "attachments"
        attachments_dir.mkdir()
        (attachments_dir / "audio-id").write_bytes(b"audio")
        media_dir = tmp_path / "media"
        media_dir.mkdir()
        monkeypatch.setattr(
            "nanobot.channels.signal.runtime.get_media_dir",
            lambda _channel: media_dir,
        )
        ch = _make_channel(attachments_dir=str(attachments_dir))
        transcribed_paths = []

        async def transcribe_audio(path):
            transcribed_paths.append(path)
            return "Turn left at the next street."

        monkeypatch.setattr(ch, "transcribe_audio", transcribe_audio)

        content, media_paths = await ch._assemble_inbound_content(
            sender_name=None,
            sender_number="+19995550001",
            message_text="",
            attachments=[
                {
                    "id": "audio-id",
                    "contentType": "audio/aac",
                    "filename": "voice-note.aac",
                }
            ],
            mentions=[],
            is_group_message=False,
            chat_id="+19995550001",
        )

        assert content == "[transcription: Turn left at the next street.]"
        assert media_paths == [str(media_dir / "signal_voice-note.aac")]
        assert transcribed_paths == [media_dir / "signal_voice-note.aac"]

    @pytest.mark.asyncio
    async def test_falls_back_to_audio_attachment_when_transcription_is_empty(
        self, tmp_path, monkeypatch
    ):
        attachments_dir = tmp_path / "attachments"
        attachments_dir.mkdir()
        (attachments_dir / "audio-id").write_bytes(b"audio")
        media_dir = tmp_path / "media"
        media_dir.mkdir()
        monkeypatch.setattr(
            "nanobot.channels.signal.runtime.get_media_dir",
            lambda _channel: media_dir,
        )
        ch = _make_channel(attachments_dir=str(attachments_dir))

        async def transcribe_audio(_path):
            return ""

        monkeypatch.setattr(ch, "transcribe_audio", transcribe_audio)

        content, media_paths = await ch._assemble_inbound_content(
            sender_name=None,
            sender_number="+19995550001",
            message_text="",
            attachments=[
                {
                    "id": "audio-id",
                    "contentType": "audio/aac",
                    "filename": "voice-note.aac",
                }
            ],
            mentions=[],
            is_group_message=False,
            chat_id="+19995550001",
        )

        assert content == f"[audio: {media_dir / 'signal_voice-note.aac'}]"
        assert media_paths == [str(media_dir / "signal_voice-note.aac")]

    @pytest.mark.asyncio
    async def test_keeps_non_audio_attachment_unchanged(self, tmp_path, monkeypatch):
        attachments_dir = tmp_path / "attachments"
        attachments_dir.mkdir()
        (attachments_dir / "image-id").write_bytes(b"image")
        media_dir = tmp_path / "media"
        media_dir.mkdir()
        monkeypatch.setattr(
            "nanobot.channels.signal.runtime.get_media_dir",
            lambda _channel: media_dir,
        )
        ch = _make_channel(attachments_dir=str(attachments_dir))
        transcription_calls = []

        async def transcribe_audio(path):
            transcription_calls.append(path)
            return "unexpected"

        monkeypatch.setattr(ch, "transcribe_audio", transcribe_audio)

        content, media_paths = await ch._assemble_inbound_content(
            sender_name=None,
            sender_number="+19995550001",
            message_text="",
            attachments=[
                {
                    "id": "image-id",
                    "contentType": "image/jpeg",
                    "filename": "photo.jpg",
                }
            ],
            mentions=[],
            is_group_message=False,
            chat_id="+19995550001",
        )

        assert content == f"[image: {media_dir / 'signal_photo.jpg'}]"
        assert media_paths == [str(media_dir / "signal_photo.jpg")]
        assert transcription_calls == []


class TestHandleDataMessageDM:
    def _make_dm_channel(self, policy="open", allow_from=None) -> tuple[SignalChannel, list]:
        return _make_channel_with_capture(
            dm_enabled=True, dm_policy=policy, dm_allow_from=allow_from or []
        )

    @pytest.mark.asyncio
    async def test_dm_open_policy_accepted(self):
        ch, handled = self._make_dm_channel(policy="open")
        params = _dm_envelope(source_number="+19995550001", message="hi")
        await ch._handle_receive_notification(params)
        assert len(handled) == 1
        assert handled[0]["chat_id"] == "+19995550001"
        assert handled[0]["content"] == "hi"

    @pytest.mark.asyncio
    async def test_dm_allowlist_accepted(self):
        ch, handled = self._make_dm_channel(policy="allowlist", allow_from=["+19995550001"])
        params = _dm_envelope(source_number="+19995550001")
        await ch._handle_receive_notification(params)
        assert len(handled) == 1

    @pytest.mark.asyncio
    async def test_dm_allowlist_wildcard_preserves_content(self):
        ch, handled = self._make_dm_channel(policy="allowlist", allow_from=["*"])
        params = _dm_envelope(source_number="+19995550001", message="wildcard DM")
        await ch._handle_receive_notification(params)
        assert len(handled) == 1
        assert handled[0]["content"] == "wildcard DM"

    @pytest.mark.asyncio
    async def test_dm_allowlist_rejected_triggers_pairing(self):
        ch, handled = self._make_dm_channel(policy="allowlist", allow_from=["+10000000001"])
        ch._http = _FakeHTTPClient()  # type: ignore[attr-defined]
        params = _dm_envelope(source_number="+19995550002")
        await ch._handle_receive_notification(params)
        assert handled == []
        assert len(ch._http.posts) == 1  # type: ignore[attr-defined]
        sent_text = ch._http.posts[0]["json"]["params"]["message"]  # type: ignore[attr-defined]
        assert "pairing" in sent_text.lower() or "pair" in sent_text.lower()

    @pytest.mark.asyncio
    async def test_dm_paired_sender_allowed_without_allowlist_entry(self, monkeypatch):
        approved = {"+19995550002"}
        monkeypatch.setattr(
            "nanobot.channels.signal.runtime.is_approved",
            lambda channel, sender_id: sender_id in approved,
        )
        ch = _make_channel(dm_enabled=True, dm_policy="allowlist", dm_allow_from=[])
        assert ch.is_allowed("+19995550002") is True
        assert ch.is_allowed("19995550002") is True
        assert ch.is_allowed("+19995559999") is False

    @pytest.mark.asyncio
    async def test_dm_allowlist_matches_without_plus_prefix(self):
        ch, handled = self._make_dm_channel(policy="allowlist", allow_from=["19995550001"])
        params = _dm_envelope(source_number="+19995550001")
        await ch._handle_receive_notification(params)
        assert len(handled) == 1

    @pytest.mark.asyncio
    async def test_dm_allowlist_matches_with_plus_prefix(self):
        ch, handled = self._make_dm_channel(policy="allowlist", allow_from=["+19995550001"])
        params = _dm_envelope(source_number="+19995550001", source_uuid=None)
        params["envelope"]["sourceNumber"] = "19995550001"
        await ch._handle_receive_notification(params)
        assert len(handled) == 1

    @pytest.mark.asyncio
    async def test_dm_allowlist_matches_uuid_case_insensitive(self):
        uuid = "ABCDEF12-3456-7890-ABCD-EF1234567890"
        ch, handled = self._make_dm_channel(policy="allowlist", allow_from=[uuid.lower()])
        params = _dm_envelope(source_number="+19995550001", source_uuid=uuid)
        await ch._handle_receive_notification(params)
        assert len(handled) == 1

    @pytest.mark.asyncio
    async def test_dm_allowlist_matches_pipe_joined_composite_entry(self):
        """Allowlist entries written as ``phone|uuid`` composites still work.

        Some configs pre-date the per-part splitting and store the full
        sender_id composite as a single allow_from entry. Keep matching it.
        """
        composite = "+19995550001|1872ba20-f52a-4bad-b434-bf7f808c8b22"
        ch, handled = self._make_dm_channel(policy="allowlist", allow_from=[composite])
        params = _dm_envelope(
            source_number="+19995550001",
            source_uuid="1872ba20-f52a-4bad-b434-bf7f808c8b22",
        )
        await ch._handle_receive_notification(params)
        assert len(handled) == 1

    @pytest.mark.asyncio
    async def test_dm_disabled_rejected(self):
        ch = _make_channel(dm_enabled=False)
        handled: list[dict] = []

        async def capture(**kwargs):
            handled.append(kwargs)

        ch._publish_policy_checked_message = capture  # type: ignore[method-assign]

        async def noop_typing(chat_id):
            pass

        ch._start_typing = noop_typing  # type: ignore[method-assign]
        params = _dm_envelope(source_number="+19995550001")
        await ch._handle_receive_notification(params)
        assert handled == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("remove", [False, True])
    @pytest.mark.parametrize("author_field", ["targetAuthorNumber", "targetAuthorUuid", "targetAuthor"])
    async def test_reaction_forwarded_for_evaluation(self, remove, author_field):
        ch, handled = self._make_dm_channel()
        ch._start_typing = AsyncMock()
        author = "+10000000000" if author_field != "targetAuthorUuid" else "bot-uuid"
        params = _dm_envelope(
            message="",
            reaction={
                "emoji": "👍",
                author_field: author,
                "targetSentTimestamp": 999,
                "isRemove": remove,
            },
        )
        await ch._handle_receive_notification(params)
        assert len(handled) == 1
        msg = handled[0]
        assert "Signal reaction feedback" in msg["content"]
        assert "finish with empty content" in msg["content"]
        assert msg["chat_id"] == "+19995550001"
        assert msg["metadata"]["reaction"] == {
            "emoji": "👍",
            "target_author": author,
            "target_timestamp": 999,
            "remove": remove,
        }
        assert msg["media"] == []
        ch._start_typing.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "overrides",
        [
            {"dm_enabled": False},
            {"dm_policy": "allowlist", "dm_allow_from": ["+18885550001"]},
            {"dm_policy": "allowlist"},
        ],
    )
    async def test_reactions_respect_dm_policy(self, overrides):
        ch, handled = _make_channel_with_capture(**overrides)
        ch._http = _FakeHTTPClient()
        await ch._handle_receive_notification(
            _dm_envelope(
                message="",
                reaction={
                    "emoji": "👍",
                    "targetAuthorNumber": "+10000000000",
                    "targetSentTimestamp": 999,
                },
            )
        )
        assert handled == []
        assert ch._http.posts == []
        assert ch.bus.outbound.empty()

    @pytest.mark.asyncio
    async def test_malformed_reaction_ignored(self):
        ch, handled = self._make_dm_channel()
        ch._start_typing = AsyncMock()
        ch.logger = MagicMock()
        await ch._handle_receive_notification(
            _dm_envelope(message="", reaction={"emoji": "👍", "targetSentTimestamp": True})
        )
        assert handled == []
        ch._start_typing.assert_not_awaited()
        ch.logger.opt.return_value.error.assert_called_once()

    @pytest.mark.asyncio
    async def test_empty_message_ignored(self):
        ch, handled = self._make_dm_channel()
        params = _dm_envelope(message="")
        await ch._handle_receive_notification(params)
        assert handled == []

    @pytest.mark.asyncio
    async def test_receipt_message_ignored(self):
        ch, handled = self._make_dm_channel()
        notification = {
            "envelope": {
                "sourceNumber": "+19995550001",
                "receiptMessage": {"when": 1234},
            }
        }
        await ch._handle_receive_notification(notification)
        assert handled == []

    @pytest.mark.asyncio
    async def test_typing_indicator_ignored(self):
        ch, handled = self._make_dm_channel()
        notification = {
            "envelope": {
                "sourceNumber": "+19995550001",
                "typingMessage": {"action": "STARTED"},
            }
        }
        await ch._handle_receive_notification(notification)
        assert handled == []

    @pytest.mark.asyncio
    async def test_missing_envelope_ignored(self):
        ch, handled = self._make_dm_channel()
        await ch._handle_receive_notification({})
        assert handled == []

    @pytest.mark.asyncio
    async def test_metadata_passed_to_handle(self):
        ch, handled = self._make_dm_channel()
        params = _dm_envelope(source_number="+19995550001", source_name="Alice", timestamp=9999)
        await ch._handle_receive_notification(params)
        meta = handled[0]["metadata"]
        assert meta["sender_name"] == "Alice"
        assert meta["timestamp"] == 9999
        assert meta["is_group"] is False

    @pytest.mark.asyncio
    async def test_sender_id_with_uuid_variant(self):
        ch, handled = self._make_dm_channel()
        params = _dm_envelope(source_number="+19995550001", source_uuid="uuid-abc")
        await ch._handle_receive_notification(params)
        assert len(handled) == 1
        assert "+19995550001" in handled[0]["sender_id"]
        assert "uuid-abc" in handled[0]["sender_id"]

    @pytest.mark.asyncio
    async def test_stop_typing_called_on_handle_error(self):
        ch = _make_channel(dm_enabled=True, dm_policy="open")
        typing_stopped: list[str] = []

        async def fail_handle(**kwargs):
            raise RuntimeError("boom")

        async def noop_typing(chat_id):
            pass

        async def record_stop(chat_id, **kwargs):
            typing_stopped.append(chat_id)

        ch._publish_policy_checked_message = fail_handle  # type: ignore[method-assign]
        ch._start_typing = noop_typing  # type: ignore[method-assign]
        ch._stop_typing = record_stop  # type: ignore[method-assign]

        params = _dm_envelope(source_number="+19995550001")
        await ch._handle_receive_notification(params)

        assert "+19995550001" in typing_stopped


class TestHandleDataMessageGroup:
    def _make_group_channel(
        self,
        policy="open",
        allow_from=None,
        require_mention=True,
    ) -> tuple[SignalChannel, list]:
        return _make_channel_with_capture(
            group_enabled=True,
            group_policy=policy,
            group_allow_from=allow_from or [],
            require_mention=require_mention,
        )

    @pytest.mark.asyncio
    async def test_group_disabled_rejected(self):
        ch = _make_channel(group_enabled=False)
        handled: list[dict] = []
        ch._publish_policy_checked_message = lambda **kw: handled.append(kw)  # type: ignore[method-assign]
        params = _group_envelope(group_id="grp==", message="hi")
        await ch._handle_receive_notification(params)
        assert handled == []

    @pytest.mark.asyncio
    async def test_group_open_policy_no_mention_blocked_when_required(self):
        ch, handled = self._make_group_channel(require_mention=True)
        params = _group_envelope(group_id="grp==", message="hey everyone")
        await ch._handle_receive_notification(params)
        assert handled == []

    @pytest.mark.asyncio
    async def test_group_open_policy_no_mention_required(self):
        ch, handled = self._make_group_channel(require_mention=False)
        params = _group_envelope(group_id="grp==", message="hey everyone")
        await ch._handle_receive_notification(params)
        assert len(handled) == 1
        assert handled[0]["chat_id"] == "grp=="

    @pytest.mark.asyncio
    async def test_group_allowlist_accepted(self):
        ch, handled = self._make_group_channel(
            policy="allowlist", allow_from=["grp=="], require_mention=False
        )
        params = _group_envelope(group_id="grp==", message="hi")
        await ch._handle_receive_notification(params)
        assert len(handled) == 1

    @pytest.mark.asyncio
    async def test_group_allowlist_wildcard_preserves_content(self):
        ch, handled = self._make_group_channel(
            policy="allowlist", allow_from=["*"], require_mention=False
        )
        params = _group_envelope(group_id="grp==", source_name="Alice", message="wildcard group")
        await ch._handle_receive_notification(params)
        assert len(handled) == 1
        assert "[Alice]: wildcard group" in handled[0]["content"]

    @pytest.mark.asyncio
    async def test_group_allowlist_rejected(self):
        ch, handled = self._make_group_channel(policy="allowlist", allow_from=["other=="])
        params = _group_envelope(group_id="grp==", message="hi")
        await ch._handle_receive_notification(params)
        assert handled == []

    @pytest.mark.asyncio
    async def test_group_mention_triggers_response(self):
        ch, handled = self._make_group_channel(require_mention=True)
        ch._remember_account_id_alias("+10000000000")
        mentions = [{"number": "+10000000000", "start": 0, "length": 1}]
        params = _group_envelope(group_id="grp==", message="￼ hello", mentions=mentions)
        await ch._handle_receive_notification(params)
        assert len(handled) == 1

    @pytest.mark.asyncio
    async def test_group_v2_id_extracted(self):
        ch, handled = self._make_group_channel(require_mention=False)
        params = _group_envelope(group_id="grpV2==", message="hi", use_v2=True)
        await ch._handle_receive_notification(params)
        assert len(handled) == 1
        assert handled[0]["chat_id"] == "grpV2=="

    @pytest.mark.asyncio
    async def test_group_message_includes_sender_prefix(self):
        ch, handled = self._make_group_channel(require_mention=False)
        params = _group_envelope(group_id="grp==", source_name="Bob", message="hello")
        await ch._handle_receive_notification(params)
        assert "[Bob]:" in handled[0]["content"]

    @pytest.mark.asyncio
    async def test_group_message_context_prepended(self):
        ch, handled = self._make_group_channel(require_mention=False)
        params1 = _group_envelope(group_id="grp==", source_name="Alice", message="msg1")
        await ch._handle_receive_notification(params1)
        params2 = _group_envelope(group_id="grp==", source_name="Bob", message="msg2")
        await ch._handle_receive_notification(params2)
        assert "[Recent group messages for context:]" in handled[1]["content"]
        assert "msg1" in handled[1]["content"]

    @pytest.mark.asyncio
    async def test_group_metadata_marks_is_group(self):
        ch, handled = self._make_group_channel(require_mention=False)
        params = _group_envelope(group_id="grp==", message="hi")
        await ch._handle_receive_notification(params)
        assert handled[0]["metadata"]["is_group"] is True
        assert handled[0]["metadata"]["group_id"] == "grp=="

    @pytest.mark.asyncio
    async def test_bot_account_alias_learned_from_incoming(self):
        ch, handled = self._make_group_channel(require_mention=False)
        params = _dm_envelope(source_number="+10000000000", source_uuid="new-bot-uuid")
        ch._publish_policy_checked_message = lambda **kw: handled.append(kw)  # type: ignore[method-assign]
        ch._start_typing = lambda chat_id: None  # type: ignore[method-assign]
        await ch._handle_receive_notification(params)
        assert ch._id_matches_account("new-bot-uuid")


@pytest.mark.asyncio
@pytest.mark.parametrize("group", [False, True])
async def test_native_quoted_reply_through_message_tool(group):
    ch = _make_channel(group_enabled=group, require_mention=False)
    client = _FakeHTTPClient()
    ch._http = client  # type: ignore[assignment]
    ch._start_typing = AsyncMock()  # type: ignore[method-assign]
    params = _group_envelope(message="Original") if group else _dm_envelope(message="Original")
    params["envelope"]["dataMessage"]["quote"] = {
        "id": 42, "author": "+10000000000", "text": "Earlier message",
    }
    await ch._handle_receive_notification(params)
    inbound = ch.bus.inbound.get_nowait()
    assert "Earlier message" in inbound.content
    assert "Original" in inbound.content
    tool = MessageTool(send_callback=ch.bus.publish_outbound)
    assert "quote" in tool.parameters["properties"]
    with request_context(RequestContext(
        channel=inbound.channel, chat_id=inbound.chat_id, metadata=inbound.metadata,
    )):
        result = await tool.execute(content="My reply", quote={})
    assert not result.startswith("Error:")
    await ch.send(ch.bus.outbound.get_nowait())
    rpc = client.posts[0]["json"]
    assert rpc["method"] == "send"
    assert rpc["params"] == {
        "message": "My reply",
        **({"groupId": "group123=="} if group else {"recipient": ["+19995550001"]}),
        "quoteTimestamp": 2000 if group else 1000,
        "quoteAuthor": "+19995550001",
        "quoteMessage": "Original",
    }


@pytest.mark.asyncio
async def test_incoming_quote_does_not_automatically_requote_original():
    ch = _make_channel()
    client = _FakeHTTPClient()
    ch._http = client  # type: ignore[assignment]
    await ch.send(OutboundMessage(
        channel="signal", chat_id="+19995550001", content="Plain reply",
        metadata={"quote": {"id": 42, "author": "+10000000000", "text": "Earlier"}},
    ))
    assert client.posts[0]["json"]["params"] == {
        "recipient": ["+19995550001"], "message": "Plain reply",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("content", ["", "A long reply with several chunks"])
async def test_native_quote_and_media_only_attached_to_first_chunk(tmp_path, content):
    ch = _make_channel()
    client = _FakeHTTPClient()
    ch._http = client  # type: ignore[assignment]
    ch._MAX_MESSAGE_LEN = 10
    path = tmp_path / "note.txt"
    path.write_text("attachment")
    await ch.send(OutboundMessage(
        channel="signal", chat_id="+19995550001", content=content,
        media=[str(path)],
        metadata={"signal_quote": {
            "target_author": "author-uuid", "target_timestamp": 42, "text": "Earlier",
        }},
    ))
    assert len(client.posts) > 1 if content else len(client.posts) == 1
    first = client.posts[0]["json"]["params"]
    assert first["quoteTimestamp"] == 42
    assert first["quoteAuthor"] == "author-uuid"
    assert first["quoteMessage"] == "Earlier"
    assert len(first["attachments"]) == 1
    for post in client.posts[1:]:
        assert not {"quoteTimestamp", "quoteAuthor", "quoteMessage", "attachments"} & (
            post["json"]["params"].keys()
        )


class TestLifecycle:
    @pytest.mark.asyncio
    async def test_start_returns_early_when_phone_missing(self):
        ch = _make_channel(phone_number="")
        await ch.start()
        assert ch._running is False
        assert ch._http is None
        assert ch._sse_task is None


class TestSSEReceiveLoop:
    @pytest.mark.asyncio
    async def test_dispatches_valid_envelope(self):
        ch = _make_channel()
        ch._running = True

        captured: list[dict] = []

        async def capture(params):
            captured.append(params)

        ch._handle_receive_notification = capture  # type: ignore[method-assign]
        ch._http = _fake_streaming_client(
            ['data: {"envelope":{"sourceNumber":"+19995550001"}}', ""]
        )

        with pytest.raises(ConnectionError):
            await ch._sse_receive_loop()
        assert captured == [{"envelope": {"sourceNumber": "+19995550001"}}]

    @pytest.mark.asyncio
    async def test_handles_invalid_json_frame(self):
        ch = _make_channel()
        ch._running = True

        captured: list[dict] = []

        async def capture(params):
            captured.append(params)

        ch._handle_receive_notification = capture  # type: ignore[method-assign]
        ch._http = _fake_streaming_client(
            [
                "data: this-is-not-json",
                "",
                'data: {"envelope":{"sourceNumber":"+1"}}',
                "",
            ]
        )

        with pytest.raises(ConnectionError):
            await ch._sse_receive_loop()
        assert captured == [{"envelope": {"sourceNumber": "+1"}}]

    @pytest.mark.asyncio
    async def test_non_200_status_raises(self):
        ch = _make_channel()
        ch._running = True
        ch._http = _fake_streaming_client([], status_code=503)
        with pytest.raises(ConnectionError, match="status 503"):
            await ch._sse_receive_loop()

    @pytest.mark.asyncio
    async def test_no_http_client_raises(self):
        ch = _make_channel()
        ch._http = None
        with pytest.raises(RuntimeError, match="HTTP client not initialized"):
            await ch._sse_receive_loop()


class TestCommandHandling:
    @pytest.mark.asyncio
    async def test_dm_command_forwarded_to_bus(self):
        ch, forwarded = _make_channel_with_capture(dm_enabled=True, dm_policy="open")
        params = _dm_envelope(source_number="+19995550001", message="/reset")
        await ch._handle_receive_notification(params)
        assert len(forwarded) == 1
        assert forwarded[0]["content"].strip() == "/reset"

    @pytest.mark.asyncio
    async def test_group_command_bypasses_mention_requirement(self):
        ch, forwarded = _make_channel_with_capture(
            group_enabled=True, group_policy="open", require_mention=True
        )
        params = _group_envelope(source_number="+19995550001", group_id="grp==", message="/reset")
        await ch._handle_receive_notification(params)
        assert len(forwarded) == 1
        assert "/reset" in forwarded[0]["content"]

    @pytest.mark.asyncio
    async def test_command_denied_for_disallowed_dm_sender(self):
        ch, forwarded = _make_channel_with_capture(dm_enabled=False)
        params = _dm_envelope(source_number="+19995550001", message="/reset")
        await ch._handle_receive_notification(params)
        assert forwarded == []


@pytest.mark.asyncio
async def test_signal_receive_to_message_tool_to_rpc():
    ch = _make_channel()
    ch._start_typing = AsyncMock()
    client = _FakeHTTPClient()
    ch._http = client
    await ch._handle_receive_notification(_dm_envelope(message="hello"))
    inbound = ch.bus.inbound.get_nowait()
    tool = MessageTool(send_callback=ch.bus.publish_outbound)
    with request_context(RequestContext(
        channel=inbound.channel,
        chat_id=inbound.chat_id,
        metadata=inbound.metadata,
    )):
        result = await tool.execute(content="", reaction={"emoji": "❤️"})
    assert not result.startswith("Error:")
    await ch.send(ch.bus.outbound.get_nowait())
    assert len(client.posts) == 1
    payload = client.posts[0]["json"]
    assert payload["method"] == "sendReaction"
    assert payload["params"] == {
        "recipient": ["+19995550001"],
        "emoji": "❤️",
        "targetAuthor": "+19995550001",
        "targetTimestamp": 1000,
        "remove": False,
    }


@pytest.mark.asyncio
async def test_scheduled_signal_reaction_survives_queue_restart(tmp_path):
    bus = MessageBus()
    outbox_path = tmp_path / "outbox.sqlite3"
    outbox = DeliveryOutbox(outbox_path)
    def prepare(msg):
        outbox.record(msg)
        return msg
    bus.prepare_outbound = prepare
    tool = MessageTool(send_callback=bus.publish_outbound)
    with request_context(RequestContext(
        channel="signal",
        chat_id="+19995550001",
        session_key="signal:+19995550001",
        metadata={DELIVERY_RUN_META: "scheduled-run"},
    )):
        result = await tool.execute(
            content="",
            reaction={
                "emoji": "👍",
                "target_author": "+19995550001",
                "target_timestamp": 999,
            },
        )
    assert result == "Reaction queued to signal:+19995550001"
    restored = DeliveryOutbox(outbox_path).ready()
    assert len(restored) == 1
    assert restored[0].delivery == DeliveryRequest(
        "scheduled-run", "signal:+19995550001", None,
    )
    ch = _make_channel()
    client = _FakeHTTPClient()
    ch._http = client
    await ch.send(restored[0])
    assert client.posts[0]["json"]["method"] == "sendReaction"
    assert client.posts[0]["json"]["params"]["targetTimestamp"] == 999


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "target_author", "delivered"),
    [
        ({}, "+10000000000", True),
        ({}, "+18885550001", False),
        ({"require_mention": False}, "+18885550001", True),
        ({"group_enabled": False}, "+10000000000", False),
        (
            {"group_policy": "allowlist", "group_allow_from": ["other-group=="]},
            "+10000000000",
            False,
        ),
    ],
)
@pytest.mark.parametrize("remove", [False, True])
async def test_group_reactions_follow_access_and_addressing_policy(
    overrides, target_author, delivered, remove,
):
    ch, handled = _make_channel_with_capture(
        **{"group_enabled": True, "require_mention": True, **overrides},
    )
    ch._start_typing = AsyncMock()
    params = _group_envelope(group_id="grp==", message="", use_v2=True)
    params["envelope"]["dataMessage"]["reaction"] = {
        "emoji": "👍",
        "targetAuthorNumber": target_author,
        "targetSentTimestamp": 999,
        "isRemove": remove,
    }
    await ch._handle_receive_notification(params)
    assert bool(handled) is delivered
    if delivered:
        assert handled[0]["chat_id"] == "grp=="
        assert handled[0]["metadata"]["reaction"]["remove"] is remove
    ch._start_typing.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("is_group", [False, True])
@pytest.mark.parametrize("feedback_kind", ["reaction", "reaction_removal", "emoji_message"])
@pytest.mark.parametrize("active", [False, True])
@pytest.mark.parametrize(
    ("emoji", "response", "finish_reason"),
    [
        ("👍", "", "stop"),
        ("❤️", "", "stop"),
        ("👎", "I will review that answer.", "stop"),
        ("👍", "Provider unavailable", "error"),
    ],
)
async def test_feedback_evaluated_in_independent_turn(
    tmp_path, is_group, feedback_kind, active, emoji, response, finish_reason,
):
    from agent.session_helpers import make_agent_loop

    ch = _make_channel(group_enabled=True, require_mention=False)
    ch._start_typing = AsyncMock()
    ch._http = _FakeHTTPClient()
    provider = MagicMock(aclose=AsyncMock())
    provider.get_default_model.return_value = "test-model"
    provider.generation = GenerationSettings(max_tokens=100)
    provider.can_resume_conversation_state.return_value = False
    provider.estimate_prompt_tokens.return_value = (100, "test")
    started, release = asyncio.Event(), asyncio.Event()
    requests = []

    async def chat(**kwargs):
        requests.append(deepcopy(kwargs["messages"]))
        started.set()
        await release.wait()
        if active and len(requests) == 1:
            return LLMResponse(content="normal answer")
        return LLMResponse(content=response, finish_reason=finish_reason)

    provider.chat_stream_with_retry = AsyncMock(side_effect=chat)
    loop = make_agent_loop(bus=ch.bus, provider=provider, workspace=tmp_path, model="test-model")
    loop.tools.get_definitions = MagicMock(return_value=[])
    normal = _group_envelope(message="hello") if is_group else _dm_envelope(message="hello")
    is_reaction = feedback_kind != "emoji_message"
    text = "" if is_reaction else emoji
    passive = _group_envelope(message=text) if is_group else _dm_envelope(message=text)
    if is_reaction:
        passive["envelope"]["dataMessage"]["reaction"] = {
            "emoji": emoji,
            "targetAuthorNumber": "+10000000000",
            "targetSentTimestamp": 999,
            "isRemove": feedback_kind == "reaction_removal",
        }
    chat_id = "group123==" if is_group else "+19995550001"
    try:
        if active:
            await ch._handle_receive_notification(normal)
            await loop._enqueue_session_message(ch.bus.inbound.get_nowait())
            await asyncio.wait_for(started.wait(), timeout=5)
        ch._start_typing.reset_mock()

        await ch._handle_receive_notification(passive)
        inbound = ch.bus.inbound.get_nowait()
        assert inbound.response_optional is True
        await loop._enqueue_session_message(inbound)

        ch._start_typing.assert_not_awaited()
        assert ch.bus.inbound.empty()
        assert ch.bus.outbound.empty()
        assert ch._http.posts == []
        if active:
            provider.chat_stream_with_retry.assert_awaited_once()
            assert loop._pending_queues[f"signal:{chat_id}"].qsize() == 1
        else:
            await asyncio.wait_for(started.wait(), timeout=5)

        release.set()
        await asyncio.wait_for(
            asyncio.gather(*loop._active_tasks[f"signal:{chat_id}"]), timeout=5,
        )
        assert provider.chat_stream_with_retry.await_count == 1 + int(active)
        feedback_input = requests[-1][-1]["content"]
        assert emoji in feedback_input
        assert "finish with empty content" in feedback_input
        if is_reaction:
            assert "Signal reaction feedback" in feedback_input
            assert f'"remove": {str(feedback_kind == "reaction_removal").lower()}' in feedback_input
        if active:
            assert "finish with empty content" not in str(requests[0])
            assert any(row.get("content") == "normal answer" for row in requests[-1])
        replies = []
        notices = []
        while not ch.bus.outbound.empty():
            outbound = ch.bus.outbound.get_nowait()
            if outbound.event is None:
                replies.append(outbound)
                await ch.send(outbound)
            elif isinstance(outbound.event, TurnFailureNotice):
                notices.append(outbound.event)
        failed = finish_reason == "error"
        expected = (["normal answer"] if active else []) + ([response] if response and not failed else [])
        assert [reply.content for reply in replies] == expected
        assert [notice.failure_kind for notice in notices] == (["model"] if failed else [])
        assert response not in str(ch._http.posts) or not failed
        assert [post["json"]["method"] for post in ch._http.posts] == ["send"] * len(expected)
        saved = await loop.sessions.state.read(f"signal:{chat_id}")
        assert len([message for message in saved.messages if message["role"] == "user"]) == 1 + int(active)
        assert any(emoji in str(message["content"]) for message in saved.messages)
    finally:
        release.set()
        await loop.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("text", "extra", "optional"),
    [
        ("👍", {}, True),
        (" 👍🏽 ❤️\n👨‍👩‍👧‍👦 ", {}, True),
        ("🇫🇷", {}, True),
        ("1️⃣", {}, True),
        ("🏴\U000e0067\U000e0062\U000e0065\U000e006e\U000e0067\U000e007f", {}, True),
        ("👍 oui", {}, False),
        ("123", {}, False),
        ("?!", {}, False),
        ("/stop 👍", {}, False),
        ("👍", {"quote": {"text": "Please confirm", "author": "+10000000000", "id": 999}}, False),
        ("👍", {"mentions": [{"start": 0, "length": 2, "uuid": "bot-id"}]}, False),
        ("👍", {"attachments": [{"id": "photo", "contentType": "image/png"}]}, False),
    ],
)
async def test_emoji_only_message_classification(text, extra, optional):
    ch = _make_channel()
    ch._start_typing = AsyncMock()
    ch._assemble_inbound_content = AsyncMock(return_value=(text, []))
    params = _dm_envelope(message=text)
    params["envelope"]["dataMessage"].update(extra)

    await ch._handle_receive_notification(params)

    inbound = ch.bus.inbound.get_nowait()
    assert inbound.response_optional is optional
    assert inbound.metadata["message_text"] == text
    assert ch._start_typing.await_count == int(not optional)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("is_group", "overrides"),
    [
        (False, {"dm_enabled": False}),
        (False, {"dm_policy": "allowlist", "dm_allow_from": ["+18885550000"]}),
        (True, {"group_enabled": False}),
        (True, {"group_enabled": True, "require_mention": True}),
        (True, {"group_enabled": True, "group_policy": "allowlist", "group_allow_from": ["+18885550000"]}),
    ],
)
async def test_emoji_only_message_respects_access_and_addressing(is_group, overrides):
    ch = _make_channel(**overrides)
    ch._start_typing = AsyncMock()
    params = _group_envelope(message="👍") if is_group else _dm_envelope(message="👍")

    await ch._handle_receive_notification(params)

    assert ch.bus.inbound.empty()
    ch._start_typing.assert_not_awaited()


class TestSend:
    def _make_send_channel(self) -> tuple[SignalChannel, _FakeHTTPClient]:
        ch = _make_channel()
        client = _FakeHTTPClient()
        ch._http = client  # type: ignore[assignment]
        return ch, client

    @pytest.mark.asyncio
    async def test_send_plain_text_posts_rpc(self):
        ch, client = self._make_send_channel()
        msg = OutboundMessage(channel="signal", chat_id="+19995550001", content="hello")
        await ch.send(msg)
        assert len(client.posts) == 1
        payload = client.posts[0]["json"]
        assert payload["method"] == "send"
        assert payload["params"]["message"] == "hello"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("chat_id", ["+19995550001", "grp=="])
    @pytest.mark.parametrize("remove", [False, True])
    async def test_send_reaction_posts_rpc(self, chat_id, remove):
        ch, client = self._make_send_channel()
        await ch.send(
            OutboundMessage(
                channel="signal",
                chat_id=chat_id,
                content="",
                metadata={
                    "signal_reaction": {
                        "emoji": "👍",
                        "target_author": "+19995550001",
                        "target_timestamp": 999,
                        "remove": remove,
                    },
                },
            )
        )
        assert len(client.posts) == 1
        payload = client.posts[0]["json"]
        assert payload["method"] == "sendReaction"
        recipient = {"groupId": chat_id} if chat_id == "grp==" else {"recipient": [chat_id]}
        assert payload["params"] == {
            **recipient,
            "emoji": "👍",
            "targetAuthor": "+19995550001",
            "targetTimestamp": 999,
            "remove": remove,
        }

    @pytest.mark.asyncio
    async def test_send_reaction_rpc_failure_propagates(self):
        ch, client = self._make_send_channel()
        client._response = _FakeResponse(body={"error": {"message": "invalid emoji"}})
        with pytest.raises(RuntimeError, match="signal-cli sendReaction failed"):
            await ch.send(
                OutboundMessage(
                    channel="signal",
                    chat_id="+19995550001",
                    content="",
                    metadata={
                        "signal_reaction": {
                            "emoji": "not-an-emoji",
                            "target_author": "+19995550001",
                            "target_timestamp": 999,
                        },
                    },
                )
            )

    @pytest.mark.asyncio
    async def test_text_reply_to_incoming_reaction_remains_text(self):
        ch, client = self._make_send_channel()
        await ch.send(
            OutboundMessage(
                channel="signal",
                chat_id="+19995550001",
                content="Thanks!",
                metadata={
                    "reaction": {
                        "emoji": "👍",
                        "target_author": "+10000000000",
                        "target_timestamp": 999,
                        "remove": False,
                    },
                },
            )
        )
        assert len(client.posts) == 1
        assert client.posts[0]["json"]["method"] == "send"
        assert client.posts[0]["json"]["params"]["message"] == "Thanks!"

    @pytest.mark.asyncio
    async def test_send_with_markdown_includes_text_styles(self):
        ch, client = self._make_send_channel()
        msg = OutboundMessage(channel="signal", chat_id="+19995550001", content="**bold**")
        await ch.send(msg)
        params = client.posts[0]["json"]["params"]
        assert "textStyle" in params
        assert any("BOLD" in s for s in params["textStyle"])

    @pytest.mark.asyncio
    async def test_send_split_message_redistributes_text_styles(self):
        """Long message split across chunks: each chunk gets its own textStyle
        with offsets rebased to that chunk."""
        ch, client = self._make_send_channel()
        ch._MAX_MESSAGE_LEN = 12  # type: ignore[attr-defined]
        msg = OutboundMessage(
            channel="signal",
            chat_id="+19995550001",
            content="**head** middle and **tail**",
        )
        await ch.send(msg)
        assert len(client.posts) >= 2
        bold_chunks = [
            p["json"]["params"]
            for p in client.posts
            if any("BOLD" in s for s in p["json"]["params"].get("textStyle", []))
        ]
        assert len(bold_chunks) >= 2, (
            "expected BOLD ranges in more than one chunk; got "
            f"{[p['json']['params'] for p in client.posts]}"
        )
        for params in bold_chunks:
            chunk_text = params["message"]
            for entry in params["textStyle"]:
                s, ln, _ = entry.split(":", 2)
                start, length = int(s), int(ln)
                end_units = start + length
                assert end_units <= len(chunk_text.encode("utf-16-le")) // 2

    @pytest.mark.asyncio
    async def test_send_empty_content_skips_rpc(self):
        ch, client = self._make_send_channel()
        msg = OutboundMessage(channel="signal", chat_id="+19995550001", content="")
        await ch.send(msg)
        assert client.posts == []

    @pytest.mark.asyncio
    async def test_send_to_group_uses_group_id(self):
        ch, client = self._make_send_channel()
        msg = OutboundMessage(channel="signal", chat_id="grp==", content="hi group")
        await ch.send(msg)
        params = client.posts[0]["json"]["params"]
        assert "groupId" in params
        assert "recipient" not in params

    @pytest.mark.asyncio
    async def test_send_to_dm_uses_recipient(self):
        ch, client = self._make_send_channel()
        msg = OutboundMessage(channel="signal", chat_id="+19995550001", content="hi")
        await ch.send(msg)
        params = client.posts[0]["json"]["params"]
        assert "recipient" in params

    @pytest.mark.asyncio
    async def test_send_with_media_includes_attachments(self, tmp_path):
        ch, client = self._make_send_channel()
        path = tmp_path / "file.jpg"
        data = b"\xff\xd8\xff\x00test\xff\xd9"
        path.write_bytes(data)
        msg = OutboundMessage(
            channel="signal",
            chat_id="+19995550001",
            content="see attachment",
            media=[str(path)],
        )
        await ch.send(msg)
        params = client.posts[0]["json"]["params"]
        assert params["attachments"] == [
            "data:image/jpeg;filename=file.jpg;base64," + base64.b64encode(data).decode("ascii")
        ]
        assert msg.media == [str(path)]

    @pytest.mark.asyncio
    async def test_send_media_only_preserves_bytes_mime_and_filenames(self, tmp_path):
        ch, client = self._make_send_channel()
        paths = [tmp_path / "photo ;,+=%.png", tmp_path / "file.unknown-extension"]
        contents = [bytes(range(256)), b"\x00binary\xff"]
        for path, data in zip(paths, contents):
            path.write_bytes(data)
        msg = OutboundMessage(
            channel="signal", chat_id="grp==", content="", media=[str(p) for p in paths]
        )
        await ch.send(msg)
        assert len(client.posts) == 1
        params = client.posts[0]["json"]["params"]
        assert params["message"] == ""
        assert params["groupId"] == "grp=="
        for uri, path, data, mime in zip(
            params["attachments"], paths, contents, ["image/png", "application/octet-stream"]
        ):
            header, payload = uri.split(",", 1)
            assert header.startswith(f"data:{mime};filename=")
            assert header.endswith(";base64")
            assert unquote(header.split("filename=", 1)[1].removesuffix(";base64")) == path.name
            assert base64.b64decode(payload, validate=True) == data

    @pytest.mark.asyncio
    async def test_send_split_message_attaches_media_only_once(self, tmp_path):
        ch, client = self._make_send_channel()
        ch._MAX_MESSAGE_LEN = 12
        path = tmp_path / "file.txt"
        path.write_bytes(b"attachment")
        msg = OutboundMessage(
            channel="signal",
            chat_id="+19995550001",
            content="**head** middle and **tail**",
            media=[str(path)],
        )
        await ch.send(msg)
        assert len(client.posts) > 1
        assert len(client.posts[0]["json"]["params"]["attachments"]) == 1
        assert all("attachments" not in p["json"]["params"] for p in client.posts[1:])

    @pytest.mark.asyncio
    async def test_send_preserves_existing_data_uri(self):
        ch, client = self._make_send_channel()
        uri = "data:text/plain;filename=test.txt;base64,dGVzdA=="
        await ch.send(
            OutboundMessage(channel="signal", chat_id="+19995550001", content="", media=[uri])
        )
        assert client.posts[0]["json"]["params"]["attachments"] == [uri]

    @pytest.mark.asyncio
    async def test_send_expands_home_in_media_path(self, tmp_path, monkeypatch):
        ch, client = self._make_send_channel()
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.setenv("USERPROFILE", str(tmp_path))
        (tmp_path / "file.txt").write_bytes(b"test")
        await ch.send(
            OutboundMessage(
                channel="signal", chat_id="+19995550001", content="", media=["~/file.txt"]
            )
        )
        assert client.posts[0]["json"]["params"]["attachments"] == [
            "data:text/plain;filename=file.txt;base64,dGVzdA=="
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("invalid_source", ["missing", "directory", "unreadable"])
    async def test_send_invalid_media_fails_before_any_rpc(
        self, tmp_path, monkeypatch, invalid_source
    ):
        ch, client = self._make_send_channel()
        valid = tmp_path / "valid.jpg"
        valid.write_bytes(b"valid")
        invalid = tmp_path / invalid_source
        error_type = FileNotFoundError
        if invalid_source == "directory":
            invalid.mkdir()
            error_type = IsADirectoryError
        elif invalid_source == "unreadable":
            invalid.write_bytes(b"unreadable")
            read_bytes = Path.read_bytes

            def deny_read(path):
                if path == invalid:
                    raise PermissionError("attachment unreadable")
                return read_bytes(path)

            monkeypatch.setattr(Path, "read_bytes", deny_read)
            error_type = PermissionError
        msg = OutboundMessage(
            channel="signal",
            chat_id="+19995550001",
            content="caption that must not be sent without its media",
            media=[str(valid), str(invalid)],
        )
        with pytest.raises(error_type):
            await ch.send(msg)
        assert client.posts == []

    @pytest.mark.asyncio
    async def test_send_progress_message_does_not_stop_typing(self):
        ch, client = self._make_send_channel()
        stopped: list[str] = []

        async def record_stop(chat_id, **kwargs):
            stopped.append(chat_id)

        ch._stop_typing = record_stop  # type: ignore[method-assign]
        msg = OutboundMessage(
            channel="signal",
            chat_id="+19995550001",
            content="working...",
            event=ProgressEvent(content="working..."),
        )
        await ch.send(msg)
        assert stopped == []

    @pytest.mark.asyncio
    async def test_send_final_message_stops_typing(self):
        ch, client = self._make_send_channel()
        stopped: list[str] = []

        async def record_stop(chat_id, send_stop=True):
            stopped.append(chat_id)

        ch._stop_typing = record_stop  # type: ignore[method-assign]
        msg = OutboundMessage(channel="signal", chat_id="+19995550001", content="done")
        await ch.send(msg)
        assert "+19995550001" in stopped

    @pytest.mark.asyncio
    async def test_send_raises_on_daemon_error(self):
        ch = _make_channel()
        ch._http = _FakeHTTPClient(default_response={"error": {"message": "fail"}})
        msg = OutboundMessage(channel="signal", chat_id="+19995550001", content="hello")
        with pytest.raises(RuntimeError, match="signal-cli send failed"):
            await ch.send(msg)


@pytest.mark.asyncio
async def test_dm_receive_policies_allowlist_variants_and_pairing(monkeypatch: pytest.MonkeyPatch) -> None:
    # 1. Open DM accepted
    ch, handled = _make_channel_with_capture(dm_enabled=True, dm_policy="open")
    await ch._handle_receive_notification(_dm_envelope(source_number="+19995550001", message="hi"))
    assert len(handled) == 1 and handled[0]["chat_id"] == "+19995550001" and handled[0]["content"] == "hi"

    # 2. Allowlist exact, wildcard, without-plus, with-plus, case-insensitive UUID, composite phone|uuid
    ch_exact, h_exact = _make_channel_with_capture(dm_enabled=True, dm_policy="allowlist", dm_allow_from=["+19995550001"])
    await ch_exact._handle_receive_notification(_dm_envelope(source_number="+19995550001"))
    assert len(h_exact) == 1

    ch_wild, h_wild = _make_channel_with_capture(dm_enabled=True, dm_policy="allowlist", dm_allow_from=["*"])
    await ch_wild._handle_receive_notification(_dm_envelope(source_number="+19995550001", message="wildcard DM"))
    assert len(h_wild) == 1 and h_wild[0]["content"] == "wildcard DM"

    ch_noplus, h_noplus = _make_channel_with_capture(dm_enabled=True, dm_policy="allowlist", dm_allow_from=["19995550001"])
    await ch_noplus._handle_receive_notification(_dm_envelope(source_number="+19995550001"))
    assert len(h_noplus) == 1

    ch_plus, h_plus = _make_channel_with_capture(dm_enabled=True, dm_policy="allowlist", dm_allow_from=["+19995550001"])
    no_plus_env = _dm_envelope(source_number="+19995550001", source_uuid=None)
    no_plus_env["envelope"]["sourceNumber"] = "19995550001"
    await ch_plus._handle_receive_notification(no_plus_env)
    assert len(h_plus) == 1

    uuid = "ABCDEF12-3456-7890-ABCD-EF1234567890"
    ch_uuid, h_uuid = _make_channel_with_capture(dm_enabled=True, dm_policy="allowlist", dm_allow_from=[uuid.lower()])
    await ch_uuid._handle_receive_notification(_dm_envelope(source_number="+19995550001", source_uuid=uuid))
    assert len(h_uuid) == 1

    composite = "+19995550001|1872ba20-f52a-4bad-b434-bf7f808c8b22"
    ch_comp, h_comp = _make_channel_with_capture(dm_enabled=True, dm_policy="allowlist", dm_allow_from=[composite])
    await ch_comp._handle_receive_notification(_dm_envelope(
        source_number="+19995550001", source_uuid="1872ba20-f52a-4bad-b434-bf7f808c8b22",
    ))
    assert len(h_comp) == 1

    # 3. Rejected DM triggers pairing; approved paired sender allowed without allowlist entry
    ch_rej, h_rej = _make_channel_with_capture(dm_enabled=True, dm_policy="allowlist", dm_allow_from=["+10000000001"])
    ch_rej._http = _FakeHTTPClient()  # type: ignore[assignment]
    await ch_rej._handle_receive_notification(_dm_envelope(source_number="+19995550002"))
    assert h_rej == [] and len(ch_rej._http.posts) == 1  # type: ignore[attr-defined]
    sent_text = ch_rej._http.posts[0]["json"]["params"]["message"]  # type: ignore[attr-defined]
    assert "pairing" in sent_text.lower() or "pair" in sent_text.lower()

    approved = {"+19995550002"}
    with monkeypatch.context() as mp:
        mp.setattr("nanobot.channels.signal.runtime.is_approved", lambda channel, sender_id: sender_id in approved)
        ch_paired = _make_channel(dm_enabled=True, dm_policy="allowlist", dm_allow_from=[])
        assert ch_paired.is_allowed("+19995550002") is True
        assert ch_paired.is_allowed("19995550002") is True
        assert ch_paired.is_allowed("+19995559999") is False


@pytest.mark.asyncio
async def test_dm_receive_ignored_envelopes_metadata_and_error_cleanup() -> None:
    # 1. Disabled DM and ignored notification types produce no messages
    ch_dis, h_dis = _make_channel_with_capture(dm_enabled=False)
    await ch_dis._handle_receive_notification(_dm_envelope(source_number="+19995550001"))
    assert h_dis == []

    ch, handled = _make_channel_with_capture(dm_enabled=True, dm_policy="open")
    for ignored in (
        _dm_envelope(message="", reaction={"emoji": "👍", "targetSentTimestamp": True}),
        _dm_envelope(message=""),
        {"envelope": {"sourceNumber": "+19995550001", "receiptMessage": {"when": 1234}}},
        {"envelope": {"sourceNumber": "+19995550001", "typingMessage": {"action": "STARTED"}}},
        {},
        {"envelope": {
            "sourceNumber": "+19995550001",
            "syncMessage": {"sentMessage": {"destination": "+19990000000", "message": "sent from other device"}},
        }},
        {"envelope": {"dataMessage": {"message": "ghost"}}},
    ):
        await ch._handle_receive_notification(ignored)
    assert handled == []

    # 2. Metadata and UUID sender_id variant forwarded
    await ch._handle_receive_notification(_dm_envelope(
        source_number="+19995550001", source_uuid="uuid-abc", source_name="Alice", timestamp=9999,
    ))
    assert len(handled) == 1
    meta = handled[0]["metadata"]
    assert meta["sender_name"] == "Alice" and meta["timestamp"] == 9999 and meta["is_group"] is False
    assert "+19995550001" in handled[0]["sender_id"] and "uuid-abc" in handled[0]["sender_id"]

    # 3. _stop_typing called when message handler raises
    ch_err = _make_channel(dm_enabled=True, dm_policy="open")
    typing_stopped: list[str] = []

    async def fail_handle(**kwargs):
        raise RuntimeError("boom")

    async def noop_typing(chat_id):
        pass

    async def record_stop(chat_id, **kwargs):
        typing_stopped.append(chat_id)

    ch_err._publish_policy_checked_message = fail_handle  # type: ignore[method-assign]
    ch_err._start_typing = noop_typing  # type: ignore[method-assign]
    ch_err._stop_typing = record_stop  # type: ignore[method-assign]
    await ch_err._handle_receive_notification(_dm_envelope(source_number="+19995550001"))
    assert "+19995550001" in typing_stopped


@pytest.mark.asyncio
async def test_group_receive_policies_context_metadata_and_commands() -> None:
    # 1. Disabled group and missing mention rejected
    ch_dis, h_dis = _make_channel_with_capture(group_enabled=False)
    await ch_dis._handle_receive_notification(_group_envelope(group_id="grp==", message="hi"))
    assert h_dis == []

    ch_req, h_req = _make_channel_with_capture(group_enabled=True, group_policy="open", require_mention=True)
    await ch_req._handle_receive_notification(_group_envelope(group_id="grp==", message="hey everyone"))
    assert h_req == []

    # Mention triggers response
    ch_req._remember_account_id_alias("+10000000000")
    await ch_req._handle_receive_notification(_group_envelope(
        group_id="grp==", message="\ufffc hello",
        mentions=[{"number": "+10000000000", "start": 0, "length": 1}],
    ))
    assert len(h_req) == 1

    # 2. Allowlist exact, wildcard, and rejected
    ch_allow, h_allow = _make_channel_with_capture(
        group_enabled=True, group_policy="allowlist", group_allow_from=["grp=="], require_mention=False,
    )
    await ch_allow._handle_receive_notification(_group_envelope(group_id="grp==", message="hi"))
    assert len(h_allow) == 1

    ch_wild, h_wild = _make_channel_with_capture(
        group_enabled=True, group_policy="allowlist", group_allow_from=["*"], require_mention=False,
    )
    await ch_wild._handle_receive_notification(_group_envelope(group_id="grp==", source_name="Alice", message="wildcard group"))
    assert len(h_wild) == 1 and "[Alice]: wildcard group" in h_wild[0]["content"]

    ch_deny, h_deny = _make_channel_with_capture(
        group_enabled=True, group_policy="allowlist", group_allow_from=["other=="], require_mention=True,
    )
    await ch_deny._handle_receive_notification(_group_envelope(group_id="grp==", message="hi"))
    assert h_deny == []

    # 3. Group v2 ID, sender prefix, context prepending, metadata, and bot alias learning
    ch_open, h_open = _make_channel_with_capture(group_enabled=True, group_policy="open", require_mention=False)
    await ch_open._handle_receive_notification(_group_envelope(group_id="grpV2==", message="hi", use_v2=True))
    assert len(h_open) == 1 and h_open[0]["chat_id"] == "grpV2=="
    assert h_open[0]["metadata"]["is_group"] is True and h_open[0]["metadata"]["group_id"] == "grpV2=="

    await ch_open._handle_receive_notification(_group_envelope(group_id="grp==", source_name="Alice", message="msg1"))
    await ch_open._handle_receive_notification(_group_envelope(group_id="grp==", source_name="Bob", message="msg2"))
    assert "[Alice]:" in h_open[1]["content"]
    assert "[Recent group messages for context:]" in h_open[2]["content"]
    assert "msg1" in h_open[2]["content"] and "[Bob]:" in h_open[2]["content"]

    await ch_open._handle_receive_notification(_dm_envelope(source_number="+10000000000", source_uuid="new-bot-uuid"))
    assert ch_open._id_matches_account("new-bot-uuid")

    # 4. Command forwarding in DM, group (bypasses mention requirement), and denied DM
    ch_cmd_dm, h_cmd_dm = _make_channel_with_capture(dm_enabled=True, dm_policy="open")
    await ch_cmd_dm._handle_receive_notification(_dm_envelope(source_number="+19995550001", message="/reset"))
    assert len(h_cmd_dm) == 1 and h_cmd_dm[0]["content"].strip() == "/reset"

    ch_cmd_grp, h_cmd_grp = _make_channel_with_capture(group_enabled=True, group_policy="open", require_mention=True)
    await ch_cmd_grp._handle_receive_notification(_group_envelope(
        source_number="+19995550001", group_id="grp==", message="/reset",
    ))
    assert len(h_cmd_grp) == 1 and "/reset" in h_cmd_grp[0]["content"]

    ch_cmd_deny, h_cmd_deny = _make_channel_with_capture(dm_enabled=False)
    await ch_cmd_deny._handle_receive_notification(_dm_envelope(source_number="+19995550001", message="/reset"))
    assert h_cmd_deny == []


@pytest.mark.asyncio
async def test_lifecycle_start_stop_and_sse_receive_loop() -> None:
    # 1. start returns early when phone_number missing
    ch_missing = _make_channel(phone_number="")
    await ch_missing.start()
    assert ch_missing._running is False and ch_missing._http is None and ch_missing._sse_task is None

    # 2. SSE dispatches valid envelope, skips invalid JSON frames, errors on non-200 or missing client
    ch_sse = _make_channel()
    ch_sse._running = True
    captured: list[dict] = []

    async def capture(params):
        captured.append(params)

    ch_sse._handle_receive_notification = capture  # type: ignore[method-assign]
    ch_sse._http = _fake_streaming_client(['data: {"envelope":{"sourceNumber":"+19995550001"}}', ""])
    with pytest.raises(ConnectionError):
        await ch_sse._sse_receive_loop()
    assert captured == [{"envelope": {"sourceNumber": "+19995550001"}}]

    captured.clear()
    ch_sse._http = _fake_streaming_client([
        "data: this-is-not-json", "",
        'data: {"envelope":{"sourceNumber":"+1"}}', "",
    ])
    with pytest.raises(ConnectionError):
        await ch_sse._sse_receive_loop()
    assert captured == [{"envelope": {"sourceNumber": "+1"}}]

    ch_sse._http = _fake_streaming_client([], status_code=503)
    with pytest.raises(ConnectionError, match="status 503"):
        await ch_sse._sse_receive_loop()

    ch_sse._http = None
    with pytest.raises(RuntimeError, match="HTTP client not initialized"):
        await ch_sse._sse_receive_loop()

    # 3. stop cancels SSE task, closes HTTP client, and is safe without SSE task
    ch_stop = _make_channel()
    cancelled = False

    async def long_running():
        nonlocal cancelled
        try:
            await asyncio.sleep(9999)
        except asyncio.CancelledError:
            cancelled = True
            raise

    ch_stop._sse_task = asyncio.create_task(long_running())
    await asyncio.sleep(0)
    client = _FakeHTTPClient()
    ch_stop._http = client  # type: ignore[assignment]
    ch_stop._running = True
    await ch_stop.stop()
    assert cancelled and ch_stop._running is False and client.closed

    ch_safe = _make_channel()
    ch_safe._running = True
    await ch_safe.stop()
    assert ch_safe._running is False


@pytest.mark.asyncio
async def test_send_rpc_formatting_splitting_typing_and_errors(tmp_path) -> None:
    def make_send():
        ch = _make_channel()
        client = _FakeHTTPClient()
        ch._http = client  # type: ignore[assignment]
        return ch, client

    # 1. Plain text, DM recipient, group recipient, media attachments, empty skip
    ch, client = make_send()
    await ch.send(OutboundMessage(channel="signal", chat_id="+19995550001", content="hello"))
    assert len(client.posts) == 1
    assert client.posts[0]["json"]["method"] == "send"
    assert client.posts[0]["json"]["params"]["message"] == "hello"
    assert "recipient" in client.posts[0]["json"]["params"]

    await ch.send(OutboundMessage(channel="signal", chat_id="grp==", content="hi group"))
    assert "groupId" in client.posts[1]["json"]["params"]
    assert "recipient" not in client.posts[1]["json"]["params"]

    attachment = tmp_path / "file.jpg"
    attachment.write_bytes(b"jpeg")
    await ch.send(OutboundMessage(
        channel="signal", chat_id="+19995550001", content="see attachment", media=[str(attachment)],
    ))
    assert client.posts[2]["json"]["params"].get("attachments") == [
        "data:image/jpeg;filename=file.jpg;base64," + base64.b64encode(b"jpeg").decode("ascii"),
    ]

    before = len(client.posts)
    await ch.send(OutboundMessage(channel="signal", chat_id="+19995550001", content=""))
    assert len(client.posts) == before

    # 2. Markdown textStyle and split-message style rebasing
    ch_md, client_md = make_send()
    await ch_md.send(OutboundMessage(channel="signal", chat_id="+19995550001", content="**bold**"))
    assert any("BOLD" in s for s in client_md.posts[0]["json"]["params"].get("textStyle", []))

    ch_split, client_split = make_send()
    ch_split._MAX_MESSAGE_LEN = 12  # type: ignore[attr-defined]
    await ch_split.send(OutboundMessage(
        channel="signal", chat_id="+19995550001", content="**head** middle and **tail**",
    ))
    assert len(client_split.posts) >= 2
    bold_chunks = [
        p["json"]["params"] for p in client_split.posts
        if any("BOLD" in s for s in p["json"]["params"].get("textStyle", []))
    ]
    assert len(bold_chunks) >= 2
    for params in bold_chunks:
        chunk_text = params["message"]
        for entry in params["textStyle"]:
            s, ln, _ = entry.split(":", 2)
            assert int(s) + int(ln) <= len(chunk_text.encode("utf-16-le")) // 2

    # 3. Progress message preserves typing; final message stops typing
    ch_type, _ = make_send()
    stopped: list[str] = []

    async def record_stop(chat_id, **kwargs):
        stopped.append(chat_id)

    ch_type._stop_typing = record_stop  # type: ignore[method-assign]
    await ch_type.send(OutboundMessage(
        channel="signal", chat_id="+19995550001", content="working...",
        event=ProgressEvent(content="working..."),
    ))
    assert stopped == []
    await ch_type.send(OutboundMessage(channel="signal", chat_id="+19995550001", content="done"))
    assert "+19995550001" in stopped

    # 4. Daemon error raises, _send_request increments ID, disconnected raises
    ch_err = _make_channel()
    ch_err._http = _FakeHTTPClient(default_response={"error": {"message": "fail"}})  # type: ignore[assignment]
    with pytest.raises(RuntimeError, match="signal-cli send failed"):
        await ch_err.send(OutboundMessage(channel="signal", chat_id="+19995550001", content="hello"))

    ch_id, client_id = make_send()
    await ch_id._send_request("testMethod", {"key": "val"})
    await ch_id._send_request("testMethod", {"key": "val"})
    assert [p["json"]["id"] for p in client_id.posts] == [1, 2]

    with pytest.raises(RuntimeError, match="Not connected"):
        await _make_channel()._send_request("testMethod")


def test_inbound_policy_dm_group_mention_and_buffer() -> None:
    def call(
        ch: SignalChannel,
        *,
        sender_id: str = "+19995550001",
        sender_number: str = "+19995550001",
        group_id: str | None = None,
        is_group_message: bool = False,
        message_text: str = "hi",
        mentions: list | None = None,
        sender_name: str | None = "Alice",
        timestamp: int | None = 1000,
    ) -> tuple[bool, str]:
        return ch._check_inbound_policy(
            sender_id=sender_id, sender_number=sender_number, group_id=group_id,
            is_group_message=is_group_message, message_text=message_text,
            mentions=mentions or [], sender_name=sender_name, timestamp=timestamp,
        )

    assert call(_make_channel(dm_enabled=True, dm_policy="open")) == (True, "+19995550001")
    assert call(_make_channel(dm_enabled=False))[0] is False
    assert call(_make_channel(dm_policy="allowlist", dm_allow_from=["+12223334444"]), sender_id="+19995550001")[0] is False
    assert call(_make_channel(dm_policy="allowlist", dm_allow_from=["+19995550001"]), sender_id="+19995550001")[0] is True

    ch_dis_grp = _make_channel(group_enabled=False)
    assert call(ch_dis_grp, is_group_message=True, group_id="g1")[0] is False
    assert "g1" not in ch_dis_grp._group_buffers

    ch_grp = _make_channel(group_enabled=True, group_policy="open", phone_number="+10000000000", require_mention=True)
    allowed, chat_id = call(
        ch_grp, is_group_message=True, group_id="g1",
        message_text="hello @bot", mentions=[{"number": "+10000000000", "start": 6, "length": 4}],
    )
    assert allowed is True and chat_id == "g1"
    assert call(ch_grp, is_group_message=True, group_id="g1", message_text="plain talk")[0] is False
    assert call(ch_grp, is_group_message=True, group_id="g1", message_text="/help")[0] is True

    ch_buf = _make_channel(group_enabled=True, group_policy="open", require_mention=False)
    call(ch_buf, is_group_message=True, group_id="g1", message_text="first")
    call(ch_buf, is_group_message=True, group_id="g1", message_text="second")
    assert len(ch_buf._group_buffers["g1"]) == 2
