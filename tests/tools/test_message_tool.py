import os

import pytest

from nanobot.agent.tools.context import RequestContext, request_context
from nanobot.agent.tools.message import MessageTool, capture_message_reply
from nanobot.bus.events import OutboundMessage
from nanobot.config.paths import get_workspace_path


def _make_tool(**kwargs) -> tuple[MessageTool, list[OutboundMessage]]:
    sent: list[OutboundMessage] = []

    async def _send(msg: OutboundMessage) -> None:
        sent.append(msg)

    return MessageTool(send_callback=_send, **kwargs), sent


@pytest.mark.asyncio
async def test_message_tool_input_validation_and_delivery_suppression() -> None:
    # Missing target context returns an error.
    result = await MessageTool().execute(content="test")
    assert result == "Error: No target channel/chat specified"

    # ``buttons`` must be ``list[list[str]]``; the tool validates the shape
    # up front so a malformed LLM payload errors visibly instead of slipping
    # into the channel layer where Telegram would silently reject the frame.
    for bad in (
        "not a list",
        [["ok"], "row-not-a-list"],
        [["ok", 42]],
        [[None]],
    ):
        result = await MessageTool().execute(
            content="hi",
            channel="telegram",
            chat_id="1",
            buttons=bad,
        )
        assert result == "Error: buttons must be a list of list of strings", f"buttons={bad!r}"

    # Delivery suppression suppresses outbound messages until reset.
    tool, sent = _make_tool()
    token = tool.set_suppress_delivery(True)
    try:
        result = await tool.execute(content="all clear", channel="telegram", chat_id="1")
    finally:
        tool.reset_suppress_delivery(token)
    assert sent == []
    assert "not delivered" in result

    await tool.execute(content="real", channel="telegram", chat_id="1")
    assert len(sent) == 1
    assert sent[0].content == "real"


@pytest.mark.asyncio
async def test_message_tool_metadata_inheritance_and_media_delivery_flag() -> None:
    # Media deliveries mark channel delivery recording in metadata.
    tool, sent = _make_tool()
    await tool.execute(
        content="image",
        channel="websocket",
        chat_id="chat-1",
        media=["/tmp/generated.png"],
    )
    assert sent[0].metadata == {"_record_channel_delivery": True}

    # Same-target requests inherit context metadata and clear it when absent.
    tool, sent = _make_tool()
    slack_meta = {"slack": {"thread_ts": "111.222", "channel_type": "channel"}}
    with request_context(RequestContext(channel="slack", chat_id="C123", metadata=slack_meta)):
        await tool.execute(content="thread reply")
    assert sent[0].metadata == slack_meta

    sent.clear()
    with request_context(RequestContext(channel="slack", chat_id="C123", metadata={})):
        await tool.execute(content="plain reply")
    assert sent[0].metadata == {}

    # Cross-target requests do not inherit metadata from the originating context.
    tool, sent = _make_tool()
    with request_context(RequestContext(channel="slack", chat_id="C123", metadata=slack_meta)):
        await tool.execute(content="channel reply", channel="slack", chat_id="C999")
    assert sent[0].metadata == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("remove", [False, True])
async def test_message_tool_reacts_to_current_signal_message(remove) -> None:
    sent: list[OutboundMessage] = []

    async def send(msg: OutboundMessage) -> None:
        sent.append(msg)

    tool = MessageTool(send_callback=send)
    with request_context(RequestContext(
        channel="signal",
        chat_id="+19995550001",
        metadata={"sender_number": "+19995550001", "timestamp": 1234},
    )):
        result = await tool.execute(content="", reaction={"emoji": "👍", "remove": remove})

    assert result == "Reaction sent to signal:+19995550001"
    assert sent[0].content == ""
    assert sent[0].metadata["signal_reaction"] == {
        "emoji": "👍",
        "target_author": "+19995550001",
        "target_timestamp": 1234,
        "remove": remove,
    }


@pytest.mark.asyncio
async def test_signal_reaction_keeps_reply_receipt_metadata() -> None:
    tool, sent = _make_tool()
    with (
        request_context(RequestContext(
            channel="signal", chat_id="chat", metadata={"sender_number": "author", "timestamp": 123},
        )),
        capture_message_reply(("signal", "chat"), ("input-1",)) as receipt,
    ):
        await tool.execute(content="", reaction={"emoji": "👍"})
    assert receipt.delivered
    assert sent[0].metadata["response_input_ids"] == ["input-1"]
    assert sent[0].metadata["signal_reaction"]["target_author"] == "author"


@pytest.mark.asyncio
async def test_message_tool_reacts_to_original_message_not_reaction_event() -> None:
    sent: list[OutboundMessage] = []

    async def send(msg: OutboundMessage) -> None:
        sent.append(msg)

    tool = MessageTool(send_callback=send)
    with request_context(RequestContext(
        channel="signal",
        chat_id="+19995550001",
        metadata={
            "sender_number": "+19995550001",
            "timestamp": 1234,
            "reaction": {
                "emoji": "👍",
                "target_author": "+10000000000",
                "target_timestamp": 999,
                "remove": False,
            },
        },
    )):
        await tool.execute(content="", reaction={"emoji": "❤️"})

    assert sent[0].metadata["signal_reaction"] == {
        "emoji": "❤️",
        "target_author": "+10000000000",
        "target_timestamp": 999,
    }


@pytest.mark.asyncio
async def test_message_tool_reaction_explicit_cross_chat_target() -> None:
    sent: list[OutboundMessage] = []

    async def send(msg: OutboundMessage) -> None:
        sent.append(msg)

    tool = MessageTool(send_callback=send)
    with request_context(RequestContext(
        channel="signal",
        chat_id="+19995550001",
        metadata={"sender_number": "+19995550001", "timestamp": 1234},
    )):
        await tool.execute(
            content="",
            chat_id="group==",
            reaction={"emoji": "👍", "target_author": "author-uuid", "target_timestamp": 999},
        )
    assert sent[0].chat_id == "group=="
    assert sent[0].metadata == {
        "signal_reaction": {
            "emoji": "👍", "target_author": "author-uuid", "target_timestamp": 999,
        },
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("channel", "content", "reaction", "extra", "error"),
    [
        ("telegram", "", {"emoji": "👍"}, {}, "only on Signal"),
        ("signal", "hi", {"emoji": "👍"}, {}, "separately"),
        ("signal", "", {"emoji": "👍"}, {"buttons": [["hi"]]}, "separately"),
        ("signal", "", {"emoji": "👍"}, {"media": ["/tmp/photo.png"]}, "separately"),
        ("signal", "", {"emoji": "👍"}, {"chat_id": "other=="}, "another chat"),
        ("signal", "", {"emoji": "👍", "target_author": "author"}, {}, "supply both"),
        ("signal", "", {"emoji": "👍", "target_timestamp": 999}, {}, "supply both"),
        ("signal", "", {"emoji": " "}, {}, "must not be blank"),
        ("signal", "", {"emoji": "👍", "remove": "yes"}, {}, "boolean"),
        (
            "signal", "",
            {"emoji": "👍", "target_author": "author", "target_timestamp": True},
            {}, "integer",
        ),
    ],
)
async def test_message_tool_rejects_invalid_reactions(
    channel, content, reaction, extra, error,
) -> None:
    sent: list[OutboundMessage] = []

    async def send(msg: OutboundMessage) -> None:
        sent.append(msg)

    tool = MessageTool(send_callback=send)
    with request_context(RequestContext(
        channel=channel,
        chat_id="+19995550001",
        metadata={"sender_number": "+19995550001", "timestamp": 1234},
    )):
        result = await tool.execute(content=content, reaction=reaction, **extra)
    assert result.startswith("Error:")
    assert error in result
    assert sent == []


@pytest.mark.asyncio
async def test_message_tool_does_not_guess_missing_reaction_target() -> None:
    sent: list[OutboundMessage] = []

    async def send(msg: OutboundMessage) -> None:
        sent.append(msg)

    tool = MessageTool(send_callback=send, default_channel="signal", default_chat_id="+19995550001")
    result = await tool.execute(content="", reaction={"emoji": "👍"})
    assert result.startswith("Error: cannot resolve Signal reaction target")
    assert sent == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("channel", "quote", "extra", "metadata", "error"),
    [
        ("telegram", {}, {}, {}, "only on Signal"),
        ("signal", {}, {"chat_id": "other=="}, {}, "another chat"),
        ("signal", {"target_author": "author"}, {}, {}, "supply both"),
        ("signal", {}, {}, {}, "cannot resolve"),
        ("signal", {}, {"reaction": {"emoji": "👍"}}, {}, "not reactions"),
        ("signal", {"target_author": " ", "target_timestamp": 1}, {}, {}, "cannot resolve"),
        ("signal", {"target_author": "author", "target_timestamp": True}, {}, {}, "integer"),
        ("signal", {}, {}, {"reaction": {"emoji": "👍"}}, "explicit original"),
        ("signal", {"text": 42}, {}, {}, "string"),
    ],
)
async def test_message_tool_rejects_invalid_quote(channel, quote, extra, metadata, error):
    sent: list[OutboundMessage] = []

    async def send(msg: OutboundMessage) -> None:
        sent.append(msg)

    tool = MessageTool(send_callback=send)
    with request_context(RequestContext(channel=channel, chat_id="chat", metadata=metadata)):
        result = await tool.execute(content="Reply", quote=quote, **extra)
    assert result.startswith("Error:")
    assert error in result
    assert sent == []


@pytest.mark.asyncio
async def test_message_tool_quotes_explicit_cross_chat_target():
    sent: list[OutboundMessage] = []

    async def send(msg: OutboundMessage) -> None:
        sent.append(msg)

    tool = MessageTool(send_callback=send)
    with request_context(RequestContext(
        channel="signal", chat_id="source", metadata={"timestamp": 1, "sender_number": "source"},
    )):
        result = await tool.execute(
            content="Reply", chat_id="group==",
            quote={"target_author": "author-uuid", "target_timestamp": 123, "text": "Original"},
        )
    assert result == "Message sent to signal:group=="
    assert sent[0].metadata == {
        "signal_quote": {
            "target_author": "author-uuid", "target_timestamp": 123, "text": "Original",
        },
    }


@pytest.mark.asyncio
async def test_message_tool_resolves_media_paths(tmp_path) -> None:
    # Relative path resolves against the default workspace.
    tool, sent = _make_tool()
    await tool.execute(
        content="see attached",
        channel="telegram",
        chat_id="1",
        media=["output/image.png"],
    )
    assert sent[0].media == [str(get_workspace_path() / "output/image.png")]

    # Relative path resolves against an explicitly configured workspace.
    workspace = tmp_path / "workspace"
    tool, sent = _make_tool(workspace=workspace)
    await tool.execute(
        content="see attached",
        channel="telegram",
        chat_id="1",
        media=["output/image.png"],
    )
    assert sent[0].media == [str(workspace / "output/image.png")]

    # Absolute path passes through unchanged.
    tool, sent = _make_tool()
    abs_path = os.path.abspath(os.path.join(os.sep, "tmp", "abs_image.png"))
    await tool.execute(
        content="see attached",
        channel="telegram",
        chat_id="1",
        media=[abs_path],
    )
    assert sent[0].media == [abs_path]

    # URL media path passes through unchanged.
    tool, sent = _make_tool()
    url = "https://example.com/image.png"
    await tool.execute(
        content="see attached",
        channel="telegram",
        chat_id="1",
        media=[url],
    )
    assert sent[0].media == [url]

    # Mixed relative, absolute, and HTTP(S) URLs resolve independently.
    tool, sent = _make_tool()
    mixed_abs = os.path.abspath(os.path.join(os.sep, "tmp", "absolute.png"))
    await tool.execute(
        content="see attached",
        channel="telegram",
        chat_id="1",
        media=[
            "output/relative.png",
            mixed_abs,
            "https://example.com/url.png",
            "http://example.com/http.png",
        ],
    )
    assert sent[0].media == [
        str(get_workspace_path() / "output/relative.png"),
        mixed_abs,
        "https://example.com/url.png",
        "http://example.com/http.png",
    ]


@pytest.mark.asyncio
async def test_message_tool_workspace_media_restriction(tmp_path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("secret", encoding="utf-8")
    image = workspace / "image.png"
    image.write_text("image", encoding="utf-8")

    # Outside-workspace absolute media is rejected when restricted.
    tool, sent = _make_tool(workspace=workspace, restrict_to_workspace=True)
    result = await tool.execute(
        content="see attached",
        channel="telegram",
        chat_id="1",
        media=[str(outside)],
    )
    assert result.startswith("Error: media path is not allowed:")
    assert "outside allowed directory" in result
    assert sent == []

    # Inside-workspace absolute media is allowed and resolved when restricted.
    tool, sent = _make_tool(workspace=workspace, restrict_to_workspace=True)
    result = await tool.execute(
        content="see attached",
        channel="telegram",
        chat_id="1",
        media=[str(image)],
    )
    assert result == "Message sent to telegram:1 with 1 attachments"
    assert sent[0].media == [str(image.resolve())]


@pytest.mark.asyncio
async def test_message_tool_websocket_target_isolation(tmp_path) -> None:
    conv = "550e8400-e29b-41d4-a716-446655440000"
    f = tmp_path / "doc.md"
    f.write_text("hello", encoding="utf-8")

    # Websocket context rejects mismatched explicit websocket chat_id.
    tool, sent = _make_tool()
    with request_context(RequestContext(channel="websocket", chat_id=conv, metadata={})):
        result = await tool.execute(
            content="see file",
            channel="websocket",
            chat_id="anon-deadbeefcafe",
            media=[str(f)],
        )
    assert result.startswith("Error: chat_id does not match")
    assert sent == []

    # Websocket context allows explicit websocket chat_id matching current context.
    tool, sent = _make_tool()
    with request_context(RequestContext(channel="websocket", chat_id=conv, metadata={})):
        result = await tool.execute(
            content="see file",
            channel="websocket",
            chat_id=conv,
            media=[str(f)],
        )
    assert result.startswith("Message sent")
    assert sent[0].chat_id == conv

    # CLI context may target an explicit websocket chat_id.
    tool, sent = _make_tool()
    with request_context(RequestContext(channel="cli", chat_id="direct", metadata={})):
        result = await tool.execute(
            content="ping",
            channel="websocket",
            chat_id=conv,
            media=[str(f)],
        )
    assert result.startswith("Message sent")
    assert sent[0].channel == "websocket"
    assert sent[0].chat_id == conv
