"""Send a message to another Nanobot's WebSocket channel."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import cast
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import WebSocketException


def _decode_event(raw: str | bytes) -> dict[str, object]:
    value: object = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("Invalid peer event")
    return cast(dict[str, object], value)


async def receive_response(socket: ClientConnection, chat_id: str, turn_id: str) -> str:
    parts: list[str] = []
    streams: dict[str, int] = {}
    async for raw in socket:
        event = _decode_event(raw)
        if event.get("event") == "error" and event.get("turn_id") in (None, turn_id):
            raise RuntimeError(f"Peer rejected request: {event.get('detail', 'unknown error')}")
        if event.get("chat_id") != chat_id or event.get("turn_id") != turn_id:
            continue
        kind = event.get("event")
        if kind == "delta" or kind == "stream_end":
            stream_id = event.get("stream_id", "")
            text = event.get("text")
            if not isinstance(stream_id, str):
                raise ValueError("Invalid peer stream ID")
            if not isinstance(text, str):
                continue
            if stream_id not in streams:
                streams[stream_id] = len(parts)
                parts.append("")
            if kind == "delta":
                parts[streams[stream_id]] += text
            else:
                parts[streams[stream_id]] = text
        elif kind == "message" and not event.get("kind"):
            text = event.get("text")
            if isinstance(text, str) and text:
                parts.append(text)
        elif kind == "turn_end":
            if event.get("outcome", "completed") != "completed":
                raise RuntimeError("Peer did not complete the request")
            answer = "\n".join(filter(None, parts)).strip()
            if not answer:
                raise RuntimeError("Peer returned an empty response")
            return answer
    raise ConnectionError("Peer disconnected before completing the request")


async def ask_peer(
    url: str, token: str, client_id: str, chat_id: str, message: str, *, timeout: float = 600,
    before_send: Callable[[], None] | None = None,
    turn_id: str | None = None,
) -> str:
    if not all(value.strip() for value in (url, token, client_id, chat_id, message)):
        raise ValueError("Peer URL, token, client ID, chat ID and message are required")
    parsed = urlsplit(url)
    if parsed.scheme not in {"ws", "wss"} or not parsed.hostname or parsed.fragment or parsed.username:
        raise ValueError("Invalid peer WebSocket URL")
    query = parse_qsl(parsed.query, keep_blank_values=True)
    if any(key in {"client_id", "token"} for key, _ in query):
        raise ValueError("Peer URL must not contain client_id or token parameters")
    query.extend((("client_id", client_id), ("token", token)))
    uri = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(query), ""))
    if turn_id is None:
        turn_id = uuid.uuid4().hex
    elif re.fullmatch(r"[0-9a-f]{32}", turn_id) is None:
        raise ValueError("Invalid peer turn ID")
    async with connect(uri, open_timeout=10, close_timeout=5) as socket:
        ready = _decode_event(await asyncio.wait_for(socket.recv(), timeout=10))
        if ready.get("event") != "ready":
            raise RuntimeError("Peer did not send a ready event")
        await socket.send(json.dumps({"type": "attach", "chat_id": chat_id}))
        if before_send is not None:
            before_send()
        await socket.send(json.dumps({
            "type": "message",
            "chat_id": chat_id,
            "turn_id": turn_id,
            "content": message,
            "webui": True,
        }, ensure_ascii=False))
        return await asyncio.wait_for(receive_response(socket, chat_id, turn_id), timeout)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client-id", required=True, help="Caller identity allowed by the peer")
    parser.add_argument("--chat-id", required=True, help="Stable conversation ID on the peer")
    parser.add_argument("--timeout", type=float, default=600, help="Response timeout in seconds")
    args = parser.parse_args()
    try:
        url = os.environ.get("NANOBOT_PEER_URL", "")
        token_path = os.environ.get("NANOBOT_PEER_TOKEN_FILE", "")
        if not token_path:
            raise ValueError("NANOBOT_PEER_TOKEN_FILE is required")
        if not 0 < args.timeout <= 3600:
            raise ValueError("Timeout must be between 0 and 3600 seconds")
        token = Path(token_path).read_text(encoding="utf-8").strip()
        answer = asyncio.run(ask_peer(url, token, args.client_id, args.chat_id, sys.stdin.read(), timeout=args.timeout))
        print(answer)
    except (OSError, ValueError, RuntimeError, asyncio.TimeoutError, WebSocketException) as exc:
        print(f"Peer request failed ({type(exc).__name__}); check the peer and its logs.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
