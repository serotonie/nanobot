"""Persistent outbound messages for an independent WebSocket peer."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import re
import sqlite3
import sys
import uuid
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path

from filelock import FileLock
from loguru import logger
from websockets.exceptions import WebSocketException

from nanobot.bus.events import OutboundMessage
from nanobot.bus.outbound_events import StreamedResponseEvent
from nanobot.channels.websocket.peer import ask_peer
from nanobot.cron.session_turns import CRON_AUTOMATION_SPEC
from nanobot.runtime_admission import RuntimeAdmission
from nanobot.session.automation_spec import automation_trigger
from nanobot.webui.session_identity import is_valid_webui_chat_id, webui_session_key

_ID = re.compile(r"[a-zA-Z0-9._:-]{1,128}")
_MAX_MESSAGE_BYTES = 1024 * 1024
_MAX_PENDING = 256


class PeerOutbox:
    """Keep accepted messages until their peer turn completes or becomes uncertain."""

    def __init__(self, path: Path, *, endpoint_fingerprint: str | None = None) -> None:
        if not path.is_absolute():
            raise ValueError("Peer outbox path must be absolute")
        self.path = path
        self.endpoint_fingerprint = endpoint_fingerprint

    @contextmanager
    def _connect(self) -> Generator[sqlite3.Connection, None, None]:
        self.path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
        os.close(fd)
        db = sqlite3.connect(self.path, timeout=30)
        db.row_factory = sqlite3.Row
        try:
            with db:
                db.execute("""CREATE TABLE IF NOT EXISTS messages (
                    id TEXT PRIMARY KEY, client_id TEXT NOT NULL, chat_id TEXT NOT NULL,
                    content TEXT NOT NULL, status TEXT NOT NULL,
                    response TEXT, error TEXT, created INTEGER NOT NULL, turn_id TEXT NOT NULL
                )""")
                db.execute("""CREATE TABLE IF NOT EXISTS request_origins (
                    message_id TEXT PRIMARY KEY REFERENCES messages(id),
                    session_key TEXT NOT NULL, session_generation TEXT NOT NULL,
                    trigger_id TEXT NOT NULL, notified_status TEXT, revision INTEGER NOT NULL DEFAULT 0
                )""")
                db.execute("""CREATE TABLE IF NOT EXISTS endpoint_binding (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    fingerprint TEXT NOT NULL
                )""")
                yield db
        finally:
            db.close()

    def bind_endpoint(self, fingerprint: str) -> None:
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT fingerprint FROM endpoint_binding WHERE singleton=1").fetchone()
            if row is not None and row["fingerprint"] != fingerprint:
                pending = db.execute(
                    """SELECT 1 FROM messages LEFT JOIN request_origins ON messages.id=request_origins.message_id
                       WHERE messages.status != 'completed'
                       OR (request_origins.message_id IS NOT NULL AND
                           (request_origins.notified_status IS NULL
                            OR request_origins.notified_status != messages.status))
                       LIMIT 1""",
                ).fetchone()
                if pending:
                    raise RuntimeError("Peer destination changed while messages remain unresolved")
            db.execute(
                "INSERT OR REPLACE INTO endpoint_binding VALUES (1, ?)", (fingerprint,),
            )

    def _check_endpoint(self, db: sqlite3.Connection) -> None:
        if self.endpoint_fingerprint is not None:
            row = db.execute("SELECT fingerprint FROM endpoint_binding WHERE singleton=1").fetchone()
            if row is None or row["fingerprint"] != self.endpoint_fingerprint:
                raise RuntimeError("Peer destination changed; restart or reconfigure the request")

    def enqueue(
        self, client_id: str, chat_id: str, content: str, message_id: str | None = None,
        *, origin: tuple[str, str, str] | None = None,
    ) -> str:
        if message_id is None:
            message_id = uuid.uuid4().hex
        if (
            not _ID.fullmatch(message_id) or not 1 <= len(client_id) <= 128
            or client_id != client_id.strip() or not is_valid_webui_chat_id(chat_id)
        ):
            raise ValueError("Invalid message ID, client ID or chat ID")
        if not content.strip() or len(content.encode("utf-8")) > _MAX_MESSAGE_BYTES:
            raise ValueError("Peer message is empty or exceeds 1 MiB")
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            self._check_endpoint(db)
            existing = db.execute(
                "SELECT client_id, chat_id, content FROM messages WHERE id=?", (message_id,),
            ).fetchone()
            if existing is not None:
                previous_origin = db.execute(
                    "SELECT session_key, session_generation, trigger_id FROM request_origins WHERE message_id=?",
                    (message_id,),
                ).fetchone()
                if (existing["client_id"], existing["chat_id"], existing["content"]) != (
                    client_id, chat_id, content,
                ) or (tuple(previous_origin) if previous_origin else None) != origin:
                    raise ValueError("Message ID is already associated with different content")
                return message_id
            count = db.execute(
                "SELECT COUNT(*) FROM messages WHERE status IN ('pending', 'sending', 'unknown')",
            ).fetchone()[0]
            if count >= _MAX_PENDING:
                raise RuntimeError("Peer outbox is full; inspect pending and uncertain messages")
            db.execute(
                "INSERT INTO messages VALUES (?, ?, ?, ?, 'pending', NULL, NULL, "
                "CAST(strftime('%s','now') AS INTEGER), ?)",
                (message_id, client_id, chat_id, content, uuid.uuid4().hex),
            )
            if origin is not None:
                if any(not value for value in origin):
                    raise ValueError("Peer request origin is incomplete")
                db.execute(
                    "INSERT INTO request_origins (message_id, session_key, session_generation, trigger_id) "
                    "VALUES (?, ?, ?, ?)",
                    (message_id, *origin),
                )
        return message_id

    def get_for_session(self, message_id: str, session_key: str, generation: str) -> sqlite3.Row | None:
        if not _ID.fullmatch(message_id):
            raise ValueError("Invalid message ID")
        with self._connect() as db:
            return db.execute(
                """SELECT messages.* FROM messages JOIN request_origins
                   ON messages.id=request_origins.message_id
                   WHERE messages.id=? AND request_origins.session_key=?
                   AND request_origins.session_generation=?""",
                (message_id, session_key, generation),
            ).fetchone()

    def pending_notifications(self) -> list[sqlite3.Row]:
        with self._connect() as db:
            return db.execute(
                """SELECT messages.id, messages.status, messages.response, messages.error,
                          request_origins.trigger_id, request_origins.revision
                   FROM messages JOIN request_origins ON messages.id=request_origins.message_id
                   WHERE messages.status IN ('completed', 'unknown')
                   AND (request_origins.notified_status IS NULL
                        OR request_origins.notified_status != messages.status)
                   ORDER BY messages.rowid""",
            ).fetchall()

    def mark_notified(self, message_id: str, status: str, revision: int) -> None:
        with self._connect() as db:
            db.execute(
                "UPDATE request_origins SET notified_status=? WHERE message_id=? AND revision=?",
                (status, message_id, revision),
            )

    def next_pending(self) -> sqlite3.Row | None:
        with self._connect() as db:
            return db.execute(
                """SELECT * FROM messages AS current WHERE status='pending'
                   AND NOT EXISTS (
                       SELECT 1 FROM messages AS older
                       WHERE older.chat_id=current.chat_id AND older.client_id=current.client_id
                       AND older.rowid<current.rowid AND older.status IN ('sending', 'unknown')
                   ) ORDER BY rowid LIMIT 1""",
            ).fetchone()

    def begin_send(self, message_id: str) -> None:
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            self._check_endpoint(db)
            changed = db.execute(
                "UPDATE messages SET status='sending', error=NULL WHERE id=? AND status='pending'", (message_id,),
            ).rowcount
        if changed != 1:
            raise RuntimeError("Peer message is no longer pending")

    def defer(self, message_id: str, error: str) -> None:
        with self._connect() as db:
            db.execute(
                "UPDATE messages SET error=? WHERE id=? AND status='pending'", (error, message_id),
            )

    def finish(self, message_id: str, status: str, *, response: str | None = None, error: str | None = None) -> None:
        if status not in {"completed", "unknown"}:
            raise ValueError("Invalid peer message outcome")
        with self._connect() as db:
            changed = db.execute(
                "UPDATE messages SET status=?, response=?, error=? WHERE id=? AND status='sending'",
                (status, response, error, message_id),
            ).rowcount
        if changed != 1:
            raise RuntimeError("Peer message was not being sent")

    def recover(self) -> int:
        with self._connect() as db:
            return db.execute(
                "UPDATE messages SET status='unknown', error='interrupted' WHERE status='sending'",
            ).rowcount

    def get(self, message_id: str) -> sqlite3.Row | None:
        if not _ID.fullmatch(message_id):
            raise ValueError("Invalid message ID")
        with self._connect() as db:
            return db.execute("SELECT * FROM messages WHERE id=?", (message_id,)).fetchone()

    def list_unresolved(self) -> list[sqlite3.Row]:
        with self._connect() as db:
            return db.execute(
                "SELECT id, turn_id, status, error FROM messages WHERE status!='completed' ORDER BY rowid",
            ).fetchall()

    def resolve(self, message_id: str, *, retry: bool) -> None:
        if not _ID.fullmatch(message_id):
            raise ValueError("Invalid message ID")
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            changed = db.execute(
                "UPDATE messages SET status=?, error=NULL WHERE id=? AND status='unknown'",
                ("pending" if retry else "completed", message_id),
            ).rowcount
            if changed == 1:
                db.execute(
                    "UPDATE request_origins SET revision=revision+1, notified_status=NULL WHERE message_id=?",
                    (message_id,),
                )
        if changed != 1:
            raise ValueError("Peer message is not uncertain")


class PeerAutomationForwarder:
    """Forward completed automation output from one local conversation to a peer."""

    def __init__(self, outbox: PeerOutbox, source_chat: str, client_id: str, chat_id: str) -> None:
        if (
            not is_valid_webui_chat_id(source_chat)
            or not is_valid_webui_chat_id(chat_id)
            or not 1 <= len(client_id) <= 128
            or client_id != client_id.strip()
        ):
            raise ValueError("Invalid peer automation source or destination")
        self.outbox = outbox
        self.source_chat = source_chat
        self.client_id = client_id
        self.chat_id = chat_id

    def cron(self, msg: OutboundMessage) -> None:
        trigger = automation_trigger(msg.metadata, CRON_AUTOMATION_SPEC)
        if (
            msg.channel != "websocket" or msg.chat_id != self.source_chat
            or msg.delivery is None or msg.delivery.session_key != webui_session_key(self.source_chat)
            or trigger is None or trigger.get("run_id") != msg.delivery.run_id
            or (msg.event is not None and not isinstance(msg.event, StreamedResponseEvent))
            or not msg.content.strip()
        ):
            return
        identity = hashlib.sha256(
            (msg.delivery.run_id + "\0" + msg.content).encode("utf-8"),
        ).hexdigest()
        self.outbox.enqueue(self.client_id, self.chat_id, msg.content, f"cron:{identity}")

    def heartbeat(self, msg: OutboundMessage) -> None:
        if msg.channel == "websocket" and msg.chat_id == self.source_chat and msg.content.strip():
            self.outbox.enqueue(self.client_id, self.chat_id, msg.content)


async def run_peer_outbox(
    outbox: PeerOutbox, *, url: str, token_file: Path, admission: RuntimeAdmission,
    retry_seconds: float = 30,
    notify: Callable[[], None] | None = None,
) -> None:
    """Run one worker; an interrupted submitted message is never retried automatically."""
    if not url or not str(token_file):
        raise ValueError("Peer URL and token file are required")
    outbox.path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    lock = FileLock(str(outbox.path) + ".worker.lock", timeout=0)
    with lock:
        recovered = outbox.recover()
        if recovered:
            logger.warning("Peer outbox: {} interrupted message(s) require inspection", recovered)
        while True:
            await admission.wait_until_open()
            delay = False
            with admission.activity():
                if notify is not None:
                    notify()
                item = outbox.next_pending()
                if item is not None:
                    message_id = str(item["id"])
                    submitted = False

                    def before_send() -> None:
                        nonlocal submitted
                        outbox.begin_send(message_id)
                        submitted = True

                    try:
                        token = token_file.read_text(encoding="utf-8").strip()
                        response = await ask_peer(
                            url, token, str(item["client_id"]), str(item["chat_id"]),
                            str(item["content"]), before_send=before_send, turn_id=str(item["turn_id"]),
                        )
                    except asyncio.CancelledError:
                        if submitted:
                            outbox.finish(message_id, "unknown", error="interrupted")
                        raise
                    except (OSError, ValueError, RuntimeError, TimeoutError, WebSocketException) as exc:
                        if submitted:
                            outbox.finish(message_id, "unknown", error=type(exc).__name__)
                            logger.warning("Peer message {} has an uncertain outcome", message_id)
                        else:
                            outbox.defer(message_id, type(exc).__name__)
                            logger.warning("Peer message {} deferred: {}", message_id, type(exc).__name__)
                        delay = True
                    else:
                        outbox.finish(message_id, "completed", response=response)
                        logger.info("Peer message {} completed", message_id)
                else:
                    delay = True
            if delay:
                await asyncio.sleep(retry_seconds)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="action", required=True)
    enqueue = subcommands.add_parser("enqueue")
    enqueue.add_argument("--client-id", required=True)
    enqueue.add_argument("--chat-id", required=True)
    enqueue.add_argument("--id")
    status = subcommands.add_parser("status")
    status.add_argument("id")
    subcommands.add_parser("list")
    resolve = subcommands.add_parser("resolve")
    resolve.add_argument("id")
    resolve.add_argument("outcome", choices=("delivered", "retry"))
    resolve.add_argument("--acknowledge-duplicate-risk", action="store_true")
    args = parser.parse_args()
    try:
        path = os.environ.get("NANOBOT_PEER_OUTBOX", "")
        if not path:
            raise ValueError("NANOBOT_PEER_OUTBOX is required")
        outbox = PeerOutbox(Path(path))
        if args.action == "enqueue":
            message_id = outbox.enqueue(args.client_id, args.chat_id, sys.stdin.read(), args.id)
            print(json.dumps({"id": message_id, "status": "accepted"}))
        elif args.action == "status":
            item = outbox.get(args.id)
            if item is None:
                raise ValueError("Peer message not found")
            print(json.dumps({
                "id": item["id"], "turn_id": item["turn_id"], "status": item["status"],
                "response": item["response"], "error": item["error"],
            }, ensure_ascii=False))
        elif args.action == "list":
            print(json.dumps([dict(item) for item in outbox.list_unresolved()]))
        else:
            if args.outcome == "retry" and not args.acknowledge_duplicate_risk:
                raise ValueError("Retry requires --acknowledge-duplicate-risk")
            outbox.resolve(args.id, retry=args.outcome == "retry")
            print(json.dumps({"id": args.id, "status": args.outcome}))
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
        print(f"Peer outbox failed ({type(exc).__name__}): {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
