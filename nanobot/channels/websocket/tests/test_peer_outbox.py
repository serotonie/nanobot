import asyncio
import json
import socket
import tempfile
import unittest
from pathlib import Path

from websockets.asyncio.server import serve

from nanobot.channels.websocket.peer_outbox import PeerOutbox, run_peer_outbox
from nanobot.runtime_admission import RuntimeAdmission


class PeerOutboxTests(unittest.IsolatedAsyncioTestCase):
    async def test_idempotency_and_interrupted_send(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "outbox.sqlite3"
            outbox = PeerOutbox(path)
            self.assertEqual(outbox.enqueue("coach", "chat", "hello", "one"), "one")
            self.assertEqual(PeerOutbox(path).enqueue("coach", "chat", "hello", "one"), "one")
            with self.assertRaises(ValueError):
                outbox.enqueue("coach", "chat", "different", "one")
            outbox.begin_send("one")
            self.assertEqual(PeerOutbox(path).recover(), 1)
            self.assertEqual(outbox.get("one")["status"], "unknown")
            self.assertIsNone(outbox.next_pending())
            outbox.enqueue("coach", "chat", "later", "two")
            self.assertIsNone(outbox.next_pending())
            outbox.resolve("one", retry=False)
            self.assertEqual(outbox.next_pending()["id"], "two")

    async def test_offline_peer_is_retried_and_success_is_persisted(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            token = root / "token"
            token.write_text("test-token")
            outbox = PeerOutbox(root / "outbox.sqlite3")
            outbox.enqueue("coach", "chat", "hello", "one")
            listener_socket = socket.socket()
            listener_socket.bind(("127.0.0.1", 0))
            port = listener_socket.getsockname()[1]
            worker = asyncio.create_task(run_peer_outbox(
                outbox, url=f"ws://127.0.0.1:{port}/", token_file=token,
                admission=RuntimeAdmission(), retry_seconds=0.05,
            ))
            requests = []

            async def handler(connection):
                await connection.send(json.dumps({"event": "ready"}))
                await connection.recv()
                request = json.loads(await connection.recv())
                requests.append(request)
                await connection.send(json.dumps({
                    "event": "message", "chat_id": request["chat_id"],
                    "turn_id": request["turn_id"], "text": "acknowledged",
                }))
                await connection.send(json.dumps({
                    "event": "turn_end", "chat_id": request["chat_id"],
                    "turn_id": request["turn_id"], "outcome": "completed",
                }))

            try:
                await asyncio.sleep(0.15)
                self.assertEqual(outbox.get("one")["status"], "pending")
                async with serve(handler, sock=listener_socket):
                    async with asyncio.timeout(5):
                        while outbox.get("one")["status"] != "completed":
                            await asyncio.sleep(0.02)
                    self.assertEqual(outbox.get("one")["response"], "acknowledged")
                    self.assertEqual(len(requests), 1)
                    self.assertEqual(requests[0]["turn_id"], outbox.get("one")["turn_id"])
            finally:
                worker.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await worker
                listener_socket.close()

    async def test_disconnect_after_submission_is_not_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            token = root / "token"
            token.write_text("test-token")
            outbox = PeerOutbox(root / "outbox.sqlite3")
            outbox.enqueue("coach", "chat", "hello", "one")
            received = []

            async def handler(connection):
                await connection.send(json.dumps({"event": "ready"}))
                await connection.recv()
                received.append(json.loads(await connection.recv()))
                await connection.close()

            async with serve(handler, "127.0.0.1", 0) as listener:
                port = listener.sockets[0].getsockname()[1]
                worker = asyncio.create_task(run_peer_outbox(
                    outbox, url=f"ws://127.0.0.1:{port}/", token_file=token,
                    admission=RuntimeAdmission(), retry_seconds=0.05,
                ))
                try:
                    async with asyncio.timeout(5):
                        while outbox.get("one")["status"] != "unknown":
                            await asyncio.sleep(0.02)
                    await asyncio.sleep(0.15)
                    self.assertEqual(len(received), 1)
                    self.assertIsNone(outbox.next_pending())
                finally:
                    worker.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await worker
