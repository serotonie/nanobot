import asyncio
import json
import socket
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from websockets.asyncio.server import serve

from nanobot.bus.delivery import DeliveryRequest
from nanobot.bus.events import OutboundMessage
from nanobot.bus.outbound_events import ProgressEvent, StreamedResponseEvent
from nanobot.channels.websocket.peer_outbox import (
    PeerAutomationForwarder,
    PeerOutbox,
    run_peer_outbox,
)
from nanobot.cron.session_turns import CRON_TRIGGER_META
from nanobot.runtime_admission import RuntimeAdmission


class PeerOutboxTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_bound_cron_result_is_forwarded(self):
        from agent.session_helpers import make_agent_loop

        from nanobot.bus.queue import MessageBus
        from nanobot.cron.bound_runner import run_bound_cron_job
        from nanobot.cron.service import CronService
        from nanobot.cron.types import CronSchedule
        from nanobot.providers.base import GenerationSettings, LLMResponse
        from nanobot.session.manager import SessionManager

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bus = MessageBus()
            outbox = PeerOutbox(root / "peer.sqlite3")
            forwarder = PeerAutomationForwarder(outbox, "source", "coach", "destination")
            def prepare(msg):
                forwarder.cron(msg)
                return msg
            bus.prepare_outbound = prepare
            sessions = SessionManager(root)
            cron = CronService(root / "cron" / "jobs.json")
            job = cron.add_job(
                "Reminder", CronSchedule(kind="every", every_ms=86400000), "Reminder",
                session_key="websocket:source", origin_channel="websocket", origin_chat_id="source",
            )
            provider = MagicMock(aclose=AsyncMock())
            provider.get_default_model.return_value = "test-model"
            provider.generation = GenerationSettings(max_tokens=100)
            provider.can_resume_conversation_state.return_value = False
            provider.estimate_prompt_tokens.return_value = (100, "test")
            provider.chat_stream_with_retry = AsyncMock(return_value=LLMResponse(content="Important reminder"))
            agent = make_agent_loop(bus=bus, provider=provider, workspace=root, model="test-model",
                                    session_manager=sessions, cron_service=cron)
            try:
                await asyncio.wait_for(run_bound_cron_job(job, agent=agent, cron=cron), timeout=20)
                self.assertEqual(outbox.next_pending()["content"], "Important reminder")
            finally:
                await agent.aclose()
                await sessions.state.aclose()

    async def test_forward_scheduled_results_only_for_the_configured_session(self):
        with tempfile.TemporaryDirectory() as directory:
            outbox = PeerOutbox(Path(directory) / "outbox.sqlite3")
            forwarder = PeerAutomationForwarder(outbox, "source", "coach", "destination")
            message = OutboundMessage(
                channel="websocket", chat_id="source", content="result",
                metadata={CRON_TRIGGER_META: {"run_id": "run"}},
                delivery=DeliveryRequest("run", "websocket:source", None),
            )
            forwarder.cron(replace(message, chat_id="other"))
            forwarder.cron(replace(message, metadata={}))
            forwarder.cron(replace(message, event=ProgressEvent()))
            self.assertIsNone(outbox.next_pending())
            forwarder.cron(message)
            forwarder.cron(replace(message, event=StreamedResponseEvent()))
            self.assertEqual(len(outbox.list_unresolved()), 1)
            item = outbox.next_pending()
            self.assertEqual((item["client_id"], item["chat_id"], item["content"]),
                             ("coach", "destination", "result"))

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
                    outbox.resolve("one", retry=True)
                    async with asyncio.timeout(5):
                        while len(received) < 2:
                            await asyncio.sleep(0.02)
                    self.assertEqual(received[0]["turn_id"], received[1]["turn_id"])
                finally:
                    worker.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await worker
