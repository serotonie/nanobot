import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from nanobot.bus.events import OutboundMessage
from nanobot.bus.queue import MessageBus
from nanobot.channels.websocket.peer_outbox import PeerAutomationForwarder, PeerOutbox
from nanobot.cli.gateway_runtime import _deliver_to_channel
from nanobot.session.manager import SessionManager
from nanobot.session.sqlite_store import SessionConflictError


class HeartbeatDeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.sessions = SessionManager(Path(self.directory.name))
        self.bus = MessageBus()
        self.session = await self.sessions.state.get_header("websocket:coach")

    async def asyncTearDown(self):
        await self.sessions.state.aclose()
        self.directory.cleanup()

    async def deliver(self):
        await _deliver_to_channel(
            OutboundMessage(channel="websocket", chat_id="coach", content="Heartbeat"),
            bus=self.bus, session_manager=self.sessions, record=True,
            session_key=self.session.key, session_generation=self.session.generation,
            durable_webui_heartbeat=True,
        )

    async def test_history_is_persisted_before_outbound_publication(self):
        await self.deliver()
        facts = await self.sessions.state.project_history(
            self.session.key, lambda history: history.all_facts(),
        )
        self.assertEqual(len(facts), 1)
        self.assertEqual(facts[0].content["text"], "Heartbeat")
        self.assertEqual(facts[0].content["source"], {"kind": "heartbeat"})
        self.assertEqual((await self.sessions.state.read(self.session.key)).messages[-1]["content"], "Heartbeat")
        self.assertEqual(self.bus.outbound_size, 1)

    async def test_heartbeat_can_be_queued_for_a_peer(self):
        outbox = PeerOutbox(Path(self.directory.name) / "peer.sqlite3")
        forwarder = PeerAutomationForwarder(outbox, "coach", "caller", "peer")
        await _deliver_to_channel(
            OutboundMessage(channel="websocket", chat_id="coach", content="Heartbeat"),
            bus=self.bus, session_manager=self.sessions, record=True,
            session_key=self.session.key, session_generation=self.session.generation,
            durable_webui_heartbeat=True, forward_heartbeat=forwarder.heartbeat,
        )
        self.assertEqual(outbox.next_pending()["content"], "Heartbeat")

    async def test_peer_queue_failure_prevents_heartbeat_publication(self):
        with patch("nanobot.channels.websocket.peer_outbox.PeerOutbox.enqueue", side_effect=OSError("disk full")):
            forwarder = PeerAutomationForwarder(
                PeerOutbox(Path(self.directory.name) / "peer.sqlite3"), "coach", "caller", "peer",
            )
            with self.assertRaisesRegex(OSError, "disk full"):
                await _deliver_to_channel(
                    OutboundMessage(channel="websocket", chat_id="coach", content="Heartbeat"),
                    bus=self.bus, session_manager=self.sessions, record=True,
                    session_key=self.session.key, session_generation=self.session.generation,
                    durable_webui_heartbeat=True, forward_heartbeat=forwarder.heartbeat,
                )
        self.assertEqual(self.bus.outbound_size, 0)

    async def test_history_failure_rolls_back_delivery_and_does_not_send(self):
        with patch.object(self.sessions.state._store, "append_history", side_effect=OSError("disk full")):
            with self.assertRaisesRegex(OSError, "disk full"):
                await self.deliver()
        self.assertEqual((await self.sessions.state.read(self.session.key)).messages, [])
        self.assertEqual(
            await self.sessions.state.project_history(self.session.key, lambda history: history.all_facts()), [],
        )
        self.assertEqual(self.bus.outbound_size, 0)

    async def test_session_failure_rolls_back_history_and_does_not_send(self):
        with patch.object(self.sessions.state, "_commit", side_effect=OSError("disk full")):
            with self.assertRaisesRegex(OSError, "disk full"):
                await self.deliver()
        self.assertEqual((await self.sessions.state.read(self.session.key)).messages, [])
        self.assertEqual(
            await self.sessions.state.project_history(self.session.key, lambda history: history.all_facts()), [],
        )
        self.assertEqual(self.bus.outbound_size, 0)

    async def test_replaced_session_does_not_receive_heartbeat(self):
        await self.sessions.state.reset(self.session.key)
        with self.assertRaises(SessionConflictError):
            await self.deliver()
        self.assertEqual(self.bus.outbound_size, 0)


if __name__ == "__main__":
    unittest.main()
