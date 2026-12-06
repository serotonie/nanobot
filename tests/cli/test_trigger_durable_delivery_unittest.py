import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from nanobot.agent.loop import AgentLoop
from nanobot.bus.delivery import DELIVERY_RUN_META, DeliveryRequest
from nanobot.bus.events import OutboundMessage
from nanobot.bus.queue import MessageBus
from nanobot.channels.outbox import DeliveryOutbox
from nanobot.providers.base import GenerationSettings, LLMResponse
from nanobot.triggers.local_runner import _run_delivery
from nanobot.triggers.local_session_turns import LOCAL_TRIGGER_DURABLE_DELIVERY
from nanobot.triggers.local_store import LocalTriggerStore


class TriggerDurableDeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_peer_signal_remains_queued_during_long_outage(self):
        with tempfile.TemporaryDirectory() as directory:
            outbox = DeliveryOutbox(Path(directory) / "outbox.sqlite3")
            peer = OutboundMessage(
                channel="signal", chat_id="private", content="important",
                delivery=DeliveryRequest("peer:chat:turn", "websocket:chat", None),
            )
            ordinary = OutboundMessage(
                channel="signal", chat_id="private", content="ordinary",
                delivery=DeliveryRequest("cron:turn", "websocket:chat", None),
            )
            with patch("nanobot.channels.outbox.time.time", return_value=1000):
                outbox.record(peer)
                outbox.record(ordinary)
            with patch("nanobot.channels.outbox.time.time", return_value=1000 + 7200):
                restored = outbox.ready()
            self.assertEqual([msg.content for msg in restored], ["important"])

    async def test_real_agent_turn_records_final_signal_response(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = LocalTriggerStore(root)
            trigger = store.create(
                name="coach", channel="signal", chat_id="private",
                session_key="signal:private",
                origin_metadata={LOCAL_TRIGGER_DURABLE_DELIVERY: True},
            )
            queued = store.enqueue(trigger.id, "Coach initiative")
            delivery = store.claim_deliveries()[0]
            outbox = DeliveryOutbox(root / "delivery" / "outbox.sqlite3")
            bus = MessageBus()
            bus.outbound_recorder = outbox.record
            provider = MagicMock(aclose=AsyncMock())
            provider.get_default_model.return_value = "test-model"
            provider.generation = GenerationSettings(max_tokens=100)
            provider.can_resume_conversation_state.return_value = False
            provider.estimate_prompt_tokens.return_value = (100, "test")
            provider.chat_stream_with_retry = AsyncMock(return_value=LLMResponse(content="Nestor response"))
            agent = AgentLoop(bus=bus, provider=provider, workspace=root, model="test-model")
            agent.tools.get_definitions = MagicMock(return_value=[])
            worker = asyncio.create_task(agent.run())
            try:
                await asyncio.wait_for(_run_delivery(
                    store, delivery, submit_turn=agent.submit_local_trigger_turn,
                    is_channel_enabled=lambda _: True,
                ), timeout=15)
                run = json.loads((store.runs_dir / f"{queued.id}.json").read_text())
                self.assertEqual(run["status"], "ok")
                self.assertEqual(run["response"], "Nestor response")
                restored = DeliveryOutbox(outbox.path).ready()
                self.assertEqual(len(restored), 1)
                self.assertEqual(restored[0].delivery.run_id, queued.id)
                self.assertEqual(restored[0].content, "Nestor response")
            finally:
                agent.stop()
                await asyncio.wait_for(worker, timeout=5)
                await agent.aclose()

    async def test_opt_in_records_signal_output_before_trigger_completes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = LocalTriggerStore(root)
            trigger = store.create(
                name="coach", channel="signal", chat_id="private",
                session_key="signal:private",
                origin_metadata={LOCAL_TRIGGER_DURABLE_DELIVERY: True},
            )
            queued = store.enqueue(trigger.id, "Coach initiative")
            delivery = store.claim_deliveries()[0]
            outbox = DeliveryOutbox(root / "delivery" / "outbox.sqlite3")
            bus = MessageBus()
            bus.outbound_recorder = outbox.record

            async def submit(incoming):
                self.assertEqual(incoming.metadata[DELIVERY_RUN_META], queued.id)
                self.assertTrue(incoming.metadata[LOCAL_TRIGGER_DURABLE_DELIVERY])
                response = OutboundMessage(
                    channel="signal", chat_id="private", content="Nestor response",
                    metadata={"_stop_reason": "completed"},
                    delivery=DeliveryRequest.from_context(
                        incoming.metadata, incoming.session_key, "generation",
                    ),
                )
                await bus.publish_outbound(response)
                return response

            await _run_delivery(store, delivery, submit_turn=submit, is_channel_enabled=lambda _: True)
            restored = DeliveryOutbox(outbox.path).ready()
            self.assertEqual(len(restored), 1)
            self.assertEqual(restored[0].delivery.run_id, queued.id)
            self.assertEqual(restored[0].content, "Nestor response")

    async def test_other_local_triggers_remain_unchanged(self):
        with tempfile.TemporaryDirectory() as directory:
            store = LocalTriggerStore(Path(directory))
            trigger = store.create(
                name="ordinary", channel="signal", chat_id="private", session_key="signal:private",
            )
            store.enqueue(trigger.id, "Regular trigger")
            delivery = store.claim_deliveries()[0]

            async def submit(incoming):
                self.assertNotIn(DELIVERY_RUN_META, incoming.metadata)
                return None

            await _run_delivery(store, delivery, submit_turn=submit, is_channel_enabled=lambda _: True)

    async def test_failed_response_does_not_report_success(self):
        with tempfile.TemporaryDirectory() as directory:
            store = LocalTriggerStore(Path(directory))
            trigger = store.create(
                name="coach", channel="signal", chat_id="private", session_key="signal:private",
                origin_metadata={LOCAL_TRIGGER_DURABLE_DELIVERY: True},
            )
            queued = store.enqueue(trigger.id, "Coach initiative")
            delivery = store.claim_deliveries()[0]

            async def submit(incoming):
                return OutboundMessage(
                    channel="signal", chat_id="private", content="An error occurred",
                    metadata={"_stop_reason": "error"},
                )

            await _run_delivery(store, delivery, submit_turn=submit, is_channel_enabled=lambda _: True)
            run = json.loads((store.runs_dir / f"{queued.id}.json").read_text())
            self.assertEqual(run["status"], "error")


if __name__ == "__main__":
    unittest.main()
