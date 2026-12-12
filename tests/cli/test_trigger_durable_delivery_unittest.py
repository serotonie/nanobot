import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from agent.session_helpers import make_agent_loop

from nanobot.bus.delivery import DELIVERY_RUN_META, DeliveryRequest
from nanobot.bus.events import InboundMessage, OutboundMessage
from nanobot.bus.queue import MessageBus
from nanobot.channels.outbox import DeliveryOutbox
from nanobot.providers.base import GenerationSettings, LLMResponse, ToolCallRequest
from nanobot.session.history_visibility import is_hidden_history_message
from nanobot.triggers.local_runner import _run_delivery
from nanobot.triggers.local_session_turns import LOCAL_TRIGGER_DURABLE_DELIVERY
from nanobot.triggers.local_store import LocalTriggerStore


def _record_outbound(bus: MessageBus, outbox: DeliveryOutbox) -> None:
    def prepare(message: OutboundMessage) -> OutboundMessage:
        outbox.record(message)
        return message

    bus.prepare_outbound = prepare


class TriggerDurableDeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def _run_agent_trigger(self, content: str, *, allow_silent: bool, tool_progress: bool = False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = LocalTriggerStore(root)
            trigger = store.create(
                name="watch", channel="signal", chat_id="private",
                session_key="signal:private", allow_silent_completion=allow_silent,
                origin_metadata={LOCAL_TRIGGER_DURABLE_DELIVERY: True, "_wants_stream": allow_silent},
            )
            queued = store.enqueue(trigger.id, "Check the event")
            delivery = store.claim_deliveries()[0]
            outbox = DeliveryOutbox(root / "delivery" / "outbox.sqlite3")
            bus = MessageBus()
            _record_outbound(bus, outbox)
            provider = MagicMock(aclose=AsyncMock())
            provider.get_default_model.return_value = "test-model"
            provider.generation = GenerationSettings(max_tokens=100)
            provider.can_resume_conversation_state.return_value = False
            provider.estimate_prompt_tokens.return_value = (100, "test")

            async def chat(**kwargs):
                if tool_progress and provider.chat_stream_with_retry.await_count == 1:
                    return LLMResponse(
                        content="Working on the event",
                        tool_calls=[ToolCallRequest(id="read", name="list_dir", arguments={})],
                        finish_reason="tool_calls",
                    )
                if callback := kwargs.get("on_content_delta"):
                    await callback(content)
                return LLMResponse(content=content)

            provider.chat_stream_with_retry = AsyncMock(side_effect=chat)
            agent = make_agent_loop(bus=bus, provider=provider, workspace=root, model="test-model")
            agent.tools.get_definitions = MagicMock(return_value=[])
            if tool_progress:
                agent.tools.execute = AsyncMock(return_value="ok")
            worker = asyncio.create_task(agent.run())
            try:
                await asyncio.wait_for(_run_delivery(
                    store, delivery, submit_turn=agent.submit_automation_turn,
                    is_channel_enabled=lambda _: True,
                ), timeout=15)
                run = json.loads((store.runs_dir / f"{queued.id}.json").read_text())
                session = await agent.sessions.state.read("signal:private")
                assert session is not None
                messages = list(session.messages)
                outbound = []
                while bus.outbound_size:
                    outbound.append(await bus.consume_outbound())
                return run, DeliveryOutbox(outbox.path).ready(), messages, outbound
            finally:
                agent.stop()
                await asyncio.wait_for(worker, timeout=5)
                await agent.aclose()

    async def test_explicit_silent_completion_is_recorded_without_delivery(self):
        run, deliveries, messages, outbound = await self._run_agent_trigger(
            "NO_REPLY", allow_silent=True, tool_progress=True,
        )
        self.assertEqual(run["status"], "ok")
        self.assertTrue(run["silent"])
        self.assertEqual(run["response"], "")
        self.assertEqual(deliveries, [])
        self.assertFalse(any("NO_REPLY" in msg.content or "Working on the event" in msg.content for msg in outbound))
        self.assertTrue(any(
            message.get("content") == "NO_REPLY" and is_hidden_history_message(message)
            for message in messages
        ))

    async def test_silent_opt_in_still_delivers_an_actionable_response(self):
        run, deliveries, _, _ = await self._run_agent_trigger("Action needed", allow_silent=True)
        self.assertEqual(run["status"], "ok")
        self.assertNotIn("silent", run)
        self.assertEqual([item.content for item in deliveries], ["Action needed"])

    async def test_empty_model_response_is_not_a_silent_success(self):
        run, _, _, _ = await self._run_agent_trigger("", allow_silent=True)
        self.assertEqual(run["status"], "error")
        self.assertNotIn("silent", run)

    async def test_marker_remains_a_normal_reply_without_opt_in(self):
        run, deliveries, _, _ = await self._run_agent_trigger("NO_REPLY", allow_silent=False)
        self.assertEqual(run["status"], "ok")
        self.assertEqual([item.content for item in deliveries], ["NO_REPLY"])

    async def test_user_message_during_silent_trigger_gets_its_own_reply(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = LocalTriggerStore(root)
            trigger = store.create(
                name="watch", channel="signal", chat_id="private", session_key="signal:private",
                allow_silent_completion=True,
                origin_metadata={LOCAL_TRIGGER_DURABLE_DELIVERY: True},
            )
            queued = store.enqueue(trigger.id, "Check the event")
            delivery = store.claim_deliveries()[0]
            bus = MessageBus()
            provider = MagicMock(aclose=AsyncMock())
            provider.get_default_model.return_value = "test-model"
            provider.generation = GenerationSettings(max_tokens=100)
            provider.can_resume_conversation_state.return_value = False
            provider.estimate_prompt_tokens.return_value = (100, "test")
            entered = asyncio.Event()
            resume = asyncio.Event()

            async def chat(**kwargs):
                if not entered.is_set():
                    entered.set()
                    await resume.wait()
                    return LLMResponse(content="NO_REPLY")
                return LLMResponse(content="Answer to the user")

            provider.chat_stream_with_retry = AsyncMock(side_effect=chat)
            agent = make_agent_loop(bus=bus, provider=provider, workspace=root, model="test-model")
            agent.tools.get_definitions = MagicMock(return_value=[])
            worker = asyncio.create_task(agent.run())
            trigger_task = asyncio.create_task(_run_delivery(
                store, delivery, submit_turn=agent.submit_automation_turn,
                is_channel_enabled=lambda _: True,
            ))
            try:
                await asyncio.wait_for(entered.wait(), timeout=10)
                await bus.publish_inbound(InboundMessage(
                    channel="signal", sender_id="user", chat_id="private", content="Hello",
                ))
                await asyncio.sleep(0.1)
                resume.set()
                await asyncio.wait_for(trigger_task, timeout=10)
                while True:
                    response = await asyncio.wait_for(bus.consume_outbound(), timeout=10)
                    if response.content == "Answer to the user":
                        break
                run = json.loads((store.runs_dir / f"{queued.id}.json").read_text())
                self.assertEqual(run["status"], "ok")
                self.assertTrue(run["silent"])
                self.assertEqual(provider.chat_stream_with_retry.await_count, 2)
            finally:
                resume.set()
                agent.stop()
                await asyncio.wait_for(worker, timeout=5)
                await agent.aclose()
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
            _record_outbound(bus, outbox)
            provider = MagicMock(aclose=AsyncMock())
            provider.get_default_model.return_value = "test-model"
            provider.generation = GenerationSettings(max_tokens=100)
            provider.can_resume_conversation_state.return_value = False
            provider.estimate_prompt_tokens.return_value = (100, "test")
            provider.chat_stream_with_retry = AsyncMock(return_value=LLMResponse(content="Nestor response"))
            agent = make_agent_loop(bus=bus, provider=provider, workspace=root, model="test-model")
            agent.tools.get_definitions = MagicMock(return_value=[])
            worker = asyncio.create_task(agent.run())
            try:
                await asyncio.wait_for(_run_delivery(
                    store, delivery, submit_turn=agent.submit_automation_turn,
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
            _record_outbound(bus, outbox)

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
