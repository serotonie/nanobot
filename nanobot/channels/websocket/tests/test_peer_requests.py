import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from websockets.asyncio.server import serve

from nanobot.agent.tools.context import RequestContext, request_context
from nanobot.agent.tools.peer import PeerTool
from nanobot.agent.tools.peer_config import PeerEndpointConfig, PeerToolConfig
from nanobot.bus.events import INBOUND_META_TRUSTED_WEBUI
from nanobot.channels.websocket.peer_outbox import run_peer_outbox
from nanobot.channels.websocket.peer_requests import notify_peer_results, peer_outbox, peer_trigger
from nanobot.runtime_admission import RuntimeAdmission
from nanobot.triggers.local_runner import _deliver_delivery
from nanobot.triggers.local_store import LocalTriggerStore


class PeerRequestTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_agent_resumes_original_conversation(self):
        from agent.session_helpers import make_agent_loop

        from nanobot.agent.tools.registry import ToolRegistry
        from nanobot.bus.events import InboundMessage
        from nanobot.bus.queue import MessageBus
        from nanobot.providers.base import GenerationSettings, LLMResponse, ToolCallRequest
        from nanobot.session.manager import SessionManager
        from nanobot.triggers.local_runner import run_local_trigger_queue

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspace"
            workspace.mkdir()
            token = root / "token"
            token.write_text("test-token")

            async def handler(connection):
                await connection.send(json.dumps({"event": "ready"}))
                await connection.recv()
                request = json.loads(await connection.recv())
                for event in (
                    {"event": "message", "text": "Réponse du coach"},
                    {"event": "turn_end", "outcome": "completed"},
                ):
                    await connection.send(json.dumps({
                        **event, "chat_id": request["chat_id"], "turn_id": request["turn_id"],
                    }))

            async with serve(handler, "127.0.0.1", 0) as listener:
                endpoint = PeerEndpointConfig(
                    url=f"ws://127.0.0.1:{listener.sockets[0].getsockname()[1]}/",
                    token_file=str(token), client_id="nestor", chat_id="coach",
                )
                store = LocalTriggerStore(workspace)
                bus = MessageBus()
                sessions = SessionManager(workspace)
                registry = ToolRegistry()
                registry.register(PeerTool(PeerToolConfig(peers={"coach": endpoint}), root, store))
                provider = MagicMock(aclose=AsyncMock())
                provider.get_default_model.return_value = "test-model"
                provider.generation = GenerationSettings(max_tokens=100)
                provider.can_resume_conversation_state.return_value = False
                provider.estimate_prompt_tokens.return_value = (100, "test")
                provider.chat_stream_with_retry = AsyncMock(side_effect=[
                    LLMResponse(content=None, tool_calls=[ToolCallRequest(
                        id="request", name="peer",
                        arguments={"action": "send", "peer": "coach", "message": "Une question / réponse"},
                    )], finish_reason="tool_calls"),
                    LLMResponse(content="Coach travaille."),
                    LLMResponse(content="Voici la réponse du coach."),
                ])
                agent = make_agent_loop(
                    bus=bus, provider=provider, workspace=workspace, model="test-model",
                    session_manager=sessions, tool_registry=registry,
                )
                outbox = peer_outbox(root, "coach", endpoint)
                agent_task = asyncio.create_task(agent.run())
                peer_task = asyncio.create_task(run_peer_outbox(
                    outbox, url=endpoint.url, token_file=token, admission=bus.admission,
                    retry_seconds=0.05, notify=lambda: notify_peer_results(outbox, store, "coach"),
                ))
                trigger_task = asyncio.create_task(run_local_trigger_queue(
                    store=store, submit_turn=agent.submit_automation_turn,
                    is_channel_enabled=lambda channel: channel == "signal",
                    poll_interval_s=0.05, admission=bus.admission,
                ))
                try:
                    async with asyncio.timeout(15):
                        while not agent._running:
                            await asyncio.sleep(0.01)
                        await bus.publish_inbound(InboundMessage(
                            channel="signal", sender_id="user", chat_id="recipient", content="Consulte le coach.",
                        ))
                        responses = []
                        while "Voici la réponse du coach." not in responses:
                            outgoing = await bus.consume_outbound()
                            if outgoing.channel == "signal" and outgoing.chat_id == "recipient":
                                responses.append(outgoing.content)
                    self.assertIn("Coach travaille.", responses)
                    self.assertTrue(any("Réponse du coach" in str(call) for call in provider.chat_stream_with_retry.await_args_list))
                finally:
                    peer_task.cancel()
                    trigger_task.cancel()
                    await asyncio.gather(peer_task, trigger_task, return_exceptions=True)
                    agent.stop()
                    await asyncio.wait_for(agent_task, timeout=10)
                    await agent.aclose()
                    await sessions.state.aclose()

    async def test_async_request_wakes_origin_and_is_session_scoped(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspace"
            workspace.mkdir()
            token = root / "token"
            token.write_text("test-token")
            received = []

            async def handler(connection):
                await connection.send(json.dumps({"event": "ready"}))
                await connection.recv()
                request = json.loads(await connection.recv())
                received.append(request)
                await connection.send(json.dumps({
                    "event": "message", "chat_id": request["chat_id"],
                    "turn_id": request["turn_id"], "text": "Résultat reçu",
                }))
                await connection.send(json.dumps({
                    "event": "turn_end", "chat_id": request["chat_id"],
                    "turn_id": request["turn_id"], "outcome": "completed",
                }))

            async with serve(handler, "127.0.0.1", 0) as listener:
                port = listener.sockets[0].getsockname()[1]
                endpoint = PeerEndpointConfig(
                    url=f"ws://127.0.0.1:{port}/", token_file=str(token),
                    client_id="nestor", chat_id="nestor-coach",
                )
                config = PeerToolConfig(peers={"coach": endpoint, "other": endpoint})
                store = LocalTriggerStore(workspace)
                tool = PeerTool(config, workspace, store)
                context = RequestContext(
                    channel="signal", chat_id="recipient", session_key="signal:recipient",
                    session_generation="generation",
                )
                text = "L'analyse : absence de significativité / équivalence."
                with request_context(context):
                    accepted = json.loads(await tool.execute(action="send", peer="coach", message=text))
                    self.assertEqual(accepted["status"], "accepted")
                    self.assertEqual(json.loads(await tool.execute(action="list"))["peers"], ["coach", "other"])
                request_id = accepted["request_id"]
                outbox = peer_outbox(workspace, "coach", endpoint)
                worker = asyncio.create_task(run_peer_outbox(
                    outbox, url=endpoint.url, token_file=token, admission=RuntimeAdmission(),
                    retry_seconds=0.05, notify=lambda: notify_peer_results(outbox, store, "coach"),
                ))
                try:
                    async with asyncio.timeout(5):
                        while not list(store.inbox_dir.glob("*.json")):
                            await asyncio.sleep(0.02)
                    self.assertEqual(received[0]["content"], text)
                    with request_context(context):
                        result = json.loads(await tool.execute(
                            action="status", peer="coach", request_id=request_id,
                        ))
                    self.assertEqual((result["status"], result["response"]), ("completed", "Résultat reçu"))
                    with request_context(RequestContext(
                        channel="signal", chat_id="other", session_key="signal:other",
                        session_generation="other-generation",
                    )):
                        denied = await tool.execute(action="status", peer="coach", request_id=request_id)
                    self.assertTrue(denied.is_error)
                    deliveries = store.claim_deliveries()
                    self.assertEqual(len(deliveries), 1)
                    submitted = []

                    async def submit(message):
                        submitted.append(message)
                        from nanobot.bus.events import OutboundMessage
                        return OutboundMessage("signal", "recipient", "ok", metadata={"_stop_reason": "completed"})

                    await _deliver_delivery(store, deliveries[0], submit_turn=submit, is_channel_enabled=lambda _: True)
                    self.assertEqual(submitted[0].session_key, "signal:recipient")
                    self.assertEqual(submitted[0].session_generation, "generation")
                    self.assertTrue(submitted[0].require_existing_session)
                    self.assertIn("Résultat reçu", submitted[0].content)
                    notify_peer_results(outbox, store, "coach")
                    self.assertEqual(store.claim_deliveries(), [])
                finally:
                    worker.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await worker

    async def test_uncertain_request_is_not_resent_and_notifies(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspace"
            workspace.mkdir()
            token = root / "token"
            token.write_text("test-token")
            received = []

            async def handler(connection):
                await connection.send(json.dumps({"event": "ready"}))
                await connection.recv()
                received.append(await connection.recv())
                await connection.close()

            async with serve(handler, "127.0.0.1", 0) as listener:
                endpoint = PeerEndpointConfig(
                    url=f"ws://127.0.0.1:{listener.sockets[0].getsockname()[1]}/",
                    token_file=str(token), client_id="sender", chat_id="chat",
                )
                store = LocalTriggerStore(workspace)
                tool = PeerTool(PeerToolConfig(peers={"coach": endpoint}), workspace, store)
                with request_context(RequestContext(
                    channel="signal", chat_id="recipient", session_key="signal:recipient",
                    session_generation="generation",
                )):
                    request_id = json.loads(await tool.execute(
                        action="send", peer="coach", message="Question",
                    ))["request_id"]
                outbox = peer_outbox(workspace, "coach", endpoint)
                worker = asyncio.create_task(run_peer_outbox(
                    outbox, url=endpoint.url, token_file=token, admission=RuntimeAdmission(),
                    retry_seconds=0.05, notify=lambda: notify_peer_results(outbox, store, "coach"),
                ))
                try:
                    async with asyncio.timeout(5):
                        while not list(store.inbox_dir.glob("*.json")):
                            await asyncio.sleep(0.02)
                    await asyncio.sleep(0.15)
                    self.assertEqual(len(received), 1)
                    self.assertEqual(outbox.get(request_id)["status"], "unknown")
                    self.assertIn("uncertain", store.claim_deliveries()[0].content)
                finally:
                    worker.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await worker

    def test_destination_change_cannot_redirect_pending_requests(self):
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory) / "workspace"
            workspace.mkdir()
            first = PeerEndpointConfig(
                url="ws://first/", token_file=str(Path(directory) / "peer"), client_id="sender", chat_id="chat",
            )
            outbox = peer_outbox(workspace, "coach", first)
            outbox.enqueue("sender", "chat", "request")
            second = first.model_copy(update={"url": "ws://second/"})
            with self.assertRaisesRegex(RuntimeError, "destination changed"):
                peer_outbox(workspace, "coach", second)

    def test_stale_worker_cannot_enqueue_after_destination_rebind(self):
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory) / "workspace"
            workspace.mkdir()
            endpoint = PeerEndpointConfig(
                url="ws://first/", token_file=str(Path(directory) / "peer"), client_id="sender", chat_id="chat",
            )
            old = peer_outbox(workspace, "coach", endpoint)
            peer_outbox(workspace, "coach", endpoint.model_copy(update={"url": "ws://second/"}))
            with self.assertRaisesRegex(RuntimeError, "destination changed"):
                old.enqueue("sender", "chat", "request")

    def test_manual_resolution_notifies_and_blocks_rebinding_until_queued(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspace"
            workspace.mkdir()
            endpoint = PeerEndpointConfig(
                url="ws://first/", token_file=str(root / "peer"), client_id="sender", chat_id="chat",
            )
            store = LocalTriggerStore(workspace)
            from nanobot.channels.websocket.peer_requests import peer_trigger

            trigger = peer_trigger(
                store, name="coach", channel="signal", chat_id="recipient",
                session_key="signal:recipient", session_generation="generation", metadata={},
            )
            outbox = peer_outbox(root, "coach", endpoint)
            request_id = outbox.enqueue(
                "sender", "chat", "request", origin=("signal:recipient", "generation", trigger),
            )
            outbox.begin_send(request_id)
            outbox.finish(request_id, "unknown", error="interrupted")
            notify_peer_results(outbox, store, "coach")
            self.assertIn("uncertain", store.claim_deliveries()[0].content)
            outbox.resolve(request_id, retry=False)
            with self.assertRaisesRegex(RuntimeError, "destination changed"):
                peer_outbox(root, "coach", endpoint.model_copy(update={"url": "ws://second/"}))
            notify_peer_results(outbox, store, "coach")
            self.assertIn("without a saved response", store.claim_deliveries()[0].content)
            peer_outbox(root, "coach", endpoint.model_copy(update={"url": "ws://second/"}))

    async def test_interrupted_send_is_recovered_and_reported_without_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory) / "workspace"
            workspace.mkdir()
            token = Path(directory) / "token"
            token.write_text("test-token")
            endpoint = PeerEndpointConfig(
                url="ws://127.0.0.1:1/", token_file=str(token), client_id="sender", chat_id="chat",
            )
            store = LocalTriggerStore(workspace)
            tool = PeerTool(PeerToolConfig(peers={"coach": endpoint}), workspace, store)
            with request_context(RequestContext(
                channel="signal", chat_id="recipient", session_key="signal:recipient",
                session_generation="generation",
            )):
                request_id = json.loads(await tool.execute(
                    action="send", peer="coach", message="Question",
                ))["request_id"]
            outbox = peer_outbox(workspace, "coach", endpoint)
            outbox.begin_send(request_id)
            worker = asyncio.create_task(run_peer_outbox(
                outbox, url=endpoint.url, token_file=token, admission=RuntimeAdmission(),
                retry_seconds=0.05, notify=lambda: notify_peer_results(outbox, store, "coach"),
            ))
            try:
                async with asyncio.timeout(5):
                    while not list(store.inbox_dir.glob("*.json")):
                        await asyncio.sleep(0.02)
                self.assertEqual(outbox.get(request_id)["status"], "unknown")
                self.assertIn("uncertain", store.claim_deliveries()[0].content)
            finally:
                worker.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await worker

    async def test_only_trusted_webui_can_start_websocket_requests(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspace"
            workspace.mkdir()
            endpoint = PeerEndpointConfig(
                url="ws://coach/", token_file=str(root / "peer"), client_id="sender", chat_id="chat",
            )
            tool = PeerTool(PeerToolConfig(peers={"coach": endpoint}), root, LocalTriggerStore(workspace))
            context = RequestContext(
                channel="websocket", chat_id="chat", session_key="websocket:chat",
                session_generation="generation",
            )
            with request_context(context):
                denied = await tool.execute(action="send", peer="coach", message="Question")
            self.assertTrue(denied.is_error)
            with request_context(RequestContext(
                channel="websocket", chat_id="chat", session_key="websocket:chat",
                session_generation="generation", metadata={INBOUND_META_TRUSTED_WEBUI: True},
            )):
                accepted = json.loads(await tool.execute(action="send", peer="coach", message="Question"))
            self.assertEqual(accepted["status"], "accepted")
            store = LocalTriggerStore(workspace)
            trigger_id = peer_trigger(
                store, name="coach", channel="websocket", chat_id="chat",
                session_key="websocket:chat", session_generation="generation",
                metadata={INBOUND_META_TRUSTED_WEBUI: True},
            )
            self.assertEqual(len(store.list_for_session("websocket:chat")), 1)
            delivery = store.enqueue(trigger_id, "Peer response")
            submit = AsyncMock(return_value=MagicMock(metadata={"_stop_reason": "completed"}, content="done"))
            await _deliver_delivery(store, delivery, submit_turn=submit, is_channel_enabled=lambda _: True)
            message = submit.await_args.args[0]
            self.assertEqual(message.session_generation, "generation")
            self.assertTrue(message.require_existing_session)
            self.assertTrue(message.metadata[INBOUND_META_TRUSTED_WEBUI])
            self.assertTrue(message.metadata["_local_trigger_durable_delivery"])

    async def test_ephemeral_conversation_cannot_send(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspace"
            workspace.mkdir()
            endpoint = PeerEndpointConfig(
                url="ws://coach/", token_file=str(root / "peer"), client_id="sender", chat_id="chat",
            )
            tool = PeerTool(PeerToolConfig(peers={"coach": endpoint}), root, LocalTriggerStore(workspace))
            with request_context(RequestContext(
                channel="signal", chat_id="recipient", session_key="signal:recipient",
                session_generation="generation", persist_session=False,
            )):
                result = await tool.execute(action="send", peer="coach", message="Question")
            self.assertTrue(result.is_error)
