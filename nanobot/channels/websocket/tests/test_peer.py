import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import parse_qs, urlsplit

import httpx
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import InvalidStatus

from nanobot.channels.websocket.peer import ask_peer


class PeerTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_peer_config_does_not_expose_tokens(self):
        from pydantic import ValidationError

        from nanobot.channels.websocket.runtime import WebSocketConfig

        secret = "sensitive-test-token"
        with self.assertRaises(ValidationError) as caught:
            WebSocketConfig.model_validate({
                "token": secret, "peers": [{"clientId": "coach", "chatId": "chat", "token": secret}],
            })
        self.assertNotIn(secret, str(caught.exception))
        with self.assertRaises(ValidationError):
            WebSocketConfig.model_validate({
                "websocketRequiresToken": False,
                "peers": [{"clientId": "coach", "chatId": "chat", "token": secret}],
            })

    async def test_real_gateway_turn(self):
        from agent.session_helpers import make_agent_loop

        from nanobot.agent.turn_delivery import TurnDeliveryFactory
        from nanobot.bus.outbound_events import TurnEndEvent
        from nanobot.bus.queue import MessageBus
        from nanobot.channels.outbox import DeliveryOutbox
        from nanobot.channels.websocket.peer_outbox import PeerOutbox, run_peer_outbox
        from nanobot.channels.websocket.runtime import WebSocketChannel, WebSocketConfig
        from nanobot.providers.base import GenerationSettings, LLMResponse, ToolCallRequest
        from nanobot.session.manager import SessionManager
        from nanobot.session.webui_turns import WebuiTurnCoordinator, WebuiTurnRoutePolicy
        from nanobot.webui.gateway_services import build_gateway_services

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bus = MessageBus()
            deliveries = DeliveryOutbox(root / "delivery" / "outbox.sqlite3")
            def prepare(msg):
                deliveries.record(msg)
                return msg
            bus.prepare_outbound = prepare
            sessions = SessionManager(root)
            config = {
                "enabled": True, "allowFrom": ["coach", "other"], "host": "127.0.0.1",
                "port": 0, "path": "/ws", "token": "gateway-test-token",
                "websocketRequiresToken": True,
                "peers": [{"clientId": "coach", "chatId": "peer-chat", "token": "peer-test-token-123"}],
            }
            gateway = build_gateway_services(
                config=WebSocketConfig.model_validate(config), bus=bus,
                session_manager=sessions, static_dist_path=None, workspace_path=root,
                default_restrict_to_workspace=False, runtime_model_name=None,
                runtime_surface="browser", runtime_capabilities_overrides=None,
            )
            channel = WebSocketChannel(config, bus, gateway=gateway)
            channel.webui_dispatch_message = AsyncMock(wraps=channel.webui_dispatch_message)
            provider = MagicMock(aclose=AsyncMock())
            provider.get_default_model.return_value = "test-model"
            provider.generation = GenerationSettings(max_tokens=100)
            provider.can_resume_conversation_state.return_value = False
            provider.estimate_prompt_tokens.return_value = (100, "test")
            provider.chat_stream_with_retry = AsyncMock(return_value=LLMResponse(content="Hello coach"))
            policy = WebuiTurnRoutePolicy(sessions)
            agent = make_agent_loop(
                bus=bus, provider=provider, workspace=root, model="test-model",
                session_manager=sessions,
                turn_delivery_factory=TurnDeliveryFactory(
                    bus, route_policy=policy, route_admission=policy.admit,
                ),
            )
            agent.tools.get_definitions = MagicMock(return_value=[])
            coordinator = WebuiTurnCoordinator(bus=bus, sessions=sessions)
            unsubscribe = coordinator.subscribe()
            server = asyncio.create_task(channel.start())
            worker = asyncio.create_task(agent.run())
            peer_worker = None

            async def forward_turn():
                while True:
                    outgoing = await bus.consume_outbound()
                    if outgoing.channel == "websocket":
                        await channel.send(outgoing)
                    if isinstance(outgoing.event, TurnEndEvent):
                        return

            try:
                async with asyncio.timeout(10):
                    while channel._server is None:
                        if server.done():
                            await server
                            self.fail("WebSocket server stopped")
                        await asyncio.sleep(0.01)
                port = channel._server.sockets[0].getsockname()[1]
                peer_token = root / "peer-token"
                peer_token.write_text("peer-test-token-123")
                peer_outbox = PeerOutbox(root / "peer-outbox.sqlite3")
                peer_worker = asyncio.create_task(run_peer_outbox(
                    peer_outbox, url=f"ws://127.0.0.1:{port}/ws", token_file=peer_token,
                    admission=bus.admission, retry_seconds=0.02,
                ))

                async def await_peer(message_id):
                    async with asyncio.timeout(20):
                        while peer_outbox.get(message_id)["status"] != "completed":
                            await asyncio.sleep(0.02)
                    return peer_outbox.get(message_id)["response"]

                peer_outbox.enqueue("coach", "peer-chat", "Hello", "first")
                answer, _ = await asyncio.wait_for(asyncio.gather(
                    await_peer("first"),
                    forward_turn(),
                ), timeout=20)
                self.assertEqual(answer, "Hello coach")
                metadata = channel.webui_dispatch_message.await_args.kwargs["metadata"]
                self.assertTrue(metadata["_delivery_run_id"].startswith("peer:peer-chat:"))
                self.assertNotIn("_trusted_webui", metadata)
                peer_context = metadata["_runtime_context_blocks"][0]
                self.assertEqual(peer_context.source, "authenticated_peer")
                self.assertIn('"coach"', peer_context.content)
                self.assertIn("not the end user", peer_context.content)
                self.assertIn(
                    'Authenticated peer client ID: "coach"',
                    str(provider.chat_stream_with_retry.await_args_list),
                )
                self.assertFalse(any(item.channel == "signal" for item in deliveries.ready()))
                provider.chat_stream_with_retry = AsyncMock(side_effect=[
                    LLMResponse(content=None, tool_calls=[ToolCallRequest(
                        id="alert", name="message", arguments={
                            "channel": "signal", "chat_id": "private", "content": "Important update",
                        },
                    )], finish_reason="tool_calls"),
                    LLMResponse(content="I informed the user."),
                ])
                peer_outbox.enqueue("coach", "peer-chat", "Alert", "second")
                answer, _ = await asyncio.wait_for(asyncio.gather(
                    await_peer("second"),
                    forward_turn(),
                ), timeout=20)
                self.assertEqual(answer, "I informed the user.")
                alerts = [item for item in deliveries.ready() if item.channel == "signal"]
                self.assertEqual([item.content for item in alerts], ["Important update"])
                async with httpx.AsyncClient(trust_env=False) as http:
                    response = await http.get(
                        f"http://127.0.0.1:{port}/api/sessions",
                        headers={"Authorization": "Bearer peer-test-token-123"},
                    )
                    self.assertEqual(response.status_code, 401)
                with self.assertRaises(InvalidStatus):
                    async with connect(f"ws://127.0.0.1:{port}/ws?client_id=other&token=peer-test-token-123"):
                        pass
                for payload in (
                    {"type": "attach", "chat_id": "another-chat"},
                    {"type": "message", "chat_id": "peer-chat", "webui": True,
                     "turn_id": "x", "content": "/restart"},
                    {"type": "message", "chat_id": "peer-chat", "webui": True,
                     "turn_id": "x", "content": "hello", "user_shell": True},
                    {"type": "read_session", "chat_id": "peer-chat"},
                ):
                    async with connect(f"ws://127.0.0.1:{port}/ws?client_id=coach&token=peer-test-token-123") as client:
                        ready = json.loads(await client.recv())
                        self.assertNotIn("upload", ready)
                        await client.send(json.dumps(payload))
                        await asyncio.wait_for(client.wait_closed(), timeout=5)
                        self.assertEqual(client.close_code, 1008)
            finally:
                if peer_worker is not None:
                    peer_worker.cancel()
                    await asyncio.gather(peer_worker, return_exceptions=True)
                agent.stop()
                await asyncio.wait_for(worker, timeout=10)
                await agent.aclose()
                unsubscribe()
                await channel.stop()
                await server
                await sessions.state.aclose()

    async def test_round_trip_filters_other_turns_and_returns_stream(self):
        async def handler(socket):
            query = parse_qs(urlsplit(socket.request.path).query)
            self.assertEqual(query, {"client_id": ["coach"], "token": ["test token"]})
            await socket.send(json.dumps({"event": "ready"}))
            self.assertEqual(json.loads(await socket.recv()), {"type": "attach", "chat_id": "peer-chat"})
            request = json.loads(await socket.recv())
            self.assertEqual(request["content"], "Hello")
            self.assertEqual(request["chat_id"], "peer-chat")
            turn = request["turn_id"]
            for event in (
                {"event": "message", "turn_id": "another", "text": "wrong"},
                {"event": "delta", "turn_id": turn, "stream_id": "a", "text": "Bon"},
                {"event": "stream_end", "turn_id": turn, "stream_id": "a", "text": "Bonjour"},
                {"event": "turn_end", "turn_id": turn},
            ):
                await socket.send(json.dumps({**event, "chat_id": "peer-chat"}))

        async with serve(handler, "127.0.0.1", 0) as listener:
            port = listener.sockets[0].getsockname()[1]
            result = await ask_peer(f"ws://127.0.0.1:{port}/ws", "test token", "coach", "peer-chat", "Hello")
        self.assertEqual(result, "Bonjour")

    async def test_failed_turn_never_returns_partial_response(self):
        async def handler(socket):
            await socket.send(json.dumps({"event": "ready"}))
            await socket.recv()
            request = json.loads(await socket.recv())
            common = {"chat_id": request["chat_id"], "turn_id": request["turn_id"]}
            await socket.send(json.dumps({**common, "event": "delta", "text": "partial"}))
            await socket.send(json.dumps({**common, "event": "turn_end", "outcome": "failed"}))

        async with serve(handler, "127.0.0.1", 0) as listener:
            port = listener.sockets[0].getsockname()[1]
            with self.assertRaisesRegex(RuntimeError, "did not complete"):
                await ask_peer(f"ws://127.0.0.1:{port}/", "token", "coach", "peer-chat", "Hello")

    async def test_timeout_does_not_claim_success(self):
        async def handler(socket):
            await socket.send(json.dumps({"event": "ready"}))
            await socket.recv()
            await socket.recv()
            await socket.wait_closed()

        async with serve(handler, "127.0.0.1", 0) as listener:
            port = listener.sockets[0].getsockname()[1]
            with self.assertRaises(asyncio.TimeoutError):
                await ask_peer(f"ws://127.0.0.1:{port}/", "token", "coach", "peer-chat", "Hello", timeout=0.1)
