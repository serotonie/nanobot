import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import parse_qs, urlsplit

from websockets.asyncio.server import serve

from nanobot.channels.websocket.peer import ask_peer


class PeerTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_gateway_turn(self):
        from nanobot.agent.loop import AgentLoop
        from nanobot.agent.turn_delivery import TurnDeliveryFactory
        from nanobot.bus.outbound_events import TurnEndEvent
        from nanobot.bus.queue import MessageBus
        from nanobot.channels.websocket.runtime import WebSocketChannel, WebSocketConfig
        from nanobot.providers.base import GenerationSettings, LLMResponse
        from nanobot.session.manager import SessionManager
        from nanobot.session.webui_turns import WebuiTurnCoordinator, WebuiTurnRoutePolicy
        from nanobot.webui.gateway_services import build_gateway_services

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bus = MessageBus()
            sessions = SessionManager(root)
            config = {
                "enabled": True, "allowFrom": ["coach"], "host": "127.0.0.1",
                "port": 0, "path": "/ws", "token": "test-token",
                "websocketRequiresToken": True,
            }
            gateway = build_gateway_services(
                config=WebSocketConfig.model_validate(config), bus=bus,
                session_manager=sessions, static_dist_path=None, workspace_path=root,
                default_restrict_to_workspace=False, runtime_model_name=None,
                runtime_surface="browser", runtime_capabilities_overrides=None,
            )
            channel = WebSocketChannel(config, bus, gateway=gateway)
            provider = MagicMock(aclose=AsyncMock())
            provider.get_default_model.return_value = "test-model"
            provider.generation = GenerationSettings(max_tokens=100)
            provider.can_resume_conversation_state.return_value = False
            provider.estimate_prompt_tokens.return_value = (100, "test")
            provider.chat_stream_with_retry = AsyncMock(return_value=LLMResponse(content="Hello coach"))
            policy = WebuiTurnRoutePolicy(sessions)
            agent = AgentLoop(
                bus=bus, provider=provider, workspace=root, model="test-model",
                session_manager=sessions,
                turn_delivery_factory=TurnDeliveryFactory(
                    bus, route_policy=policy, route_admission=policy.admit,
                ),
            )
            agent.tools.get_definitions = MagicMock(return_value=[])
            coordinator = WebuiTurnCoordinator(
                bus=bus, sessions=sessions, schedule_background=agent.schedule_background,
            )
            unsubscribe = coordinator.subscribe()
            server = asyncio.create_task(channel.start())
            worker = asyncio.create_task(agent.run())

            async def forward_turn():
                while True:
                    outgoing = await bus.consume_outbound()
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
                answer, _ = await asyncio.wait_for(asyncio.gather(
                    ask_peer(f"ws://127.0.0.1:{port}/ws", "test-token", "coach", "peer-chat", "Hello"),
                    forward_turn(),
                ), timeout=20)
                self.assertEqual(answer, "Hello coach")
            finally:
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
