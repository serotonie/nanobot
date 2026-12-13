import asyncio
import json
import tempfile
import threading
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from mcp.types import CallToolResult, ReadResourceResult, TextContent, TextResourceContents, Tool

from nanobot.agent.tools.mcp import MCPProvider, connect_mcp_servers
from nanobot.agent.tools.registry import ToolRegistry
from nanobot.config.network import NetworkConfig
from nanobot.config.schema import MCPEventSubscriptionConfig, MCPServerConfig
from nanobot.triggers.local_store import LocalTriggerStore, TriggerDisabledError
from nanobot.triggers.mcp_events import drain_events, run_subscription


class EventQueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = LocalTriggerStore(Path(self.tmp.name))
        trigger = self.store.create(
            name="test", channel="websocket", chat_id="chat", session_key="websocket:chat",
        )
        self.config = MCPEventSubscriptionConfig(
            resource_uri="example://events", acknowledgement_tool="ack",
            trigger_id=trigger.id, instructions="Event data:", idempotency_prefix="test:",
            expiry_field="expires_at",
        )

    def resource(self, events):
        return ReadResourceResult(contents=[TextResourceContents(
            uri="example://events", mimeType="application/json",
            text=json.dumps({"events": events}),
        )])

    def ack(self, event_id):
        return CallToolResult(content=[TextContent(
            type="text", text=json.dumps({"acknowledged": event_id}),
        )])

    async def test_enqueue_before_ack_and_retry_without_duplicate(self):
        event = {"id": "one", "value": "data"}
        session = AsyncMock()
        session.read_resource.return_value = self.resource([event])
        session.call_tool.side_effect = RuntimeError("connection lost after enqueue")
        with self.assertRaisesRegex(RuntimeError, "connection lost"):
            await drain_events(session, self.config, self.store)
        self.assertEqual(len(list(self.store.inbox_dir.glob("*.json"))), 1)

        session.read_resource.side_effect = [self.resource([event]), self.resource([])]
        session.call_tool.side_effect = None
        session.call_tool.return_value = self.ack("one")
        await drain_events(session, self.config, self.store)
        self.assertEqual(len(list(self.store.inbox_dir.glob("*.json"))), 1)

    async def test_expired_event_is_acknowledged_without_trigger(self):
        session = AsyncMock()
        session.read_resource.side_effect = [
            self.resource([{"id": "old", "expires_at": 1}]), self.resource([]),
        ]
        session.call_tool.return_value = self.ack("old")
        await drain_events(session, self.config, self.store)
        session.call_tool.assert_awaited_once()
        self.assertEqual(list(self.store.inbox_dir.glob("*.json")), [])

    async def test_bad_ack_or_expiry_does_not_discard_event(self):
        session = AsyncMock()
        session.read_resource.return_value = self.resource([{"id": "bad", "expires_at": "bad"}])
        with self.assertRaisesRegex(ValueError, "expiry"):
            await drain_events(session, self.config, self.store)
        session.call_tool.assert_not_awaited()
        session.read_resource.return_value = self.resource([{"id": "bad"}])
        session.call_tool.return_value = self.ack("other")
        with self.assertRaisesRegex(ValueError, "did not confirm"):
            await drain_events(session, self.config, self.store)

    async def test_disabled_trigger_is_not_acknowledged(self):
        self.store.enable(self.config.trigger_id, enabled=False)
        session = AsyncMock()
        session.read_resource.return_value = self.resource([{"id": "one"}])
        with self.assertRaises(TriggerDisabledError):
            await drain_events(session, self.config, self.store)
        session.call_tool.assert_not_awaited()

    async def test_cancellation_waits_for_inflight_enqueue(self):
        started = threading.Event()
        release = threading.Event()
        real_enqueue = self.store.enqueue

        def delayed_enqueue(*args, **kwargs):
            started.set()
            if not release.wait(2):
                raise TimeoutError("enqueue was not released")
            return real_enqueue(*args, **kwargs)

        session = AsyncMock()
        session.read_resource.return_value = self.resource([{"id": "one"}])
        with patch.object(self.store, "enqueue", side_effect=delayed_enqueue):
            task = asyncio.create_task(drain_events(session, self.config, self.store))
            try:
                self.assertTrue(await asyncio.to_thread(started.wait, 1))
                task.cancel()
                await asyncio.sleep(0)
                self.assertFalse(task.done())
            finally:
                release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
        session.call_tool.assert_not_awaited()
        self.assertEqual(len(list(self.store.inbox_dir.glob("*.json"))), 1)

    async def test_reconnect_after_connection_failure(self):
        started = asyncio.Event()

        async def listen(*args):
            if not started.is_set():
                started.set()
                raise ConnectionError("disconnected")
            await asyncio.Event().wait()

        server = MCPServerConfig(url="https://example.com/mcp")
        with (
            patch("nanobot.triggers.mcp_events._listen_once", side_effect=listen) as connection,
            patch("nanobot.triggers.mcp_events.RETRY_SECONDS", 0.01),
        ):
            task = asyncio.create_task(run_subscription(
                "example", server, self.config, NetworkConfig(), self.store,
            ))
            try:
                async with asyncio.timeout(1):
                    while connection.call_count < 2:
                        await asyncio.sleep(0.01)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_reload_stops_removed_subscription(self):
        cfg = MCPServerConfig(url="https://example.com/mcp", event_subscriptions=[self.config])
        servers = {"example": cfg}
        started = asyncio.Event()
        stopped = asyncio.Event()

        async def worker(*args):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

        provider = MCPProvider(
            servers, ToolRegistry(), trigger_store=self.store,
            server_loader=lambda: (servers, NetworkConfig()),
        )
        with (
            patch("nanobot.triggers.mcp_events.run_subscription", side_effect=worker),
            patch("nanobot.agent.tools.mcp.connect_mcp_servers", new_callable=AsyncMock, return_value={}),
        ):
            try:
                await provider.connect()
                await asyncio.wait_for(started.wait(), timeout=1)
                servers["example"] = cfg.model_copy(update={"event_subscriptions": []})
                await provider.reload()
                self.assertTrue(stopped.is_set())
                self.assertEqual(provider._event_tasks, {})
            finally:
                await provider.aclose()

    async def test_subscription_ack_is_not_exposed_to_agent(self):
        session = SimpleNamespace(
            initialize=AsyncMock(return_value=SimpleNamespace(
                serverInfo=SimpleNamespace(name="example", version="1.0"),
                instructions=None,
                capabilities=SimpleNamespace(tools=object()),
            )),
            list_tools=AsyncMock(return_value=SimpleNamespace(
                tools=[
                    Tool(name="ack", inputSchema={"type": "object"}),
                    Tool(name="read", inputSchema={"type": "object"}),
                ],
                nextCursor=None,
            )),
            list_resources=AsyncMock(return_value=SimpleNamespace(resources=[], nextCursor=None)),
            list_prompts=AsyncMock(return_value=SimpleNamespace(prompts=[], nextCursor=None)),
        )

        @asynccontextmanager
        async def transport(*args, **kwargs):
            yield object(), object()

        @asynccontextmanager
        async def client(*args, **kwargs):
            yield session

        config = MCPServerConfig(
            type="stdio", command="fake", event_subscriptions=[self.config],
        )
        registry = ToolRegistry()
        with (
            patch("mcp.client.stdio.stdio_client", transport),
            patch("mcp.ClientSession", client),
        ):
            connections = await connect_mcp_servers({"example": config}, registry)
            try:
                self.assertIn("mcp_example_read", registry.tool_names)
                self.assertNotIn("mcp_example_ack", registry.tool_names)
            finally:
                for connection in connections.values():
                    await connection.aclose()
