from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from aiohttp import ClientSession
from agent.session_helpers import make_agent_loop

from nanobot.bus.queue import MessageBus
from nanobot.channels.outbox import DeliveryOutbox
from nanobot.channels.websocket.mail_webhook import (
    MAIL_EVENT,
    MAIL_WEBHOOK_ENABLED,
    mail_webhook_token,
    mcp_mailbox_check,
)
from nanobot.channels.websocket.runtime import WebSocketChannel, WebSocketConfig
from nanobot.providers.base import GenerationSettings, LLMResponse
from nanobot.session.manager import SessionManager
from nanobot.triggers.local_runner import _run_delivery
from nanobot.triggers.local_session_turns import LOCAL_TRIGGER_DURABLE_DELIVERY
from nanobot.triggers.local_store import LocalTriggerStore
from nanobot.webui.gateway_services import build_gateway_services


class MailWebhookTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.store = LocalTriggerStore(self.root)
        self.trigger = self.store.create(
            name="Mail", channel="signal", chat_id="+123", session_key="signal:+123",
            origin_metadata={MAIL_WEBHOOK_ENABLED: True, LOCAL_TRIGGER_DURABLE_DELIVERY: True},
        )
        self.check = AsyncMock(return_value=True)
        self.paths = patch("nanobot.config.paths.get_data_dir", return_value=self.root)
        self.paths.start()
        bus = MessageBus()
        config = WebSocketConfig(port=0, token_issue_secret="test-secret")
        workspace = self.root / "workspace"
        workspace.mkdir()
        self.sessions = SessionManager(workspace, sessions_root=self.root / "sessions")
        gateway = build_gateway_services(
            config=config, bus=bus, session_manager=self.sessions,
            static_dist_path=None, workspace_path=workspace, default_restrict_to_workspace=True,
            runtime_model_name=None, runtime_surface="browser", runtime_capabilities_overrides=None,
            config_path=self.root / "config.json", local_trigger_store=self.store,
            mail_webhook_check=self.check,
        )
        self.handler = gateway.mail_webhook
        self.channel = WebSocketChannel(config, bus, gateway=gateway)
        self.task = asyncio.create_task(self.channel.start())
        async with asyncio.timeout(10):
            while self.channel._server is None:
                if self.task.done():
                    await self.task
                await asyncio.sleep(.01)
        port = self.channel._server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{port}/api/triggers/{self.trigger.id}/nextcloud-mail"
        self.http = ClientSession()
        self.headers = {"Authorization": "Bearer " + mail_webhook_token("test-secret", self.trigger.id)}
        self.payload = {"event": {"class": MAIL_EVENT, "accountId": 1, "mailboxId": 2,
                                  "messageId": 3, "subject": "Untrusted subject"}}

    async def asyncTearDown(self) -> None:
        await self.http.close()
        await self.channel.stop()
        await self.task
        await self.sessions.state.aclose()
        self.paths.stop()
        self.tmp.cleanup()

    async def test_authentication_precedes_read_and_mailbox_check(self) -> None:
        async with self.http.post(self.url, json=self.payload) as response:
            self.assertEqual(response.status, 401)
        self.check.assert_not_called()
        self.assertEqual(list(self.store.inbox_dir.glob("*.json")), [])

    async def test_live_acl_refusal_does_not_enqueue(self) -> None:
        self.check.return_value = False
        async with self.http.post(self.url, headers=self.headers, json=self.payload) as response:
            self.assertEqual(response.status, 403)
        self.assertEqual(list(self.store.inbox_dir.glob("*.json")), [])

    async def test_mcp_failure_is_explicit_and_not_success_shaped(self) -> None:
        self.check.side_effect = RuntimeError("Unavailable")
        async with self.http.post(self.url, headers=self.headers, json=self.payload) as response:
            self.assertEqual(response.status, 503)
        self.assertEqual(list(self.store.inbox_dir.glob("*.json")), [])

    async def test_delivery_survives_restart_and_duplicate_does_not_reenqueue(self) -> None:
        async with self.http.post(self.url, headers=self.headers, json=self.payload) as response:
            self.assertEqual(response.status, 202)
            first = await response.json()
        self.handler.store = LocalTriggerStore(self.root)
        async with self.http.post(self.url, headers=self.headers, json=self.payload) as response:
            self.assertEqual(response.status, 202)
            self.assertEqual(await response.json(), first)
        paths = list(self.store.inbox_dir.glob("*.json"))
        self.assertEqual(len(paths), 1)
        content = json.loads(paths[0].read_text())["delivery"]["content"]
        self.assertIn("message_id=3", content)
        self.assertNotIn("Untrusted subject", content)
        self.store.complete_delivery(self.store.claim_deliveries()[0])
        async with self.http.post(self.url, headers=self.headers, json=self.payload) as response:
            self.assertEqual(response.status, 202)
            self.assertEqual(await response.json(), first)
        self.assertEqual(list(self.store.inbox_dir.glob("*.json")), [])
        self.store.delete(self.trigger.id)
        self.assertEqual(list((self.store.root / "receipts").glob("*.json")), [])

    async def test_invalid_identifiers_and_disabled_trigger_are_refused(self) -> None:
        self.payload["event"]["messageId"] = True
        async with self.http.post(self.url, headers=self.headers, json=self.payload) as response:
            self.assertEqual(response.status, 400)
        self.store.enable(self.trigger.id, enabled=False)
        async with self.http.post(self.url, headers=self.headers, json=self.payload) as response:
            self.assertEqual(response.status, 404)
        self.check.assert_not_called()

    async def test_mail_webhook_silent_completion_is_deduplicated(self) -> None:
        self.store.update(self.trigger.id, allow_silent_completion=True)
        async with self.http.post(self.url, headers=self.headers, json=self.payload) as response:
            self.assertEqual(response.status, 202)
        delivery = self.store.claim_deliveries()[0]
        bus = MessageBus()
        outbox = DeliveryOutbox(self.root / "delivery" / "outbox.sqlite3")
        def prepare(msg):
            outbox.record(msg)
            return msg
        bus.prepare_outbound = prepare
        provider = Mock(aclose=AsyncMock())
        provider.get_default_model.return_value = "test-model"
        provider.generation = GenerationSettings(max_tokens=100)
        provider.can_resume_conversation_state.return_value = False
        provider.estimate_prompt_tokens.return_value = (100, "test")
        provider.chat_stream_with_retry = AsyncMock(return_value=LLMResponse(content="NO_REPLY"))
        agent = make_agent_loop(bus=bus, provider=provider, workspace=self.root, model="test-model")
        agent.tools.get_definitions = Mock(return_value=[])
        worker = asyncio.create_task(agent.run())
        try:
            await asyncio.wait_for(_run_delivery(
                self.store, delivery, submit_turn=agent.submit_automation_turn,
                is_channel_enabled=lambda _: True,
            ), timeout=15)
            record = json.loads((self.store.runs_dir / f"{delivery.id}.json").read_text())
            self.assertEqual(record["status"], "ok")
            self.assertTrue(record["silent"])
            self.assertEqual(outbox.ready(), [])
            async with self.http.post(self.url, headers=self.headers, json=self.payload) as response:
                self.assertEqual(response.status, 202)
            self.assertEqual(self.store.claim_deliveries(), [])
        finally:
            agent.stop()
            await asyncio.wait_for(worker, timeout=5)
            await agent.aclose()

    def test_key_is_scoped_to_trigger(self) -> None:
        self.assertNotEqual(mail_webhook_token("test-secret", self.trigger.id),
                            mail_webhook_token("test-secret", "trg_other"))

    async def test_folder_acl_checks_later_pages_without_reading_messages(self) -> None:
        tool = Mock()
        tool.execute = AsyncMock(side_effect=[
            json.dumps({"mailboxes": [{"id": 4}], "hasMore": True, "nextOffset": 1}),
            json.dumps({"mailboxes": [{"id": 2}], "hasMore": False, "nextOffset": None}),
        ])
        registry = Mock()
        registry.get.return_value = tool
        self.assertTrue(await mcp_mailbox_check(registry, 1, 2))
        registry.get.assert_called_once_with("mcp_nextcloud_mail_list_mailboxes")
        tool.execute.assert_any_await(account_id=1, limit=500, offset=1)

    async def test_invalid_acl_pagination_fails_closed(self) -> None:
        tool = Mock()
        tool.execute = AsyncMock(return_value=json.dumps(
            {"mailboxes": [], "hasMore": True, "nextOffset": 0},
        ))
        registry = Mock()
        registry.get.return_value = tool
        with self.assertRaisesRegex(RuntimeError, "pagination"):
            await mcp_mailbox_check(registry, 1, 2)


if __name__ == "__main__":
    unittest.main()
