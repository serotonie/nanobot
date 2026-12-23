"""Deliver an opt-in MCP event queue to a durable local trigger."""

from __future__ import annotations

import asyncio
import json
import math
import time
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import httpx
from loguru import logger
from mcp.types import TextContent, TextResourceContents
from pydantic import AnyUrl

from nanobot.agent.tools.mcp import (
    filter_malformed_mcp_progress_notifications,
    pinned_mcp_transport_kwargs,
    validate_mcp_request_url,
)
from nanobot.security.network import validate_url_target

if TYPE_CHECKING:
    from mcp import ClientSession

    from nanobot.config.network import NetworkConfig
    from nanobot.config.schema import MCPEventSubscriptionConfig, MCPServerConfig
    from nanobot.triggers.local_store import LocalTriggerStore

RECONCILE_SECONDS = 60
RETRY_SECONDS = 15
RECONNECT_SECONDS = 900


class MCPEventError(ValueError):
    """A safe-to-log event subscription configuration or contract error."""


async def drain_events(
    session: ClientSession,
    config: MCPEventSubscriptionConfig,
    store: LocalTriggerStore,
) -> None:
    """Enqueue each event before its idempotent acknowledgement."""
    seen: set[str] = set()
    while True:
        result = await session.read_resource(AnyUrl(config.resource_uri))
        if len(result.contents) != 1 or not isinstance(result.contents[0], TextResourceContents):
            raise MCPEventError("MCP event resource must contain one JSON text document")
        payload = json.loads(result.contents[0].text)
        if not isinstance(payload, dict):
            raise MCPEventError("MCP event resource must contain an events array")
        event_value: Any = cast(dict[str, Any], payload).get("events")
        if not isinstance(event_value, list):
            raise MCPEventError("MCP event resource must contain an events array")
        events = cast(list[Any], event_value)
        if not events:
            return
        for item in events:
            if not isinstance(item, dict):
                raise MCPEventError("MCP event must have a nonempty string id")
            event = cast(dict[str, Any], item)
            event_id: Any = event.get("id")
            if not isinstance(event_id, str) or not event_id:
                raise MCPEventError("MCP event must have a nonempty string id")
            key = config.idempotency_prefix + event_id
            if len(key) > 200 or event_id in seen:
                raise MCPEventError("Invalid or repeated MCP event id")
            seen.add(event_id)
            expiry = event.get(config.expiry_field) if config.expiry_field else None
            if expiry is not None and (
                isinstance(expiry, bool) or not isinstance(expiry, (int, float))
                or not math.isfinite(expiry)
            ):
                raise MCPEventError("Invalid MCP event expiry")
            if expiry is None or expiry > time.time():
                content = config.instructions + "\n" + json.dumps(event, ensure_ascii=False)
                enqueue = asyncio.create_task(asyncio.to_thread(
                    store.enqueue, config.trigger_id, content, idempotency_key=key,
                ))
                try:
                    await asyncio.shield(enqueue)
                except asyncio.CancelledError:
                    await enqueue
                    raise
            else:
                logger.info("Discarding expired MCP event from configured queue")
            ack = await session.call_tool(
                config.acknowledgement_tool, arguments={"event_id": event_id},
            )
            if ack.isError or len(ack.content) != 1 or not isinstance(ack.content[0], TextContent):
                raise MCPEventError("MCP event acknowledgement failed")
            acknowledgement = json.loads(ack.content[0].text)
            if not isinstance(acknowledgement, dict):
                raise MCPEventError("MCP event acknowledgement did not confirm the event")
            if cast(dict[str, Any], acknowledgement).get("acknowledged") != event_id:
                raise MCPEventError("MCP event acknowledgement did not confirm the event")


async def _listen_once(
    name: str,
    server: MCPServerConfig,
    config: MCPEventSubscriptionConfig,
    network: NetworkConfig,
    store: LocalTriggerStore,
) -> None:
    from mcp import ClientSession, types
    from mcp.client.streamable_http import streamable_http_client

    if server.type not in (None, "streamableHttp") or not server.url:
        raise MCPEventError("MCP event subscriptions require a Streamable HTTP server")
    valid, reason = validate_url_target(server.url)
    if not valid:
        raise MCPEventError(f"MCP event server URL is blocked: {reason}")
    proxy = network.resolve_proxy(server.use_proxy)
    auth: httpx.Auth | None = None
    if server.auth == "oauth":
        from nanobot.agent.tools.mcp_oauth import create_mcp_oauth_auth

        auth = await create_mcp_oauth_auth(
            name, server.url, client_id=server.oauth_client_id,
            home_assistant_url=server.oauth_home_assistant_url,
        )
    changed = asyncio.Event()
    disconnected: Exception | None = None

    async def on_message(message: Any) -> None:
        nonlocal disconnected
        if isinstance(message, Exception):
            disconnected = message
            changed.set()
        elif isinstance(message, types.ServerNotification):
            notification = message.root
            if (isinstance(notification, types.ResourceUpdatedNotification)
                    and str(notification.params.uri) == config.resource_uri):
                changed.set()

    async with AsyncExitStack() as stack:
        client = await stack.enter_async_context(httpx.AsyncClient(
            headers=server.headers or None,
            event_hooks={"request": [validate_mcp_request_url]},
            follow_redirects=True,
            timeout=httpx.Timeout(30.0, connect=10.0, read=max(300.0, server.tool_timeout)),
            auth=auth,
            **pinned_mcp_transport_kwargs(proxy),
        ))
        read, write, _ = await stack.enter_async_context(
            streamable_http_client(server.url, http_client=client)
        )
        read = filter_malformed_mcp_progress_notifications(read, name)
        session = await stack.enter_async_context(ClientSession(
            read, write, message_handler=on_message,
            read_timeout_seconds=timedelta(seconds=server.tool_timeout),
        ))
        initialized = await session.initialize()
        if initialized.capabilities.resources is None or not initialized.capabilities.resources.subscribe:
            raise MCPEventError("MCP server does not support resource subscriptions")
        await session.subscribe_resource(AnyUrl(config.resource_uri))
        logger.info("MCP event subscription '{}' active", name)
        reconnect_at = time.monotonic() + RECONNECT_SECONDS
        while True:
            changed.clear()
            await drain_events(session, config, store)
            if disconnected is not None:
                raise disconnected
            if time.monotonic() >= reconnect_at:
                return
            try:
                await asyncio.wait_for(
                    changed.wait(), timeout=min(RECONCILE_SECONDS, reconnect_at - time.monotonic()),
                )
            except TimeoutError:
                pass


async def run_subscription(
    name: str,
    server: MCPServerConfig,
    config: MCPEventSubscriptionConfig,
    network: NetworkConfig,
    store: LocalTriggerStore,
) -> None:
    while True:
        try:
            await _listen_once(name, server, config, network, store)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            detail = str(exc) if isinstance(exc, MCPEventError) else type(exc).__name__
            logger.warning("MCP event subscription '{}' failed ({}); retrying", name, detail)
            await asyncio.sleep(RETRY_SECONDS)
