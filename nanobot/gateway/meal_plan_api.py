"""Restricted model-only endpoint for Nextcloud meal planning."""

from __future__ import annotations

import asyncio
import hmac
import json
import logging
import re
import ssl
from pathlib import Path
from typing import cast

from aiohttp import web

from nanobot.config.loader import load_config, resolve_config_env_vars
from nanobot.providers.base import LLMProvider
from nanobot.providers.factory import build_provider_snapshot
from nanobot.providers.generation import GenerationSettings
from nanobot.providers.routing import resolve_provider_route

MAX_REQUEST_BYTES = 2 * 1024 * 1024
MAX_RESPONSE_BYTES = 2 * 1024 * 1024
logger = logging.getLogger(__name__)


def create_app(provider: LLMProvider, model: str, generation: GenerationSettings, token: str) -> web.Application:
    if not token or "\n" in token or "\r" in token:
        raise ValueError("A nonempty single-line API token is required")
    app = web.Application(client_max_size=MAX_REQUEST_BYTES)
    slots = asyncio.Semaphore(1)

    async def completion(request: web.Request) -> web.Response:
        authorization = request.headers.get("Authorization", "")
        if not hmac.compare_digest(authorization.encode(), ("Bearer " + token).encode()):
            raise web.HTTPUnauthorized()
        try:
            data: object = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise web.HTTPBadRequest(text="Invalid JSON") from None
        if not isinstance(data, dict):
            raise web.HTTPBadRequest(text="Invalid model")
        body = cast(dict[str, object], data)
        if body.get("model") != model:
            raise web.HTTPBadRequest(text="Invalid model")
        raw_messages = body.get("messages")
        if not isinstance(raw_messages, list):
            raise web.HTTPBadRequest(text="Invalid messages")
        items = cast(list[object], raw_messages)
        if not 1 <= len(items) <= 8:
            raise web.HTTPBadRequest(text="Invalid messages")
        messages: list[dict[str, str]] = []
        for item in items:
            if not isinstance(item, dict):
                raise web.HTTPBadRequest(text="Invalid messages")
            message = cast(dict[str, object], item)
            role = message.get("role")
            content = message.get("content")
            if (
                set(message) != {"role", "content"}
                or not isinstance(role, str)
                or role not in ("system", "user", "assistant")
                or not isinstance(content, str)
                or not content
            ):
                raise web.HTTPBadRequest(text="Invalid messages")
            messages.append({"role": role, "content": content})
        if body.get("response_format") != {"type": "json_object"}:
            raise web.HTTPBadRequest(text="JSON object response required")
        if slots.locked():
            raise web.HTTPServiceUnavailable(text="Model request already in progress")
        async with slots:
            try:
                response = await asyncio.wait_for(
                    provider.chat(
                        messages=messages,
                        tools=None,
                        model=model,
                        max_tokens=generation.max_tokens,
                        temperature=generation.temperature,
                        reasoning_effort=generation.reasoning_effort,
                    ),
                    timeout=165,
                )
            except asyncio.TimeoutError:
                raise web.HTTPGatewayTimeout(text="Model timed out") from None
            except Exception as error:
                logger.warning("Meal planning model failed: %s", type(error).__name__)
                raise web.HTTPBadGateway(text="Model request failed") from None
        if response.finish_reason != "stop" or response.tool_calls or not isinstance(response.content, str):
            raise web.HTTPBadGateway(text="Model did not produce a complete answer")
        if len(response.content.encode("utf-8")) > MAX_RESPONSE_BYTES:
            raise web.HTTPBadGateway(text="Model response too large")
        content = re.sub(r"^```(?:json)?\s*|\s*```$", "", response.content.strip(), flags=re.IGNORECASE)
        try:
            parsed = json.loads(content)
        except json.JSONDecodeError:
            raise web.HTTPBadGateway(text="Model returned invalid JSON") from None
        if not isinstance(parsed, dict):
            raise web.HTTPBadGateway(text="Model did not return a JSON object")
        return web.json_response({"choices": [{"message": {"content": response.content}}]})

    app.router.add_post("/chat/completions", completion)
    return app


async def serve(
    config_path: Path, preset_name: str, token_path: Path, cert_path: Path | None, key_path: Path | None,
    host: str, port: int,
) -> None:
    if (cert_path is None) != (key_path is None):
        raise ValueError("Both TLS certificate and key are required")
    config = resolve_config_env_vars(load_config(config_path), config_path=config_path)
    preset = config.resolve_preset(preset_name).model_copy(update={"fallback_models": []})
    route = resolve_provider_route(config, preset=preset)
    if route.backend != "openai_codex":
        raise RuntimeError("Meal planning requires a Codex preset")
    if route.provider_config and route.provider_config.extra_body:
        raise RuntimeError("Meal planning does not support custom provider request bodies")
    snapshot = build_provider_snapshot(config, preset=preset)
    try:
        if snapshot.generation is None:
            raise RuntimeError("Model generation settings are missing")
        token = token_path.read_text(encoding="utf-8").strip()
        app = create_app(snapshot.provider, snapshot.model, snapshot.generation, token)
        tls = None
        if cert_path is not None and key_path is not None:
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls.load_cert_chain(certfile=str(cert_path), keyfile=str(key_path))
        runner = web.AppRunner(app, access_log=None)
        try:
            await runner.setup()
            await web.TCPSite(runner, host, port, ssl_context=tls).start()
            await asyncio.Future()
        finally:
            await runner.cleanup()
    finally:
        await snapshot.provider.aclose()
