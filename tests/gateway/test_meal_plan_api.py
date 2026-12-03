import asyncio
import shutil
import ssl
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aiohttp import ClientConnectorCertificateError, ClientSession, TCPConnector, web
from aiohttp.test_utils import TestClient, TestServer

from nanobot.config.schema import Config, ModelPresetConfig
from nanobot.gateway.meal_plan_api import create_app, serve
from nanobot.providers.base import LLMResponse
from nanobot.providers.generation import GenerationSettings


class Provider:
    def __init__(self):
        self.calls = []
        self.response = LLMResponse(content='{"dinners":[]}')

    async def chat(self, **kwargs):
        self.calls.append(kwargs)
        return self.response


class MealPlanApiTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.provider = Provider()
        self.client = TestClient(TestServer(create_app(
            self.provider, "test-model", GenerationSettings(), "secret",
        )))
        await self.client.start_server()
        self.body = {
            "model": "test-model",
            "messages": [{"role": "user", "content": "Plan meals"}],
            "response_format": {"type": "json_object"},
        }

    async def asyncTearDown(self):
        await self.client.close()

    async def test_authorized_request_disables_tools(self):
        response = await self.client.post(
            "/chat/completions", json=self.body, headers={"Authorization": "Bearer secret"},
        )
        self.assertEqual(response.status, 200)
        self.assertEqual((await response.json())["choices"][0]["message"]["content"], '{"dinners":[]}')
        self.assertIsNone(self.provider.calls[0]["tools"])
        self.assertEqual(self.provider.calls[0]["messages"], self.body["messages"])

    async def test_rejects_bad_token_and_invalid_request_without_calling_model(self):
        response = await self.client.post("/chat/completions", json=self.body)
        self.assertEqual(response.status, 401)
        self.body["messages"][0]["role"] = "tool"
        response = await self.client.post(
            "/chat/completions", json=self.body, headers={"Authorization": "Bearer secret"},
        )
        self.assertEqual(response.status, 400)
        self.assertEqual(self.provider.calls, [])

    async def test_rejects_incomplete_model_response(self):
        self.provider.response = LLMResponse(content='{"dinners":', finish_reason="length")
        response = await self.client.post(
            "/chat/completions", json=self.body, headers={"Authorization": "Bearer secret"},
        )
        self.assertEqual(response.status, 502)

    async def test_rejects_non_object_model_output(self):
        self.provider.response = LLMResponse(content="[]")
        response = await self.client.post(
            "/chat/completions", json=self.body, headers={"Authorization": "Bearer secret"},
        )
        self.assertEqual(response.status, 502)

    async def test_rejects_concurrent_requests_without_queuing(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_chat(**kwargs):
            started.set()
            await release.wait()
            return LLMResponse(content='{"dinners":[]}')

        self.provider.chat = slow_chat
        headers = {"Authorization": "Bearer secret"}
        first = asyncio.create_task(self.client.post("/chat/completions", json=self.body, headers=headers))
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
            second = await self.client.post("/chat/completions", json=self.body, headers=headers)
            self.assertEqual(second.status, 503)
        finally:
            release.set()
            response = await first
            response.release()

    async def test_accepts_json_fence(self):
        self.provider.response = LLMResponse(content='```json\n{"dinners":[]}\n```')
        response = await self.client.post(
            "/chat/completions", json=self.body, headers={"Authorization": "Bearer secret"},
        )
        self.assertEqual(response.status, 200)

    async def test_endpoint_never_inherits_fallback_models(self):
        config = Config(modelPresets={
            "expert": ModelPresetConfig(model="test-model", fallback_models=["orca"]),
            "orca": ModelPresetConfig(model="orca-model"),
        })
        closed = []

        class ClosableProvider:
            async def aclose(self):
                closed.append(True)

        def capture_snapshot(config_arg, *, preset):
            self.assertEqual(preset.fallback_models, [])
            self.assertEqual(config_arg.model_presets["expert"].fallback_models, ["orca"])
            return SimpleNamespace(
                provider=ClosableProvider(), model=preset.model, generation=GenerationSettings(),
            )

        with (
            patch("nanobot.gateway.meal_plan_api.load_config", return_value=config),
            patch("nanobot.gateway.meal_plan_api.resolve_config_env_vars", return_value=config),
            patch("nanobot.gateway.meal_plan_api.resolve_provider_route", return_value=SimpleNamespace(
                backend="openai_codex", provider_config=None,
            )),
            patch("nanobot.gateway.meal_plan_api.build_provider_snapshot", side_effect=capture_snapshot),
        ):
            with self.assertRaises(FileNotFoundError):
                await serve(Path("/none"), "expert", Path("/none"), Path("/none"), Path("/none"), "127.0.0.1", 1)
        self.assertEqual(closed, [True])

    async def test_rejects_non_codex_or_custom_request_body(self):
        config = Config(modelPresets={"expert": ModelPresetConfig(model="test-model")})
        routes = [
            SimpleNamespace(backend="openai_compat", provider_config=None),
            SimpleNamespace(backend="openai_codex", provider_config=SimpleNamespace(
                extra_body={"tools": [{"type": "function"}]},
            )),
        ]
        with (
            patch("nanobot.gateway.meal_plan_api.load_config", return_value=config),
            patch("nanobot.gateway.meal_plan_api.resolve_config_env_vars", return_value=config),
            patch("nanobot.gateway.meal_plan_api.resolve_provider_route", side_effect=routes),
            patch("nanobot.gateway.meal_plan_api.build_provider_snapshot") as build_snapshot,
        ):
            for _ in routes:
                with self.assertRaises(RuntimeError):
                    await serve(Path("/none"), "expert", Path("/none"), Path("/none"), Path("/none"), "127.0.0.1", 1)
            build_snapshot.assert_not_called()

    async def test_serves_internal_http_without_a_certificate(self):
        config = Config(modelPresets={"expert": ModelPresetConfig(model="test-model")})
        runner_ready = asyncio.Event()
        runners = []
        real_site = web.TCPSite

        def capture_site(runner, *args, **kwargs):
            self.assertIsNone(kwargs["ssl_context"])
            site = real_site(runner, *args, **kwargs)
            async def start():
                await site.start()
                runners.append(runner)
                runner_ready.set()

            return SimpleNamespace(start=start)

        class ClosableProvider(Provider):
            async def aclose(self):
                pass

        with tempfile.TemporaryDirectory() as directory:
            token = Path(directory) / "token"
            token.write_text("secret", encoding="utf-8")
            with (
                patch("nanobot.gateway.meal_plan_api.load_config", return_value=config),
                patch("nanobot.gateway.meal_plan_api.resolve_config_env_vars", return_value=config),
                patch("nanobot.gateway.meal_plan_api.resolve_provider_route", return_value=SimpleNamespace(
                    backend="openai_codex", provider_config=None,
                )),
                patch("nanobot.gateway.meal_plan_api.build_provider_snapshot", return_value=SimpleNamespace(
                    provider=ClosableProvider(), model="test-model", generation=GenerationSettings(),
                )),
                patch("nanobot.gateway.meal_plan_api.web.TCPSite", side_effect=capture_site),
            ):
                task = asyncio.create_task(serve(Path("/none"), "expert", token, None, None, "127.0.0.1", 0))
                try:
                    await asyncio.wait_for(runner_ready.wait(), timeout=5)
                    port = runners[0].addresses[0][1]
                    async with ClientSession() as session:
                        async with session.post(
                            f"http://127.0.0.1:{port}/chat/completions",
                            json=self.body, headers={"Authorization": "Bearer secret"},
                        ) as response:
                            self.assertEqual(response.status, 200)
                            self.assertEqual((await response.json())["choices"][0]["message"]["content"], '{"dinners":[]}')
                finally:
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task

    @unittest.skipUnless(shutil.which("openssl"), "OpenSSL is required for the TLS test")
    async def test_tls_requires_the_expected_certificate(self):
        with tempfile.TemporaryDirectory() as directory:
            cert = Path(directory) / "cert.pem"
            key = Path(directory) / "key.pem"
            subprocess.run(
                ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                 "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
                 "-keyout", str(key), "-out", str(cert)],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_tls.load_cert_chain(cert, key)
            runner = web.AppRunner(
                create_app(self.provider, "test-model", GenerationSettings(), "secret"),
                access_log=None,
            )
            await runner.setup()
            try:
                await web.TCPSite(runner, "127.0.0.1", 0, ssl_context=server_tls).start()
                port = runner.addresses[0][1]
                url = f"https://localhost:{port}/chat/completions"
                async with ClientSession() as session:
                    with self.assertRaises(ClientConnectorCertificateError):
                        await session.post(url, json=self.body)
                trusted_tls = ssl.create_default_context(cafile=str(cert))
                async with ClientSession(connector=TCPConnector(ssl=trusted_tls)) as session:
                    async with session.post(
                        url, json=self.body, headers={"Authorization": "Bearer secret"},
                    ) as response:
                        self.assertEqual(response.status, 200)
            finally:
                await runner.cleanup()
