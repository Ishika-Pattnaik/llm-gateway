import asyncio
import json
import unittest
from time import perf_counter
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

import httpx
from fastapi import BackgroundTasks, Request, Response

from gateway.auth import get_current_team
from gateway.main import app, chat as chat_endpoint
from gateway.models import Team
from gateway.providers.base import ProviderError, ProviderErrorType
from gateway.schemas import ChatMessage, ChatRequest, ProviderResult


class FakeSessionContext:
    def __init__(self) -> None:
        self.closed = False

    async def __aenter__(self) -> "FakeSessionContext":
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        self.closed = True


def parse_events(body: str) -> list[object]:
    events: list[object] = []
    for event in body.strip().split("\n\n"):
        data = event.removeprefix("data: ")
        events.append(data if data == "[DONE]" else json.loads(data))
    return events


class ChatStreamingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.original_overrides = app.dependency_overrides.copy()
        self.had_session_factory = hasattr(app.state, "session_factory")
        self.original_session_factory = getattr(
            app.state,
            "session_factory",
            None,
        )
        self.had_http_client = hasattr(app.state, "http_client")
        self.original_http_client = getattr(app.state, "http_client", None)
        self.had_provider_adapters = hasattr(app.state, "provider_adapters")
        self.original_provider_adapters = getattr(
            app.state,
            "provider_adapters",
            None,
        )
        self.session_context = FakeSessionContext()
        app.state.session_factory = lambda: self.session_context
        self.shared_http_client = object()
        app.state.http_client = self.shared_http_client
        self.fake_adapter = SimpleNamespace(
            complete=AsyncMock(),
            stream=AsyncMock(),
        )
        self.gemini_adapter = SimpleNamespace(
            complete=AsyncMock(),
            stream=AsyncMock(),
        )
        app.state.provider_adapters = {
            "fake": self.fake_adapter,
            "gemini": self.gemini_adapter,
        }

        async def current_team(request: Request) -> Team:
            request.state.api_key_id = 2
            return Team(id=1, name="chat-stream-test")

        app.dependency_overrides[get_current_team] = current_team
        self.routes_patch = patch(
            "gateway.main.resolve_routes",
            new_callable=AsyncMock,
            return_value=[
                SimpleNamespace(
                    provider="fake",
                    model="fake-model",
                )
            ],
        )
        self.routes_mock = self.routes_patch.start()
        self.provider_key_patch = patch(
            "gateway.main.get_provider_key",
            new_callable=AsyncMock,
        )
        self.provider_key_mock = self.provider_key_patch.start()
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        )
        self.save_patch = patch(
            "gateway.main.save_request_record",
            new_callable=AsyncMock,
        )
        self.save_mock = self.save_patch.start()

    async def asyncTearDown(self) -> None:
        self.save_patch.stop()
        self.provider_key_patch.stop()
        self.routes_patch.stop()
        await self.client.aclose()
        app.dependency_overrides.clear()
        app.dependency_overrides.update(self.original_overrides)
        if self.had_session_factory:
            app.state.session_factory = self.original_session_factory
        else:
            del app.state.session_factory
        if self.had_http_client:
            app.state.http_client = self.original_http_client
        else:
            del app.state.http_client
        if self.had_provider_adapters:
            app.state.provider_adapters = self.original_provider_adapters
        else:
            del app.state.provider_adapters

    async def test_stream_returns_json_events_and_done_marker(self) -> None:
        received_clients = []
        received_provider_arguments = []

        async def stream(request, client, *, model, api_key):
            received_clients.append(client)
            received_provider_arguments.append(
                (model, api_key, self.session_context.closed)
            )
            yield {"text": "first "}
            yield {"text": "second"}
            yield {
                "finish_reason": "stop",
                "input_tokens": 2,
                "output_tokens": 2,
                "total_tokens": 4,
            }

        with patch.object(self.fake_adapter, "stream", new=stream):
            response = await self.client.post(
                "/chat",
                json={
                    "model": "test-fake",
                    "stream": True,
                    "messages": [{"role": "user", "content": "Hello"}],
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(
            response.headers["content-type"].startswith("text/event-stream")
        )
        self.assertEqual(response.headers["cache-control"], "no-cache")
        self.assertEqual(response.headers["X-Gateway-Provider"], "fake")
        self.assertEqual(response.headers["X-Gateway-Model"], "fake-model")
        UUID(response.headers["X-Request-ID"])
        self.assertEqual(
            parse_events(response.text),
            [
                {"text": "first "},
                {"text": "second"},
                {
                    "finish_reason": "stop",
                    "input_tokens": 2,
                    "output_tokens": 2,
                    "total_tokens": 4,
                },
                "[DONE]",
            ],
        )
        self.assertEqual(received_clients, [self.shared_http_client])
        self.assertEqual(
            received_provider_arguments,
            [("fake-model", None, True)],
        )
        self.save_mock.assert_awaited_once()
        self.assertEqual(self.save_mock.await_args.kwargs["status"], "success")
        self.assertTrue(self.save_mock.await_args.kwargs["is_stream"])
        self.assertEqual(self.save_mock.await_args.kwargs["input_tokens"], 2)
        self.assertEqual(self.save_mock.await_args.kwargs["total_tokens"], 4)
        self.assertEqual(
            self.save_mock.await_args.kwargs["model_requested"],
            "test-fake",
        )
        self.assertEqual(self.save_mock.await_args.kwargs["model_used"], "fake-model")
        self.assertIsNotNone(self.save_mock.await_args.kwargs["ttft_ms"])
        self.assertTrue(self.session_context.closed)

    async def test_provider_preflight_failure_returns_http_error(self) -> None:
        async def fail_before_first_chunk(request, client, *, model, api_key):
            raise ProviderError(
                ProviderErrorType.provider_unavailable,
                "Provider unavailable",
            )
            yield {"text": "unreachable"}

        with patch.object(self.fake_adapter, "stream", new=fail_before_first_chunk):
            response = await self.client.post(
                "/chat",
                json={
                    "model": "test-fake",
                    "stream": True,
                    "messages": [{"role": "user", "content": "Hello"}],
                },
            )

        self.assertEqual(response.status_code, 503)
        self.assertEqual(
            response.json()["error"]["code"],
            "provider_unavailable",
        )
        self.save_mock.assert_awaited_once()
        self.assertEqual(
            self.save_mock.await_args.kwargs["status"],
            "provider_error",
        )

    async def test_midstream_provider_failure_is_an_error_event(self) -> None:
        async def fail_after_first_chunk(request, client, *, model, api_key):
            yield {"text": "partial"}
            raise ProviderError(
                ProviderErrorType.unknown,
                "Provider failed mid-stream",
            )

        with patch.object(self.fake_adapter, "stream", new=fail_after_first_chunk):
            response = await self.client.post(
                "/chat",
                json={
                    "model": "test-fake",
                    "stream": True,
                    "messages": [{"role": "user", "content": "Hello"}],
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            parse_events(response.text),
            [
                {"text": "partial"},
                {
                    "error": {
                        "code": "unknown",
                        "message": "Provider failed mid-stream",
                    }
                },
                "[DONE]",
            ],
        )
        self.save_mock.assert_awaited_once()
        self.assertEqual(
            self.save_mock.await_args.kwargs["status"],
            "provider_error",
        )

    async def test_disconnect_saves_record_and_closes_provider_stream(self) -> None:
        entered_provider = asyncio.Event()
        provider_closed = False
        save_started = asyncio.Event()
        finish_save = asyncio.Event()
        save_finished = asyncio.Event()

        async def delayed_save(*args, **kwargs):
            save_started.set()
            await finish_save.wait()
            save_finished.set()

        self.save_mock.side_effect = delayed_save

        async def slow_stream(request, client, *, model, api_key):
            nonlocal provider_closed
            try:
                yield {"text": "partial"}
                entered_provider.set()
                await asyncio.Event().wait()
                yield {
                    "finish_reason": "stop",
                    "input_tokens": 1,
                    "output_tokens": 1,
                    "total_tokens": 2,
                }
            finally:
                provider_closed = True

        scope = {
            "type": "http",
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/chat",
            "raw_path": b"/chat",
            "query_string": b"",
            "headers": [],
            "server": ("test", 80),
            "client": ("test", 1),
            "app": app,
            "state": {
                "request_id": uuid4(),
                "total_started_at": perf_counter(),
                "provider_ms": 0,
                "api_key_id": 2,
            },
        }
        request = Request(scope)
        with patch.object(self.fake_adapter, "stream", new=slow_stream):
            response = await chat_endpoint(
                ChatRequest(
                    model="test-fake",
                    stream=True,
                    messages=[{"role": "user", "content": "Hello"}],
                ),
                request,
                BackgroundTasks(),
                Response(),
                Team(id=1, name="disconnect-test"),
            )

            iterator = response.body_iterator
            first_event = await anext(iterator)
            self.assertIn("partial", first_event)
            next_event = asyncio.create_task(anext(iterator))
            await asyncio.wait_for(entered_provider.wait(), timeout=1)
            next_event.cancel()
            await asyncio.wait_for(save_started.wait(), timeout=1)
            finish_save.set()
            with self.assertRaises(asyncio.CancelledError):
                await next_event

        self.assertTrue(provider_closed)
        self.assertTrue(save_finished.is_set())
        self.save_mock.assert_awaited_once()
        self.assertEqual(
            self.save_mock.await_args.kwargs["status"],
            "client_disconnected",
        )
        self.assertTrue(self.save_mock.await_args.kwargs["is_stream"])

    async def test_normal_request_still_uses_json_response(self) -> None:
        with patch.object(
            self.fake_adapter,
            "complete",
            new_callable=AsyncMock,
            return_value=ProviderResult(
                message=ChatMessage(
                    role="assistant",
                    content="Normal reply",
                )
            ),
        ) as complete:
            response = await self.client.post(
                "/chat",
                json={
                    "model": "test-fake",
                    "messages": [{"role": "user", "content": "Hello"}],
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["message"]["content"], "Normal reply")
        self.assertEqual(response.headers["X-Gateway-Provider"], "fake")
        self.assertEqual(response.headers["X-Gateway-Model"], "fake-model")
        self.assertFalse(response.headers["content-type"].startswith("text/event-stream"))
        complete.assert_awaited_once()
        self.assertIs(complete.await_args.args[1], self.shared_http_client)
        self.assertEqual(complete.await_args.kwargs["model"], "fake-model")
        self.assertIsNone(complete.await_args.kwargs["api_key"])

    async def test_model_not_found_is_recorded_without_calling_provider(self) -> None:
        self.routes_mock.return_value = []

        response = await self.client.post(
            "/chat",
            json={
                "model": "unconfigured-model",
                "messages": [{"role": "user", "content": "Hello"}],
            },
        )

        self.assertEqual(response.status_code, 404)
        self.assertEqual(
            response.json()["error"],
            {
                "code": "model_not_found",
                "message": "No route is configured for this model name.",
            },
        )
        self.fake_adapter.complete.assert_not_awaited()
        self.fake_adapter.stream.assert_not_awaited()
        self.gemini_adapter.complete.assert_not_awaited()
        self.assertEqual(
            self.save_mock.await_args.kwargs["status"],
            "rejected",
        )
        self.assertEqual(
            self.save_mock.await_args.kwargs["error_type"],
            "model_not_found",
        )
        self.assertEqual(
            self.save_mock.await_args.kwargs["model_requested"],
            "unconfigured-model",
        )
        self.assertEqual(
            self.save_mock.await_args.kwargs["provider"],
            "unknown",
        )

    async def test_missing_provider_key_is_recorded_without_calling_provider(self) -> None:
        self.routes_mock.return_value = [
            SimpleNamespace(provider="gemini", model="gemini-model")
        ]
        self.provider_key_mock.return_value = None

        response = await self.client.post(
            "/chat",
            json={
                "model": "tutor-fast",
                "messages": [{"role": "user", "content": "Hello"}],
            },
        )

        self.assertEqual(response.status_code, 400)
        self.assertEqual(
            response.json()["error"],
            {
                "code": "provider_key_missing",
                "message": "Your team has no key configured for this provider.",
            },
        )
        self.provider_key_mock.assert_awaited_once()
        self.fake_adapter.complete.assert_not_awaited()
        self.gemini_adapter.complete.assert_not_awaited()
        self.assertEqual(
            self.save_mock.await_args.kwargs["status"],
            "rejected",
        )
        self.assertEqual(
            self.save_mock.await_args.kwargs["error_type"],
            "provider_key_missing",
        )
        self.assertEqual(self.save_mock.await_args.kwargs["provider"], "gemini")
        self.assertEqual(
            self.save_mock.await_args.kwargs["model_used"],
            "gemini-model",
        )
        self.assertTrue(self.session_context.closed)

    async def test_gemini_route_uses_decrypted_key_and_real_model(self) -> None:
        self.routes_mock.return_value = [
            SimpleNamespace(provider="gemini", model="gemini-model")
        ]
        self.provider_key_mock.return_value = "provider-test-key"
        result = ProviderResult(
            message=ChatMessage(role="assistant", content="Hello"),
        )
        with patch.object(
            self.gemini_adapter,
            "complete",
            new_callable=AsyncMock,
            return_value=result,
        ) as complete:
            response = await self.client.post(
                "/chat",
                json={
                    "model": "tutor-fast",
                    "messages": [{"role": "user", "content": "Hello"}],
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["model"], "tutor-fast")
        self.assertEqual(response.headers["X-Gateway-Provider"], "gemini")
        self.assertEqual(response.headers["X-Gateway-Model"], "gemini-model")
        complete.assert_awaited_once()
        self.assertEqual(complete.await_args.kwargs["model"], "gemini-model")
        self.assertEqual(complete.await_args.kwargs["api_key"], "provider-test-key")
        self.assertEqual(self.save_mock.await_args.kwargs["model_requested"], "tutor-fast")
        self.assertEqual(self.save_mock.await_args.kwargs["model_used"], "gemini-model")
        self.assertNotIn("api_key", self.save_mock.await_args.kwargs)
        self.assertTrue(self.session_context.closed)

    async def test_gemini_stream_uses_decrypted_key_and_real_model(self) -> None:
        self.routes_mock.return_value = [
            SimpleNamespace(provider="gemini", model="gemini-model")
        ]
        self.provider_key_mock.return_value = "provider-test-key"
        received_provider_arguments = []

        async def gemini_stream(request, client, *, model, api_key):
            received_provider_arguments.append(
                (model, api_key, self.session_context.closed)
            )
            yield {"text": "Hello"}
            yield {
                "finish_reason": "STOP",
                "input_tokens": None,
                "output_tokens": None,
                "total_tokens": None,
            }

        with patch.object(self.gemini_adapter, "stream", new=gemini_stream):
            response = await self.client.post(
                "/chat",
                json={
                    "model": "tutor-fast",
                    "stream": True,
                    "messages": [{"role": "user", "content": "Hello"}],
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["X-Gateway-Provider"], "gemini")
        self.assertEqual(response.headers["X-Gateway-Model"], "gemini-model")
        self.assertEqual(
            parse_events(response.text),
            [
                {"text": "Hello"},
                {
                    "finish_reason": "STOP",
                    "input_tokens": None,
                    "output_tokens": None,
                    "total_tokens": None,
                },
                "[DONE]",
            ],
        )
        self.assertEqual(
            received_provider_arguments,
            [("gemini-model", "provider-test-key", True)],
        )
        self.assertEqual(self.provider_key_mock.await_args.args[1:], (1, "gemini"))
        self.assertEqual(
            self.save_mock.await_args.kwargs["model_requested"],
            "tutor-fast",
        )
        self.assertEqual(self.save_mock.await_args.kwargs["model_used"], "gemini-model")
        self.assertIsNone(self.save_mock.await_args.kwargs["input_tokens"])
