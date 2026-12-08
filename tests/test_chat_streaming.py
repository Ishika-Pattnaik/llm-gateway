import asyncio
import json
import unittest
from time import perf_counter
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

import httpx
from fastapi import BackgroundTasks, Request

from gateway.auth import get_current_team
from gateway.main import app, chat as chat_endpoint
from gateway.models import Team
from gateway.providers.base import ProviderError
from gateway.schemas import ChatMessage, ChatRequest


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
        app.state.session_factory = object()
        self.shared_http_client = object()
        app.state.http_client = self.shared_http_client

        async def current_team(request: Request) -> Team:
            request.state.api_key_id = 2
            return Team(id=1, name="chat-stream-test")

        app.dependency_overrides[get_current_team] = current_team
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

    async def test_stream_returns_json_events_and_done_marker(self) -> None:
        received_clients = []

        async def stream(request, client):
            received_clients.append(client)
            yield {"text": "first "}
            yield {"text": "second"}
            yield {
                "finish_reason": "stop",
                "input_tokens": 2,
                "output_tokens": 2,
                "total_tokens": 4,
            }

        with patch("gateway.main.provider_adapter.stream", new=stream):
            response = await self.client.post(
                "/chat",
                json={
                    "model": "tutor-fast",
                    "stream": True,
                    "messages": [{"role": "user", "content": "Hello"}],
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(
            response.headers["content-type"].startswith("text/event-stream")
        )
        self.assertEqual(response.headers["cache-control"], "no-cache")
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
        self.save_mock.assert_awaited_once()
        self.assertEqual(self.save_mock.await_args.kwargs["status"], "success")
        self.assertTrue(self.save_mock.await_args.kwargs["is_stream"])
        self.assertEqual(self.save_mock.await_args.kwargs["input_tokens"], 2)
        self.assertEqual(self.save_mock.await_args.kwargs["total_tokens"], 4)
        self.assertIsNotNone(self.save_mock.await_args.kwargs["ttft_ms"])

    async def test_provider_preflight_failure_returns_http_error(self) -> None:
        async def fail_before_first_chunk(request, client):
            raise ProviderError(
                code="provider_unavailable",
                message="Provider unavailable",
                status_code=503,
            )
            yield {"text": "unreachable"}

        with patch(
            "gateway.main.provider_adapter.stream",
            new=fail_before_first_chunk,
        ):
            response = await self.client.post(
                "/chat",
                json={
                    "model": "tutor-fast",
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
        async def fail_after_first_chunk(request, client):
            yield {"text": "partial"}
            raise ProviderError(
                code="provider_error",
                message="Provider failed mid-stream",
                status_code=502,
            )

        with patch(
            "gateway.main.provider_adapter.stream",
            new=fail_after_first_chunk,
        ):
            response = await self.client.post(
                "/chat",
                json={
                    "model": "tutor-fast",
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
                        "code": "provider_error",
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

        async def slow_stream(request, client):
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
        with patch("gateway.main.provider_adapter.stream", new=slow_stream):
            response = await chat_endpoint(
                ChatRequest(
                    model="tutor-fast",
                    stream=True,
                    messages=[{"role": "user", "content": "Hello"}],
                ),
                request,
                BackgroundTasks(),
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
        with patch(
            "gateway.main.provider_adapter.complete",
            new_callable=AsyncMock,
            return_value=ChatMessage(
                role="assistant",
                content="Normal reply",
            ),
        ) as complete:
            response = await self.client.post(
                "/chat",
                json={
                    "model": "tutor-fast",
                    "messages": [{"role": "user", "content": "Hello"}],
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["message"]["content"], "Normal reply")
        self.assertFalse(response.headers["content-type"].startswith("text/event-stream"))
        complete.assert_awaited_once()
        self.assertIs(complete.await_args.args[1], self.shared_http_client)
