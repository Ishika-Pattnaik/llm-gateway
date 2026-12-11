import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID

import httpx
from fastapi import Request

from gateway.auth import get_current_team
from gateway.main import app
from gateway.models import Team
from gateway.providers.base import ProviderError, ProviderErrorType
from gateway.schemas import ChatMessage, ProviderResult


class FakeSessionContext:
    def __init__(self) -> None:
        self.closed = False

    async def __aenter__(self) -> "FakeSessionContext":
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        self.closed = True


class ChatRequestIdTests(unittest.IsolatedAsyncioTestCase):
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
        app.state.http_client = object()
        self.fake_adapter = SimpleNamespace(
            complete=AsyncMock(),
            stream=AsyncMock(),
        )
        app.state.provider_adapters = {"fake": self.fake_adapter}

        async def current_team(request: Request) -> Team:
            request.state.api_key_id = 2
            return Team(id=1, name="request-id-test")

        app.dependency_overrides[get_current_team] = current_team
        self.routes_patch = patch(
            "gateway.main.resolve_routes",
            new_callable=AsyncMock,
            return_value=[
                SimpleNamespace(
                    provider="fake",
                    model="fake-model",
                    enabled=True,
                )
            ],
        )
        self.routes_mock = self.routes_patch.start()
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        )
        self.provider_mock = self.fake_adapter.complete
        self.provider_mock.return_value = ProviderResult(
            message=ChatMessage(
                role="assistant",
                content="Test reply",
            )
        )
        self.save_patch = patch(
            "gateway.main.save_request_record",
            new_callable=AsyncMock,
        )
        self.save_mock = self.save_patch.start()

    async def asyncTearDown(self) -> None:
        self.save_patch.stop()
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

    async def test_success_includes_request_id_in_body_and_header(self) -> None:
        response = await self.client.post(
            "/chat",
            json={
                "model": "test-fake",
                "messages": [{"role": "user", "content": "Hello"}],
            },
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["X-Gateway-Provider"], "fake")
        self.assertEqual(response.headers["X-Gateway-Model"], "fake-model")
        request_id = UUID(response.json()["id"])
        self.assertEqual(response.headers["X-Request-ID"], str(request_id))
        self.save_mock.assert_awaited_once()
        self.assertEqual(self.save_mock.await_args.kwargs["status"], "success")
        self.assertEqual(self.save_mock.await_args.kwargs["team_id"], 1)
        self.assertEqual(self.save_mock.await_args.kwargs["api_key_id"], 2)
        self.assertEqual(
            self.save_mock.await_args.kwargs["model_requested"],
            "test-fake",
        )
        self.assertEqual(self.save_mock.await_args.kwargs["model_used"], "fake-model")
        self.assertTrue(self.session_context.closed)
        self.assertEqual(self.provider_mock.await_args.kwargs["model"], "fake-model")
        self.assertIsNone(self.provider_mock.await_args.kwargs["api_key"])

    async def test_provider_error_includes_request_id(self) -> None:
        self.provider_mock.side_effect = ProviderError(
            ProviderErrorType.provider_unavailable,
            "Provider unavailable",
        )

        response = await self.client.post(
            "/chat",
            json={
                "model": "test-fake",
                "messages": [{"role": "user", "content": "Hello"}],
            },
        )

        self.assertEqual(response.status_code, 502)
        self.assertEqual(response.json()["error"]["code"], "fallback_exhausted")
        self.assertEqual(response.json()["error"]["scope"], "model")
        request_id = UUID(response.json()["id"])
        self.assertEqual(response.headers["X-Request-ID"], str(request_id))
        self.save_mock.assert_awaited_once()
        self.assertEqual(
            self.save_mock.await_args.kwargs["status"],
            "provider_error",
        )
        self.assertEqual(
            self.save_mock.await_args.kwargs["error_type"],
            "fallback_exhausted",
        )

    async def test_invalid_request_includes_request_id(self) -> None:
        response = await self.client.post(
            "/chat",
            json={"model": "test-fake", "messages": []},
        )

        self.assertEqual(response.status_code, 422)
        request_id = UUID(response.json()["id"])
        self.assertEqual(response.headers["X-Request-ID"], str(request_id))

    async def test_auth_rejection_includes_request_id(self) -> None:
        app.dependency_overrides.pop(get_current_team)

        response = await self.client.post(
            "/chat",
            json={
                "model": "test-fake",
                "messages": [{"role": "user", "content": "Hello"}],
            },
        )

        self.assertEqual(response.status_code, 401)
        request_id = UUID(response.json()["id"])
        self.assertEqual(response.headers["X-Request-ID"], str(request_id))