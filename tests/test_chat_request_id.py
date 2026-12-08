import unittest
from unittest.mock import AsyncMock, patch
from uuid import UUID

import httpx
from fastapi import Request

from gateway.auth import get_current_team
from gateway.main import app
from gateway.models import Team
from gateway.providers.base import ProviderError
from gateway.schemas import ChatMessage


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
        app.state.session_factory = object()
        app.state.http_client = object()

        async def current_team(request: Request) -> Team:
            request.state.api_key_id = 2
            return Team(id=1, name="request-id-test")

        app.dependency_overrides[get_current_team] = current_team
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        )
        self.provider_patch = patch(
            "gateway.main.provider_adapter.complete",
            new_callable=AsyncMock,
        )
        self.provider_mock = self.provider_patch.start()
        self.provider_mock.return_value = ChatMessage(
            role="assistant",
            content="Test reply",
        )
        self.save_patch = patch(
            "gateway.main.save_request_record",
            new_callable=AsyncMock,
        )
        self.save_mock = self.save_patch.start()

    async def asyncTearDown(self) -> None:
        self.save_patch.stop()
        self.provider_patch.stop()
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

    async def test_success_includes_request_id_in_body_and_header(self) -> None:
        response = await self.client.post(
            "/chat",
            json={
                "model": "tutor-fast",
                "messages": [{"role": "user", "content": "Hello"}],
            },
        )

        self.assertEqual(response.status_code, 200)
        request_id = UUID(response.json()["id"])
        self.assertEqual(response.headers["X-Request-ID"], str(request_id))
        self.save_mock.assert_awaited_once()
        self.assertEqual(self.save_mock.await_args.kwargs["status"], "success")
        self.assertEqual(self.save_mock.await_args.kwargs["team_id"], 1)
        self.assertEqual(self.save_mock.await_args.kwargs["api_key_id"], 2)

    async def test_provider_error_includes_request_id(self) -> None:
        self.provider_mock.side_effect = ProviderError(
            code="provider_unavailable",
            message="Provider unavailable",
            status_code=503,
        )

        response = await self.client.post(
            "/chat",
            json={
                "model": "tutor-fast",
                "messages": [{"role": "user", "content": "Hello"}],
            },
        )

        self.assertEqual(response.status_code, 503)
        request_id = UUID(response.json()["id"])
        self.assertEqual(response.headers["X-Request-ID"], str(request_id))
        self.save_mock.assert_awaited_once()
        self.assertEqual(
            self.save_mock.await_args.kwargs["status"],
            "provider_error",
        )
        self.assertEqual(
            self.save_mock.await_args.kwargs["error_type"],
            "provider_unavailable",
        )

    async def test_invalid_request_includes_request_id(self) -> None:
        response = await self.client.post(
            "/chat",
            json={"model": "tutor-fast", "messages": []},
        )

        self.assertEqual(response.status_code, 422)
        request_id = UUID(response.json()["id"])
        self.assertEqual(response.headers["X-Request-ID"], str(request_id))

    async def test_auth_rejection_includes_request_id(self) -> None:
        app.dependency_overrides.pop(get_current_team)

        response = await self.client.post(
            "/chat",
            json={
                "model": "tutor-fast",
                "messages": [{"role": "user", "content": "Hello"}],
            },
        )

        self.assertEqual(response.status_code, 401)
        request_id = UUID(response.json()["id"])
        self.assertEqual(response.headers["X-Request-ID"], str(request_id))