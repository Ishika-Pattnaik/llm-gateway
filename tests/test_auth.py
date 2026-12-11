import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import httpx
from sqlalchemy import delete, update

from gateway.main import app
from gateway.models import ApiKey, RequestRecord, Team
from gateway.schemas import ChatMessage, ProviderResult
from gateway.security import create_api_key


class ApiKeyAuthenticationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.lifespan = app.router.lifespan_context(app)
        await self.lifespan.__aenter__()

        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        )
        self.provider_patch = patch.object(
            app.state.provider_adapters["fake"],
            "complete",
            new_callable=AsyncMock,
        )
        self.provider_mock = self.provider_patch.start()
        self.provider_mock.return_value = ProviderResult(
            message=ChatMessage(
                role="assistant",
                content="Test reply",
            )
        )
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
        self.routes_patch.start()

        self.api_key, key_hash, key_hint = create_api_key()
        self.team_id: int
        self.key_id: int
        async with app.state.session_factory() as session:
            async with session.begin():
                team = Team(name=f"auth-test-{uuid4().hex}")
                session.add(team)
                await session.flush()
                self.team_id = team.id

                key_record = ApiKey(
                    team_id=team.id,
                    key_hash=key_hash,
                    key_hint=key_hint,
                )
                session.add(key_record)
                await session.flush()
                self.key_id = key_record.id

    async def asyncTearDown(self) -> None:
        self.routes_patch.stop()
        self.provider_patch.stop()
        await self.client.aclose()

        async with app.state.session_factory() as session:
            async with session.begin():
                await session.execute(
                    delete(RequestRecord).where(
                        RequestRecord.team_id == self.team_id
                    )
                )
                await session.execute(
                    delete(ApiKey).where(ApiKey.team_id == self.team_id)
                )
                await session.execute(delete(Team).where(Team.id == self.team_id))

        await self.lifespan.__aexit__(None, None, None)

    async def post_chat(self, authorization: str | None = None) -> httpx.Response:
        headers = {}
        if authorization is not None:
            headers["Authorization"] = authorization

        return await self.client.post(
            "/chat",
            headers=headers,
            json={
                "model": "test-fake",
                "messages": [{"role": "user", "content": "Hello"}],
            },
        )

    async def test_valid_key_allows_chat(self) -> None:
        response = await self.post_chat(f"Bearer {self.api_key}")

        self.assertEqual(response.status_code, 200)
        self.provider_mock.assert_awaited_once()

    async def test_missing_key_is_rejected(self) -> None:
        response = await self.post_chat()

        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json()["error"]["message"], "Invalid API key")

    async def test_malformed_authorization_is_rejected(self) -> None:
        response = await self.post_chat(f"Basic {self.api_key}")

        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json()["error"]["message"], "Invalid API key")

    async def test_wrong_key_is_rejected(self) -> None:
        response = await self.post_chat("Bearer not-a-real-key")

        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json()["error"]["message"], "Invalid API key")

    async def test_revoked_key_uses_same_generic_error(self) -> None:
        async with app.state.session_factory() as session:
            await session.execute(
                update(ApiKey)
                .where(ApiKey.id == self.key_id)
                .values(revoked_at=datetime.now(timezone.utc))
            )
            await session.commit()

        response = await self.post_chat(f"Bearer {self.api_key}")

        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json()["error"]["message"], "Invalid API key")

    async def test_blocked_team_is_rejected(self) -> None:
        async with app.state.session_factory() as session:
            await session.execute(
                update(Team)
                .where(Team.id == self.team_id)
                .values(status="blocked")
            )
            await session.commit()

        response = await self.post_chat(f"Bearer {self.api_key}")

        self.assertEqual(response.status_code, 403)
        self.assertEqual(response.json()["error"]["message"], "Team is blocked")

    async def test_wrong_admin_token_is_rejected(self) -> None:
        response = await self.client.post(
            "/admin/teams",
            headers={"X-Admin-Token": "wrong-admin-token"},
            json={"name": "should-not-be-created"},
        )

        self.assertEqual(response.status_code, 401)
