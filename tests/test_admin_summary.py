import unittest
from types import SimpleNamespace
from unittest.mock import patch

import httpx

from gateway.main import app


class FakeResult:
    def all(self) -> list[SimpleNamespace]:
        return [
            SimpleNamespace(
                team_id=1,
                request_count=3,
                error_count=1,
                total_tokens=120,
            ),
            SimpleNamespace(
                team_id=2,
                request_count=0,
                error_count=0,
                total_tokens=None,
            ),
        ]


class FakeSession:
    async def __aenter__(self) -> "FakeSession":
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    async def execute(self, statement: object) -> FakeResult:
        return FakeResult()


class AdminSummaryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.admin_token_patch = patch(
            "gateway.security.ADMIN_TOKEN",
            "test-admin-token",
        )
        self.admin_token_patch.start()
        self.had_session_factory = hasattr(app.state, "session_factory")
        self.original_session_factory = getattr(
            app.state,
            "session_factory",
            None,
        )
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        )

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        self.admin_token_patch.stop()
        if self.had_session_factory:
            app.state.session_factory = self.original_session_factory
        elif hasattr(app.state, "session_factory"):
            del app.state.session_factory

    async def test_admin_token_returns_per_team_summary(self) -> None:
        app.state.session_factory = lambda: FakeSession()

        response = await self.client.get(
            "/admin/summary",
            headers={"X-Admin-Token": "test-admin-token"},
            params={
                "start": "2026-12-01T00:00:00+00:00",
                "end": "2026-12-02T00:00:00+00:00",
            },
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["teams"],
            [
                {
                    "team_id": 1,
                    "request_count": 3,
                    "error_count": 1,
                    "total_tokens": 120,
                },
                {
                    "team_id": 2,
                    "request_count": 0,
                    "error_count": 0,
                    "total_tokens": None,
                },
            ],
        )

    async def test_admin_token_is_required(self) -> None:
        response = await self.client.get(
            "/admin/summary",
            params={
                "start": "2026-12-01T00:00:00+00:00",
                "end": "2026-12-02T00:00:00+00:00",
            },
        )

        self.assertEqual(response.status_code, 401)

    async def test_invalid_time_range_is_rejected(self) -> None:
        response = await self.client.get(
            "/admin/summary",
            headers={"X-Admin-Token": "test-admin-token"},
            params={
                "start": "2026-12-02T00:00:00+00:00",
                "end": "2026-12-01T00:00:00+00:00",
            },
        )

        self.assertEqual(response.status_code, 400)
