import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from pydantic import ValidationError

from gateway.models import Route
from gateway.route_service import RouteSpec, replace_routes, resolve_routes
from gateway.schemas import RouteInput


class AsyncTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        return None


class RouteServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_resolve_routes_returns_enabled_rows_in_position_order(self) -> None:
        routes = [
            Route(nickname="tutor-fast", position=0, provider="gemini", model="m")
        ]
        session = SimpleNamespace(
            execute=AsyncMock(
                return_value=SimpleNamespace(
                    scalars=lambda: SimpleNamespace(all=lambda: routes)
                )
            )
        )

        resolved = await resolve_routes(session, "tutor-fast")

        self.assertEqual(resolved, routes)
        statement = session.execute.await_args.args[0]
        self.assertIn("routes.enabled IS true", str(statement))
        self.assertEqual(len(statement._order_by_clauses), 1)

    async def test_resolve_routes_returns_empty_for_no_enabled_rows(self) -> None:
        session = SimpleNamespace(
            execute=AsyncMock(
                return_value=SimpleNamespace(
                    scalars=lambda: SimpleNamespace(all=lambda: [])
                )
            )
        )

        self.assertEqual(await resolve_routes(session, "unknown"), [])

    async def test_replace_routes_replaces_in_input_order_in_one_transaction(self) -> None:
        rows = [
            Route(nickname="tutor-fast", position=0, provider="gemini", model="one"),
            Route(
                nickname="tutor-fast",
                position=1,
                provider="fake",
                model="two",
                enabled=False,
            ),
        ]
        session = SimpleNamespace(
            begin=MagicMock(return_value=AsyncTransaction()),
            execute=AsyncMock(
                side_effect=[
                    object(),
                    SimpleNamespace(
                        scalars=lambda: SimpleNamespace(all=lambda: rows)
                    ),
                ]
            ),
            add_all=MagicMock(),
            flush=AsyncMock(),
        )

        result = await replace_routes(
            session,
            "tutor-fast",
            [
                RouteSpec(provider="gemini", model="one"),
                RouteSpec(provider="fake", model="two", enabled=False),
            ],
        )

        self.assertEqual(result, rows)
        session.begin.assert_called_once_with()
        inserted = session.add_all.call_args.args[0]
        self.assertEqual([route.position for route in inserted], [0, 1])
        self.assertEqual([route.provider for route in inserted], ["gemini", "fake"])
        self.assertEqual([route.enabled for route in inserted], [True, False])

    async def test_replace_routes_rejects_empty_list(self) -> None:
        session = SimpleNamespace()

        with self.assertRaises(ValueError):
            await replace_routes(session, "tutor-fast", [])

    def test_route_input_validates_provider_and_nonblank_model(self) -> None:
        with self.assertRaises(ValidationError):
            RouteInput(provider="other", model="model")
        with self.assertRaises(ValidationError):
            RouteInput(provider="fake", model="   ")


if __name__ == "__main__":
    unittest.main()
