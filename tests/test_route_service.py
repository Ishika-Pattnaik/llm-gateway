import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from pydantic import TypeAdapter, ValidationError

from gateway.route_service import RouteSpec, replace_routes, resolve_routes
from gateway.schemas import RouteInput, RouteTargetsInput


class AsyncTransaction:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        return None


class RouteServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_resolve_routes_returns_targets_in_stored_order(self) -> None:
        route = SimpleNamespace(
            targets=[
                {"provider": "gemini", "model": "m", "enabled": True},
                {"provider": "fake", "model": "fallback", "enabled": False},
            ]
        )
        session = SimpleNamespace(
            execute=AsyncMock(
                return_value=SimpleNamespace(scalar_one_or_none=lambda: route)
            )
        )

        resolved = await resolve_routes(session, "tutor-fast")

        self.assertEqual(
            resolved,
            [
                RouteSpec(provider="gemini", model="m"),
                RouteSpec(provider="fake", model="fallback", enabled=False),
            ],
        )
        statement = session.execute.await_args.args[0]
        self.assertIn("routes.nickname", str(statement))

    async def test_resolve_routes_returns_empty_for_no_enabled_rows(self) -> None:
        session = SimpleNamespace(
            execute=AsyncMock(
                return_value=SimpleNamespace(scalar_one_or_none=lambda: None)
            )
        )

        self.assertEqual(await resolve_routes(session, "unknown"), [])

    async def test_replace_routes_creates_ordered_target_list(self) -> None:
        session = SimpleNamespace(
            begin=MagicMock(return_value=AsyncTransaction()),
            execute=AsyncMock(
                return_value=SimpleNamespace(scalar_one_or_none=lambda: None)
            ),
            add=MagicMock(),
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

        self.assertEqual(
            result,
            [
                RouteSpec(provider="gemini", model="one"),
                RouteSpec(provider="fake", model="two", enabled=False),
            ],
        )
        session.begin.assert_called_once_with()
        inserted = session.add.call_args.args[0]
        self.assertEqual(inserted.nickname, "tutor-fast")
        self.assertEqual(
            inserted.targets,
            [
                {"provider": "gemini", "model": "one", "enabled": True},
                {"provider": "fake", "model": "two", "enabled": False},
            ],
        )

    async def test_replace_routes_updates_existing_target_list(self) -> None:
        route = SimpleNamespace(nickname="tutor-fast", targets=[])
        session = SimpleNamespace(
            begin=MagicMock(return_value=AsyncTransaction()),
            execute=AsyncMock(
                return_value=SimpleNamespace(
                    scalar_one_or_none=lambda: route,
                )
            ),
            add=MagicMock(),
            flush=AsyncMock(),
        )

        await replace_routes(
            session,
            "tutor-fast",
            [RouteSpec(provider="fake", model="replacement")],
        )

        self.assertEqual(
            route.targets,
            [{"provider": "fake", "model": "replacement", "enabled": True}],
        )
        session.add.assert_not_called()

    async def test_replace_routes_rejects_empty_list(self) -> None:
        session = SimpleNamespace()

        with self.assertRaises(ValueError):
            await replace_routes(session, "tutor-fast", [])

    def test_route_input_validates_provider_and_nonblank_model(self) -> None:
        with self.assertRaises(ValidationError):
            RouteInput(provider="other", model="model")
        with self.assertRaises(ValidationError):
            RouteInput(provider="fake", model="   ")

    def test_route_targets_input_requires_at_least_one_target(self) -> None:
        with self.assertRaises(ValidationError):
            RouteTargetsInput(targets=[])
        self.assertEqual(
            RouteTargetsInput(
                targets=[{"provider": "fake", "model": "model"}]
            ).targets[0].model,
            "model",
        )

    def test_route_request_accepts_wrapped_and_legacy_target_lists(self) -> None:
        request_adapter = TypeAdapter(RouteTargetsInput | list[RouteInput])
        target = {"provider": "fake", "model": "model"}

        self.assertIsInstance(
            request_adapter.validate_python({"targets": [target]}),
            RouteTargetsInput,
        )
        self.assertEqual(
            request_adapter.validate_python([target]),
            [RouteInput(**target)],
        )


if __name__ == "__main__":
    unittest.main()
