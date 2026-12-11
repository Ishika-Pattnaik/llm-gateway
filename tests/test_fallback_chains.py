import unittest
from unittest.mock import patch

from gateway.errors import (
    ErrorScope,
    GatewayError,
    ProviderBadRequest,
    ProviderConnectionError,
    ProviderServerError,
)
from gateway.main import _try_target_chain
from gateway.route_service import RouteSpec


class FallbackChainTests(unittest.IsolatedAsyncioTestCase):
    async def test_model_error_falls_back_to_next_target(self) -> None:
        targets = [
            RouteSpec(provider="fake", model="fake-500"),
            RouteSpec(provider="fake", model="fake-model"),
        ]
        attempted = []

        async def invoke(target: RouteSpec) -> str:
            attempted.append(target.model)
            if target.model == "fake-500":
                raise ProviderServerError()
            return "answer"

        with self.assertLogs("gateway.main", level="WARNING") as logs:
            winner, result = await _try_target_chain(targets, invoke)

        self.assertEqual(attempted, ["fake-500", "fake-model"])
        self.assertEqual((winner.provider, winner.model, result), ("fake", "fake-model", "answer"))
        self.assertIn(
            "target 1 failed (fake-500, scope=model), falling back to target 2",
            logs.output[0],
        )

    async def test_request_error_stops_without_fallback(self) -> None:
        targets = [
            RouteSpec(provider="fake", model="fake-400"),
            RouteSpec(provider="fake", model="fake-model"),
        ]
        attempted = []

        async def invoke(target: RouteSpec) -> str:
            attempted.append(target.model)
            raise ProviderBadRequest()

        with self.assertRaises(ProviderBadRequest) as caught:
            await _try_target_chain(targets, invoke)

        self.assertEqual(attempted, ["fake-400"])
        self.assertEqual(caught.exception.scope, ErrorScope.REQUEST)

    async def test_provider_error_skips_remaining_targets_for_that_provider(self) -> None:
        targets = [
            RouteSpec(provider="fake", model="fake-500"),
            RouteSpec(provider="fake", model="fake-500b"),
            RouteSpec(provider="gemini", model="gemini-model"),
        ]
        attempted = []

        async def invoke(target: RouteSpec) -> str:
            attempted.append((target.provider, target.model))
            if target.provider == "fake":
                raise ProviderConnectionError()
            return "Gemini answer"

        winner, result = await _try_target_chain(targets, invoke)

        self.assertEqual(
            attempted,
            [("fake", "fake-500"), ("gemini", "gemini-model")],
        )
        self.assertEqual((winner.provider, result), ("gemini", "Gemini answer"))

    async def test_two_failed_models_mark_provider_down(self) -> None:
        targets = [
            RouteSpec(provider="fake", model="fake-500"),
            RouteSpec(provider="fake", model="fake-500b"),
            RouteSpec(provider="fake", model="fake-500c"),
            RouteSpec(provider="gemini", model="gemini-model"),
        ]
        attempted = []

        async def invoke(target: RouteSpec) -> str:
            attempted.append((target.provider, target.model))
            if target.provider == "fake":
                raise ProviderServerError()
            return "Gemini answer"

        with self.assertLogs("gateway.main", level="WARNING") as logs:
            winner, result = await _try_target_chain(targets, invoke)

        self.assertEqual(
            attempted,
            [
                ("fake", "fake-500"),
                ("fake", "fake-500b"),
                ("gemini", "gemini-model"),
            ],
        )
        self.assertEqual((winner.provider, result), ("gemini", "Gemini answer"))
        self.assertIn(
            "target 2 failed (fake-500b, scope=model), falling back to target 4",
            logs.output[1],
        )

    async def test_all_failures_return_one_clear_error(self) -> None:
        targets = [
            RouteSpec(provider="fake", model="fake-500"),
            RouteSpec(provider="fake", model="fake-500b"),
            RouteSpec(provider="fake", model="fake-500c"),
        ]

        async def invoke(target: RouteSpec) -> str:
            raise ProviderServerError(f"{target.model} failed")

        with patch("gateway.main.MAX_ATTEMPTS", 1):
            with self.assertRaises(GatewayError) as caught:
                await _try_target_chain(targets, invoke)

        self.assertEqual(caught.exception.error_code, "fallback_exhausted")
        self.assertIn("All fallback targets failed", caught.exception.message)
        self.assertEqual(caught.exception.scope, ErrorScope.MODEL)


if __name__ == "__main__":
    unittest.main()
