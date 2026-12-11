import unittest
from unittest.mock import AsyncMock, call, patch

from gateway.errors import (
    ProviderBadRequest,
    ProviderRateLimited,
    ProviderServerError,
)
from gateway.main import _retry_provider_call


class ProviderRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_retries_retryable_errors_with_exponential_backoff_and_jitter(self) -> None:
        operation = AsyncMock(
            side_effect=[
                ProviderServerError(),
                ProviderServerError(),
                "success",
            ]
        )
        with (
            patch("gateway.main.MAX_ATTEMPTS", 3),
            patch("gateway.main.BACKOFF_BASE", 0.5),
            patch("gateway.main.BACKOFF_MAX", 8),
            patch("gateway.main.random.uniform", side_effect=[0.1, 0.1]),
            patch("gateway.main.asyncio.sleep", new_callable=AsyncMock) as sleep,
            self.assertLogs("gateway.main", level="WARNING") as logs,
        ):
            result = await _retry_provider_call(operation)

        self.assertEqual(result, "success")
        self.assertEqual(operation.await_count, 3)
        self.assertEqual(sleep.await_args_list, [call(0.6), call(1.1)])
        self.assertEqual(len(logs.output), 2)
        self.assertIn("attempt 1/3 failed (ProviderServerError), waiting 0.6s", logs.output[0])

    async def test_non_retryable_error_is_raised_without_retry(self) -> None:
        error = ProviderBadRequest()
        operation = AsyncMock(side_effect=error)
        with (
            patch("gateway.main.MAX_ATTEMPTS", 3),
            patch("gateway.main.asyncio.sleep", new_callable=AsyncMock) as sleep,
        ):
            with self.assertRaises(ProviderBadRequest) as caught:
                await _retry_provider_call(operation)

        self.assertIs(caught.exception, error)
        operation.assert_awaited_once()
        sleep.assert_not_awaited()

    async def test_retry_after_is_a_minimum_even_when_above_backoff_cap(self) -> None:
        operation = AsyncMock(
            side_effect=[ProviderRateLimited(retry_after=12), "success"]
        )
        with (
            patch("gateway.main.MAX_ATTEMPTS", 2),
            patch("gateway.main.BACKOFF_BASE", 0.5),
            patch("gateway.main.BACKOFF_MAX", 0.75),
            patch("gateway.main.random.uniform", return_value=0),
            patch("gateway.main.asyncio.sleep", new_callable=AsyncMock) as sleep,
        ):
            result = await _retry_provider_call(operation)

        self.assertEqual(result, "success")
        sleep.assert_awaited_once_with(12)

    async def test_exhaustion_raises_last_error_without_an_extra_wait(self) -> None:
        first_error = ProviderServerError("first")
        last_error = ProviderServerError("last")
        operation = AsyncMock(side_effect=[first_error, last_error])
        with (
            patch("gateway.main.MAX_ATTEMPTS", 2),
            patch("gateway.main.BACKOFF_BASE", 0.5),
            patch("gateway.main.BACKOFF_MAX", 8),
            patch("gateway.main.random.uniform", return_value=0),
            patch("gateway.main.asyncio.sleep", new_callable=AsyncMock) as sleep,
        ):
            with self.assertRaises(ProviderServerError) as caught:
                await _retry_provider_call(operation)

        self.assertIs(caught.exception, last_error)
        self.assertEqual(operation.await_count, 2)
        sleep.assert_awaited_once_with(0.5)
