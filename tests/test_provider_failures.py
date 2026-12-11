import asyncio
import unittest
from collections.abc import AsyncIterator
from unittest.mock import AsyncMock, patch

import httpx

from fake_provider.main import (
    ChatRequest as FakeChatRequest,
    app as fake_provider_app,
    apply_model_failure_mode,
    chat_stream,
)
from gateway.errors import (
    GatewayError,
    ProviderAuthError,
    ProviderBadRequest,
    ProviderConnectionError,
    ProviderModelNotFound,
    ProviderRateLimited,
    ProviderServerError,
    ProviderTimeout,
)
from gateway.providers.fake_provider import FakeProviderAdapter
from gateway.providers.gemini_provider import GeminiAdapter
from gateway.schemas import ChatRequest


class FakeProviderFailureModeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=fake_provider_app),
            base_url="http://fake-provider",
        )
        self.adapter = FakeProviderAdapter(base_url="http://fake-provider")
        self.request = ChatRequest(
            model="test-fake",
            messages=[{"role": "user", "content": "hello world"}],
        )

    async def asyncTearDown(self) -> None:
        await self.client.aclose()

    async def test_named_http_failure_modes_and_retry_after(self) -> None:
        cases = (
            ("fake-429", ProviderRateLimited, 429, 429),
            ("fake-500", ProviderServerError, 500, 503),
            ("fake-500b", ProviderServerError, 500, 503),
            ("fake-500c", ProviderServerError, 500, 503),
            ("fake-400", ProviderBadRequest, 400, 400),
        )
        with patch("fake_provider.main.DELAY_MS", 0):
            for model, error_type, provider_status, gateway_status in cases:
                with self.subTest(model=model):
                    response = await self.client.post(
                        "/chat",
                        json={"message": "hello", "model": model},
                    )
                    self.assertEqual(response.status_code, provider_status)
                    if model == "fake-429":
                        self.assertEqual(response.headers["Retry-After"], "2")

                    with self.assertRaises(error_type) as caught:
                        await self.adapter.complete(
                            self.request,
                            self.client,
                            model=model,
                            api_key=None,
                        )
                    self.assertEqual(caught.exception.status_code, gateway_status)
                    if isinstance(caught.exception, ProviderRateLimited):
                        self.assertEqual(caught.exception.retry_after, 2)
                    if isinstance(caught.exception, ProviderBadRequest):
                        self.assertEqual(caught.exception.scope.value, "request")
                    self.assertEqual(
                        caught.exception.retryable,
                        provider_status in (429, 500),
                    )

    async def test_fake_flaky_fails_twice_then_succeeds_repeatedly(self) -> None:
        with (
            patch("fake_provider.main.FAKE_FLAKY_REQUEST_COUNT", 0),
            patch("fake_provider.main.DELAY_MS", 0),
        ):
            statuses = []
            for _ in range(6):
                response = await self.client.post(
                    "/chat",
                    json={"message": "hello", "model": "fake-flaky"},
                )
                statuses.append(response.status_code)

        self.assertEqual(statuses, [500, 500, 200, 500, 500, 200])

    async def test_fake_slow_wait_is_configurable_and_fake_hang_never_replies(self) -> None:
        with patch("fake_provider.main.asyncio.sleep", new_callable=AsyncMock) as sleep:
            await apply_model_failure_mode("fake-slow")
        sleep.assert_awaited_once_with(5)

        with (
            patch("fake_provider.main.FAILURE_MODE_DELAY_SECONDS", 0),
            patch("fake_provider.main.DELAY_MS", 0),
        ):
            result = await self.adapter.complete(
                self.request,
                self.client,
                model="fake-slow",
                api_key=None,
            )
        self.assertEqual(result.message.content, "Fake provider reply: hello world")

        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(
                self.client.post(
                    "/chat",
                    json={"message": "hello", "model": "fake-hang"},
                ),
                timeout=0.01,
            )

    async def test_fake_stream_break_drops_after_three_chunks(self) -> None:
        with (
            patch("fake_provider.main.STREAM_DELAY_MS", 0),
            patch("fake_provider.main.STREAM_FAILURE_AFTER_PIECES", 0),
        ):
            response = await chat_stream(
                FakeChatRequest(
                    message="a message long enough to make several chunks",
                    model="fake-stream-break",
                )
            )
            chunks = []
            with self.assertRaises(ConnectionError):
                async for chunk in response.body_iterator:
                    chunks.append(chunk)

        self.assertEqual(len(chunks), 3)


class ProviderErrorTranslationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.request = ChatRequest(
            model="gemini-test",
            messages=[{"role": "user", "content": "hello"}],
        )

    async def test_gemini_http_errors_use_typed_gateway_errors(self) -> None:
        cases = (
            (429, {"Retry-After": "2"}, {"error": {}}, ProviderRateLimited, True),
            (500, {}, {"error": {}}, ProviderServerError, True),
            (404, {}, {"error": {}}, ProviderModelNotFound, False),
            (400, {}, {"error": {}}, ProviderBadRequest, False),
            (
                400,
                {},
                {"error": {"message": "API_KEY_INVALID"}},
                ProviderAuthError,
                False,
            ),
        )
        for status_code, headers, body, error_type, retryable in cases:
            with self.subTest(status_code=status_code, body=body):
                transport = httpx.MockTransport(
                    lambda request: httpx.Response(
                        status_code,
                        headers=headers,
                        json=body,
                    )
                )
                async with httpx.AsyncClient(transport=transport) as client:
                    with self.assertRaises(error_type) as caught:
                        await GeminiAdapter(base_url="https://gemini.test").complete(
                            self.request,
                            client,
                            model="test",
                            api_key="key",
                        )
                self.assertIsInstance(caught.exception, GatewayError)
                self.assertEqual(caught.exception.retryable, retryable)
                expected_scope = {
                    ProviderRateLimited: "model",
                    ProviderServerError: "model",
                    ProviderModelNotFound: "model",
                    ProviderBadRequest: "request",
                    ProviderAuthError: "key",
                }[error_type]
                self.assertEqual(caught.exception.scope.value, expected_scope)
                if isinstance(caught.exception, ProviderRateLimited):
                    self.assertEqual(caught.exception.retry_after, 2)

    async def test_timeout_and_connection_errors_are_typed_and_retryable(self) -> None:
        async def timeout_handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("timed out", request=request)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(timeout_handler)
        ) as client:
            with self.assertRaises(ProviderTimeout) as caught:
                await GeminiAdapter(base_url="https://gemini.test").complete(
                    self.request,
                    client,
                    model="test",
                    api_key="key",
                )
        self.assertTrue(caught.exception.retryable)
        self.assertEqual(caught.exception.scope.value, "model")

        async def connection_handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("unreachable", request=request)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(connection_handler)
        ) as client:
            with self.assertRaises(ProviderConnectionError) as caught:
                await GeminiAdapter(base_url="https://gemini.test").complete(
                    self.request,
                    client,
                    model="test",
                    api_key="key",
                )
        self.assertTrue(caught.exception.retryable)
        self.assertEqual(caught.exception.scope.value, "provider")

    async def test_streaming_http_and_connection_errors_are_typed(self) -> None:
        def rate_limit_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                429,
                headers={"Retry-After": "2"},
                json={"error": {}},
            )

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(rate_limit_handler)
        ) as client:
            with self.assertRaises(ProviderRateLimited) as caught:
                async for _ in GeminiAdapter(
                    base_url="https://gemini.test"
                ).stream(
                    self.request,
                    client,
                    model="test",
                    api_key="key",
                ):
                    pass
        self.assertEqual(caught.exception.retry_after, 2)

        class DisconnectingStream(httpx.AsyncByteStream):
            async def __aiter__(self) -> AsyncIterator[bytes]:
                yield b'data: {"text":"partial"}\n\n'
                raise httpx.ReadError("connection dropped")

        def disconnect_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, stream=DisconnectingStream())

        fake_request = ChatRequest(
            model="test-fake",
            messages=[{"role": "user", "content": "hello"}],
        )
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(disconnect_handler)
        ) as client:
            partial_chunks = []
            with self.assertRaises(ProviderConnectionError):
                async for chunk in FakeProviderAdapter(
                    base_url="https://fake.test"
                ).stream(
                    fake_request,
                    client,
                    model="fake-stream-break",
                    api_key=None,
                ):
                    partial_chunks.append(chunk)
        self.assertEqual(partial_chunks, [{"text": "partial"}])
