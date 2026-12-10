import unittest
from unittest.mock import patch

import httpx

from fake_provider.main import app as fake_provider_app
from gateway.providers.base import ProviderError
from gateway.providers.fake_provider import FakeProviderAdapter
from gateway.schemas import ChatRequest


class FakeProviderAdapterStreamingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=fake_provider_app),
            base_url="http://fake-provider",
        )
        self.adapter = FakeProviderAdapter(
            base_url="http://fake-provider",
        )
        self.request = ChatRequest(
            model="test-fake",
            messages=[{"role": "user", "content": "hello world"}],
        )

    async def asyncTearDown(self) -> None:
        await self.client.aclose()

    async def test_stream_translates_text_and_final_usage(self) -> None:
        chunks = []
        with (
            patch("fake_provider.main.STREAM_DELAY_MS", 0),
            patch("fake_provider.main.STREAM_FAILURE_AFTER_PIECES", 0),
        ):
            async for chunk in self.adapter.stream(
                self.request,
                self.client,
                model="fake-model",
                api_key=None,
            ):
                chunks.append(chunk)

        self.assertEqual(
            "".join(chunk["text"] for chunk in chunks if "text" in chunk),
            "Fake provider reply: hello world",
        )
        self.assertEqual(
            chunks[-1],
            {
                "finish_reason": "stop",
                "input_tokens": 2,
                "output_tokens": 5,
                "total_tokens": 7,
            },
        )

    async def test_midstream_provider_error_is_raised(self) -> None:
        chunks = []
        with (
            patch("fake_provider.main.STREAM_DELAY_MS", 0),
            patch("fake_provider.main.STREAM_FAILURE_AFTER_PIECES", 2),
            self.assertRaises(ProviderError) as error,
        ):
            async for chunk in self.adapter.stream(
                self.request,
                self.client,
                model="fake-model",
                api_key=None,
            ):
                chunks.append(chunk)

        self.assertEqual(sum("text" in chunk for chunk in chunks), 2)
        self.assertEqual(error.exception.code, "unknown")
