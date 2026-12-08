import json
import unittest
from unittest.mock import patch

import httpx

from fake_provider.main import app


def parse_events(body: str) -> list[dict[str, int | str]]:
    return [
        json.loads(event.removeprefix("data: "))
        for event in body.strip().split("\n\n")
    ]


class FakeProviderStreamingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        )

    async def asyncTearDown(self) -> None:
        await self.client.aclose()

    async def test_stream_sends_pieces_then_usage(self) -> None:
        with (
            patch("fake_provider.main.STREAM_DELAY_MS", 0),
            patch("fake_provider.main.STREAM_FAILURE_AFTER_PIECES", 0),
        ):
            response = await self.client.post(
                "/chat/stream",
                json={"message": "hello world"},
            )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.headers["content-type"].startswith("text/event-stream"))
        events = parse_events(response.text)
        text_pieces = [event["text"] for event in events if "text" in event]
        self.assertEqual("".join(text_pieces), "Fake provider reply: hello world")
        self.assertTrue(all(len(piece) <= 8 for piece in text_pieces))
        self.assertEqual(
            events[-1],
            {
                "finish_reason": "stop",
                "input_tokens": 2,
                "output_tokens": 5,
                "total_tokens": 7,
            },
        )

    async def test_stream_can_fail_after_configured_piece_count(self) -> None:
        with (
            patch("fake_provider.main.STREAM_DELAY_MS", 0),
            patch("fake_provider.main.STREAM_FAILURE_AFTER_PIECES", 2),
        ):
            response = await self.client.post(
                "/chat/stream",
                json={"message": "hello world"},
            )

        events = parse_events(response.text)
        self.assertEqual(sum("text" in event for event in events), 2)
        self.assertEqual(
            events[-1]["error"],
            "Simulated provider failure during stream",
        )

    async def test_normal_chat_response_is_unchanged(self) -> None:
        with patch("fake_provider.main.DELAY_MS", 0):
            response = await self.client.post(
                "/chat",
                json={"message": "hello world"},
            )

        self.assertEqual(
            response.json(),
            {"answer": "Fake provider reply: hello world"},
        )
