import asyncio
import json
import os
import random
from collections.abc import AsyncIterator

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from starlette.responses import StreamingResponse


def read_settings() -> tuple[int, float, int, int]:
    try:
        delay_ms = int(os.getenv("FAKE_PROVIDER_DELAY_MS", "250"))
        failure_rate_percent = float(
            os.getenv("FAKE_PROVIDER_FAILURE_RATE_PERCENT", "0")
        )
        stream_delay_ms = int(os.getenv("FAKE_PROVIDER_STREAM_DELAY_MS", "100"))
        stream_failure_after_pieces = int(
            os.getenv("FAKE_PROVIDER_STREAM_FAILURE_AFTER_PIECES", "0")
        )
    except ValueError as exc:
        raise ValueError(
            "Provider delays and stream failure threshold must be integers, "
            "and FAKE_PROVIDER_FAILURE_RATE_PERCENT must be a number"
        ) from exc

    if delay_ms < 0:
        raise ValueError("FAKE_PROVIDER_DELAY_MS must not be negative")
    if stream_delay_ms < 0:
        raise ValueError("FAKE_PROVIDER_STREAM_DELAY_MS must not be negative")
    if stream_failure_after_pieces < 0:
        raise ValueError(
            "FAKE_PROVIDER_STREAM_FAILURE_AFTER_PIECES must not be negative"
        )
    if not 0 <= failure_rate_percent <= 100:
        raise ValueError(
            "FAKE_PROVIDER_FAILURE_RATE_PERCENT must be between 0 and 100"
        )

    return (
        delay_ms,
        failure_rate_percent,
        stream_delay_ms,
        stream_failure_after_pieces,
    )


(
    DELAY_MS,
    FAILURE_RATE_PERCENT,
    STREAM_DELAY_MS,
    STREAM_FAILURE_AFTER_PIECES,
) = read_settings()

app = FastAPI(title="Fake Provider")
STREAM_PIECE_SIZE = 8
FAILURE_MODE_DELAY_SECONDS = 5
FAKE_FLAKY_REQUEST_COUNT = 0


class ChatRequest(BaseModel):
    message: str
    model: str = "fake-model"


class ChatResponse(BaseModel):
    answer: str


async def apply_model_failure_mode(model: str) -> None:
    global FAKE_FLAKY_REQUEST_COUNT

    if model == "fake-slow":
        await asyncio.sleep(FAILURE_MODE_DELAY_SECONDS)
        return
    if model == "fake-hang":
        await asyncio.Event().wait()

    if model == "fake-flaky":
        FAKE_FLAKY_REQUEST_COUNT += 1
        if FAKE_FLAKY_REQUEST_COUNT % 3:
            raise HTTPException(
                status_code=500,
                detail="Simulated intermittent provider failure",
            )

    status_code = {
        "fake-429": 429,
        "fake-500": 500,
        "fake-500b": 500,
        "fake-500c": 500,
        "fake-400": 400,
    }.get(model)
    if status_code is not None:
        headers = {"Retry-After": "2"} if status_code == 429 else None
        raise HTTPException(
            status_code=status_code,
            detail="Simulated provider failure",
            headers=headers,
        )


@app.post("/chat", response_model=ChatResponse)
async def chat(request: ChatRequest) -> ChatResponse:
    await apply_model_failure_mode(request.model)
    if request.model != "fake-slow":
        await asyncio.sleep(DELAY_MS / 1000)

    if random.random() < FAILURE_RATE_PERCENT / 100:
        raise HTTPException(status_code=503, detail="Simulated provider failure")

    return ChatResponse(answer=f"Fake provider reply: {request.message}")


def sse_event(data: dict[str, int | str]) -> str:
    return f"data: {json.dumps(data)}\n\n"


@app.post("/chat/stream")
async def chat_stream(request: ChatRequest) -> StreamingResponse:
    await apply_model_failure_mode(request.model)
    if random.random() < FAILURE_RATE_PERCENT / 100:
        raise HTTPException(status_code=503, detail="Simulated provider failure")

    answer = f"Fake provider reply: {request.message}"

    async def generate() -> AsyncIterator[str]:
        pieces_sent = 0
        for offset in range(0, len(answer), STREAM_PIECE_SIZE):
            if pieces_sent:
                await asyncio.sleep(STREAM_DELAY_MS / 1000)

            piece = answer[offset : offset + STREAM_PIECE_SIZE]
            yield sse_event({"text": piece})
            pieces_sent += 1

            if request.model == "fake-stream-break" and pieces_sent >= 3:
                raise ConnectionError("Simulated provider stream disconnect")

            if (
                STREAM_FAILURE_AFTER_PIECES
                and pieces_sent >= STREAM_FAILURE_AFTER_PIECES
            ):
                yield sse_event(
                    {"error": "Simulated provider failure during stream"}
                )
                return

        input_tokens = len(request.message.split())
        output_tokens = len(answer.split())
        yield sse_event(
            {
                "finish_reason": "stop",
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "total_tokens": input_tokens + output_tokens,
            }
        )

    return StreamingResponse(generate(), media_type="text/event-stream")
