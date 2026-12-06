import asyncio
import os
import random

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel


def read_settings() -> tuple[int, float]:
    try:
        delay_ms = int(os.getenv("FAKE_PROVIDER_DELAY_MS", "250"))
        failure_rate_percent = float(
            os.getenv("FAKE_PROVIDER_FAILURE_RATE_PERCENT", "0")
        )
    except ValueError as exc:
        raise ValueError(
            "FAKE_PROVIDER_DELAY_MS must be an integer and "
            "FAKE_PROVIDER_FAILURE_RATE_PERCENT must be a number"
        ) from exc

    if delay_ms < 0:
        raise ValueError("FAKE_PROVIDER_DELAY_MS must not be negative")
    if not 0 <= failure_rate_percent <= 100:
        raise ValueError(
            "FAKE_PROVIDER_FAILURE_RATE_PERCENT must be between 0 and 100"
        )

    return delay_ms, failure_rate_percent


DELAY_MS, FAILURE_RATE_PERCENT = read_settings()

app = FastAPI(title="Fake Provider")


class ChatRequest(BaseModel):
    message: str


class ChatResponse(BaseModel):
    answer: str


@app.post("/chat", response_model=ChatResponse)
async def chat(request: ChatRequest) -> ChatResponse:
    await asyncio.sleep(DELAY_MS / 1000)

    if random.random() < FAILURE_RATE_PERCENT / 100:
        raise HTTPException(status_code=503, detail="Simulated provider failure")

    return ChatResponse(answer=f"Fake provider reply: {request.message}")
