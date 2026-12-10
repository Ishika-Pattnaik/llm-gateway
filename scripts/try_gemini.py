import asyncio
import os
import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gateway.providers.gemini_provider import GeminiAdapter
from gateway.schemas import ChatRequest


async def main() -> None:
    api_key = os.getenv("GEMINI_API_KEY")
    model = os.getenv("GEMINI_MODEL") or os.getenv("GEMINI_MODEL_NAME")
    if not api_key:
        raise RuntimeError("GEMINI_API_KEY is required")
    if not model:
        raise RuntimeError("GEMINI_MODEL or GEMINI_MODEL_NAME is required")

    request = ChatRequest(
        model=model,
        messages=[
            {"role": "user", "content": "Say hello in five words"},
        ],
    )
    adapter = GeminiAdapter()

    async with httpx.AsyncClient() as client:
        result = await adapter.complete(
            request,
            client,
            model=model,
            api_key=api_key,
        )
        print("Complete:", result.model_dump())

        chunks = []
        async for chunk in adapter.stream(
            request,
            client,
            model=model,
            api_key=api_key,
        ):
            chunks.append(chunk)
        print("Stream:", chunks)


if __name__ == "__main__":
    asyncio.run(main())
