import json

import httpx
from pydantic import BaseModel, ValidationError

from gateway.providers.base import ProviderError
from gateway.schemas import ChatMessage, ChatRequest


class FakeProviderResponse(BaseModel):
    answer: str


class FakeProviderAdapter:
    def __init__(self, base_url: str, timeout_seconds: float) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds

    async def complete(self, request: ChatRequest) -> ChatMessage:
        user_message = next(
            message.content
            for message in reversed(request.messages)
            if message.role == "user"
        )

        try:
            async with httpx.AsyncClient(timeout=self.timeout_seconds) as client:
                response = await client.post(
                    f"{self.base_url}/chat",
                    json={"message": user_message},
                )
            response.raise_for_status()
            provider_response = FakeProviderResponse.model_validate(response.json())
        except httpx.RequestError as exc:
            raise ProviderError(
                code="provider_unavailable",
                message="The fake provider could not be reached.",
                status_code=503,
            ) from exc
        except httpx.HTTPStatusError as exc:
            raise ProviderError(
                code="provider_error",
                message="The fake provider returned an error.",
                status_code=502,
            ) from exc
        except (json.JSONDecodeError, ValidationError) as exc:
            raise ProviderError(
                code="provider_error",
                message="The fake provider returned an invalid response.",
                status_code=502,
            ) from exc

        return ChatMessage(role="assistant", content=provider_response.answer)
