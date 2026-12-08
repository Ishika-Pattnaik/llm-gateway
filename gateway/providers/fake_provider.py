import json
from collections.abc import AsyncGenerator

import httpx
from pydantic import BaseModel, ValidationError

from gateway.providers.base import ProviderError
from gateway.schemas import ChatMessage, ChatRequest, ChatStreamChunk


class FakeProviderResponse(BaseModel):
    answer: str


class FakeProviderAdapter:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")

    async def complete(
        self,
        request: ChatRequest,
        client: httpx.AsyncClient,
    ) -> ChatMessage:
        user_message = next(
            message.content
            for message in reversed(request.messages)
            if message.role == "user"
        )

        try:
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

    async def stream(
        self,
        request: ChatRequest,
        client: httpx.AsyncClient,
    ) -> AsyncGenerator[ChatStreamChunk, None]:
        user_message = next(
            message.content
            for message in reversed(request.messages)
            if message.role == "user"
        )
        final_received = False

        try:
            async with client.stream(
                "POST",
                f"{self.base_url}/chat/stream",
                json={"message": user_message},
            ) as response:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if not line.startswith("data:"):
                        continue

                    try:
                        event = json.loads(line.removeprefix("data:").strip())
                    except json.JSONDecodeError as exc:
                        raise ProviderError(
                            code="provider_error",
                            message="The fake provider returned invalid stream data.",
                            status_code=502,
                        ) from exc

                    if not isinstance(event, dict):
                        raise ProviderError(
                            code="provider_error",
                            message="The fake provider returned invalid stream data.",
                            status_code=502,
                        )

                    if "error" in event:
                        raise ProviderError(
                            code="provider_error",
                            message=str(event["error"]),
                            status_code=502,
                        )

                    if "text" in event:
                        if not isinstance(event["text"], str):
                            raise ProviderError(
                                code="provider_error",
                                message="The fake provider returned invalid stream data.",
                                status_code=502,
                            )
                        yield {"text": event["text"]}
                        continue

                    if "finish_reason" in event:
                        try:
                            finish_reason = event["finish_reason"]
                            input_tokens = event["input_tokens"]
                            output_tokens = event["output_tokens"]
                            total_tokens = event["total_tokens"]
                        except KeyError as exc:
                            raise ProviderError(
                                code="provider_error",
                                message="The fake provider returned incomplete usage data.",
                                status_code=502,
                            ) from exc

                        if (
                            not isinstance(finish_reason, str)
                            or not isinstance(input_tokens, int)
                            or not isinstance(output_tokens, int)
                            or not isinstance(total_tokens, int)
                        ):
                            raise ProviderError(
                                code="provider_error",
                                message="The fake provider returned invalid usage data.",
                                status_code=502,
                            )

                        yield {
                            "finish_reason": finish_reason,
                            "input_tokens": input_tokens,
                            "output_tokens": output_tokens,
                            "total_tokens": total_tokens,
                        }
                        final_received = True
                        break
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

        if not final_received:
            raise ProviderError(
                code="provider_error",
                message="The fake provider ended the stream without final usage data.",
                status_code=502,
            )
