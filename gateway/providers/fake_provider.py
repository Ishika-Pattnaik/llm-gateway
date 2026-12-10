import json
from collections.abc import AsyncGenerator

import httpx
from pydantic import BaseModel, ValidationError

from gateway.providers.base import (
    ProviderError,
    ProviderErrorType,
    error_type_from_status,
)
from gateway.schemas import (
    ChatMessage,
    ChatRequest,
    ChatStreamChunk,
    ProviderResult,
)


PROVIDER_TIMEOUT = httpx.Timeout(
    connect=2.0,
    read=30.0,
    write=5.0,
    pool=2.0,
)


class FakeProviderResponse(BaseModel):
    answer: str


class FakeProviderAdapter:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")

    async def complete(
        self,
        request: ChatRequest,
        client: httpx.AsyncClient,
        *,
        model: str,
        api_key: str | None,
    ) -> ProviderResult:
        del model, api_key
        user_message = next(
            message.content
            for message in reversed(request.messages)
            if message.role == "user"
        )

        try:
            response = await client.post(
                f"{self.base_url}/chat",
                json={"message": user_message},
                timeout=PROVIDER_TIMEOUT,
            )
            response.raise_for_status()
            provider_response = FakeProviderResponse.model_validate(response.json())
        except httpx.TimeoutException as exc:
            raise ProviderError(
                ProviderErrorType.timeout,
                "The fake provider timed out.",
            ) from exc
        except httpx.RequestError as exc:
            raise ProviderError(
                ProviderErrorType.provider_unavailable,
                "The fake provider could not be reached.",
            ) from exc
        except httpx.HTTPStatusError as exc:
            raise ProviderError(
                error_type_from_status(exc.response.status_code),
                "The fake provider returned an error.",
            ) from exc
        except (json.JSONDecodeError, ValidationError) as exc:
            raise ProviderError(
                ProviderErrorType.unknown,
                "The fake provider returned an invalid response.",
            ) from exc

        return ProviderResult(
            message=ChatMessage(role="assistant", content=provider_response.answer)
        )

    async def stream(
        self,
        request: ChatRequest,
        client: httpx.AsyncClient,
        *,
        model: str,
        api_key: str | None,
    ) -> AsyncGenerator[ChatStreamChunk, None]:
        del model, api_key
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
                timeout=PROVIDER_TIMEOUT,
            ) as response:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if not line.startswith("data:"):
                        continue

                    try:
                        event = json.loads(line.removeprefix("data:").strip())
                    except json.JSONDecodeError as exc:
                        raise ProviderError(
                            ProviderErrorType.unknown,
                            "The fake provider returned invalid stream data.",
                        ) from exc

                    if not isinstance(event, dict):
                        raise ProviderError(
                            ProviderErrorType.unknown,
                            "The fake provider returned invalid stream data.",
                        )

                    if "error" in event:
                        raise ProviderError(
                            ProviderErrorType.unknown,
                            str(event["error"]),
                        )

                    if "text" in event:
                        if not isinstance(event["text"], str):
                            raise ProviderError(
                                ProviderErrorType.unknown,
                                "The fake provider returned invalid stream data.",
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
                                ProviderErrorType.unknown,
                                "The fake provider returned incomplete usage data.",
                            ) from exc

                        if (
                            not isinstance(finish_reason, str)
                            or not isinstance(input_tokens, int)
                            or not isinstance(output_tokens, int)
                            or not isinstance(total_tokens, int)
                        ):
                            raise ProviderError(
                                ProviderErrorType.unknown,
                                "The fake provider returned invalid usage data.",
                            )

                        yield {
                            "finish_reason": finish_reason,
                            "input_tokens": input_tokens,
                            "output_tokens": output_tokens,
                            "total_tokens": total_tokens,
                        }
                        final_received = True
                        break
        except httpx.TimeoutException as exc:
            raise ProviderError(
                ProviderErrorType.timeout,
                "The fake provider timed out.",
            ) from exc
        except httpx.RequestError as exc:
            raise ProviderError(
                ProviderErrorType.provider_unavailable,
                "The fake provider could not be reached.",
            ) from exc
        except httpx.HTTPStatusError as exc:
            raise ProviderError(
                error_type_from_status(exc.response.status_code),
                "The fake provider returned an error.",
            ) from exc

        if not final_received:
            raise ProviderError(
                ProviderErrorType.unknown,
                "The fake provider ended the stream without final usage data.",
            )
