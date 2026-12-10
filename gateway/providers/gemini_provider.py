import json
from collections.abc import AsyncGenerator

import httpx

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
    Usage,
)


GEMINI_BASE_URL = "https://generativelanguage.googleapis.com/v1beta"

PROVIDER_TIMEOUT = httpx.Timeout(
    connect=2.0,
    read=30.0,
    write=5.0,
    pool=2.0,
)


class GeminiAdapter:
    def __init__(self, base_url: str = GEMINI_BASE_URL) -> None:
        self.base_url = base_url.rstrip("/")

    def _request_parts(
        self,
        request: ChatRequest,
    ) -> tuple[dict[str, object], dict[str, str] | None]:
        system_text = "\n".join(
            message.content
            for message in request.messages
            if message.role == "system"
        )
        contents: list[dict[str, object]] = [
            {
                "role": "model" if message.role == "assistant" else "user",
                "parts": [{"text": message.content}],
            }
            for message in request.messages
            if message.role != "system"
        ]
        system_instruction = (
            {"parts": [{"text": system_text}]}
            if system_text
            else None
        )
        return {"contents": contents}, system_instruction

    def _headers(self, api_key: str | None) -> dict[str, str]:
        return {"x-goog-api-key": api_key or ""}

    async def complete(
        self,
        request: ChatRequest,
        client: httpx.AsyncClient,
        *,
        model: str,
        api_key: str | None,
    ) -> ProviderResult:
        body, system_instruction = self._request_parts(request)
        if system_instruction is not None:
            body["systemInstruction"] = system_instruction

        try:
            response = await client.post(
                f"{self.base_url}/models/{model}:generateContent",
                headers=self._headers(api_key),
                json=body,
                timeout=PROVIDER_TIMEOUT,
            )
            response.raise_for_status()
            try:
                data = response.json()
            except (json.JSONDecodeError, ValueError) as exc:
                raise ProviderError(
                    ProviderErrorType.unknown,
                    "Gemini returned invalid JSON.",
                ) from exc
        except httpx.TimeoutException as exc:
            raise ProviderError(
                ProviderErrorType.timeout,
                "Gemini timed out.",
            ) from exc
        except httpx.RequestError as exc:
            raise ProviderError(
                ProviderErrorType.provider_unavailable,
                "Gemini could not be reached.",
            ) from exc
        except httpx.HTTPStatusError as exc:
            error_type = error_type_from_status(exc.response.status_code)
            if exc.response.status_code == 400:
                try:
                    error_body = exc.response.json()
                except (json.JSONDecodeError, ValueError):
                    error_body = None
                if isinstance(error_body, dict):
                    rendered_error = json.dumps(error_body)
                    if "API_KEY_INVALID" in rendered_error:
                        error_type = ProviderErrorType.provider_auth_failed
            raise ProviderError(
                error_type,
                "Gemini returned an error.",
            ) from exc

        if not isinstance(data, dict):
            raise ProviderError(
                ProviderErrorType.unknown,
                "Gemini returned invalid JSON.",
            )

        candidates = data.get("candidates")
        if not isinstance(candidates, list) or not candidates:
            raise ProviderError(
                ProviderErrorType.bad_request,
                "Gemini returned no answer for this prompt.",
            )

        candidate = candidates[0]
        if not isinstance(candidate, dict):
            raise ProviderError(
                ProviderErrorType.bad_request,
                "Gemini returned no answer for this prompt.",
            )

        content = candidate.get("content")
        parts = content.get("parts", []) if isinstance(content, dict) else []
        text_parts = [
            part["text"]
            for part in parts
            if isinstance(part, dict)
            and isinstance(part.get("text"), str)
        ]
        answer = "".join(text_parts)
        if not answer:
            raise ProviderError(
                ProviderErrorType.bad_request,
                "Gemini returned no answer for this prompt.",
            )
        message = ChatMessage(role="assistant", content=answer)
        finish_reason = candidate.get("finishReason")
        if not isinstance(finish_reason, str):
            finish_reason = None

        usage_metadata = data.get("usageMetadata")
        usage_metadata = usage_metadata if isinstance(usage_metadata, dict) else {}
        usage = Usage(
            input_tokens=(
                usage_metadata.get("promptTokenCount")
                if isinstance(usage_metadata.get("promptTokenCount"), int)
                else None
            ),
            output_tokens=(
                usage_metadata.get("candidatesTokenCount")
                if isinstance(usage_metadata.get("candidatesTokenCount"), int)
                else None
            ),
            total_tokens=(
                usage_metadata.get("totalTokenCount")
                if isinstance(usage_metadata.get("totalTokenCount"), int)
                else None
            ),
        )

        return ProviderResult(
            message=message,
            finish_reason=finish_reason,
            usage=usage,
        )

    async def stream(
        self,
        request: ChatRequest,
        client: httpx.AsyncClient,
        *,
        model: str,
        api_key: str | None,
    ) -> AsyncGenerator[ChatStreamChunk, None]:
        body, system_instruction = self._request_parts(request)
        if system_instruction is not None:
            body["systemInstruction"] = system_instruction

        finish_reason: str | None = None
        input_tokens: int | None = None
        output_tokens: int | None = None
        total_tokens: int | None = None
        try:
            async with client.stream(
                "POST",
                (
                    f"{self.base_url}/models/{model}"
                    ":streamGenerateContent?alt=sse"
                ),
                headers=self._headers(api_key),
                json=body,
                timeout=PROVIDER_TIMEOUT,
            ) as response:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if not line or not line.startswith("data:"):
                        continue

                    try:
                        event = json.loads(line.removeprefix("data:").strip())
                    except json.JSONDecodeError as exc:
                        raise ProviderError(
                            ProviderErrorType.unknown,
                            "Gemini returned invalid stream data.",
                        ) from exc

                    if not isinstance(event, dict):
                        raise ProviderError(
                            ProviderErrorType.unknown,
                            "Gemini returned invalid stream data.",
                        )

                    candidates = event.get("candidates")
                    if "candidates" in event and (
                        not isinstance(candidates, list) or not candidates
                    ):
                        raise ProviderError(
                            ProviderErrorType.bad_request,
                            "Gemini returned no answer for this prompt.",
                        )
                    if isinstance(candidates, list) and candidates:
                        candidate = candidates[0]
                        if isinstance(candidate, dict):
                            candidate_finish_reason = candidate.get("finishReason")
                            if isinstance(candidate_finish_reason, str):
                                finish_reason = candidate_finish_reason

                            content = candidate.get("content")
                            parts = (
                                content.get("parts", [])
                                if isinstance(content, dict)
                                else []
                            )
                            text_parts = [
                                part["text"]
                                for part in parts
                                if isinstance(part, dict)
                                and isinstance(part.get("text"), str)
                            ]
                            if text_parts:
                                yield {"text": "".join(text_parts)}

                    usage_metadata = event.get("usageMetadata")
                    if isinstance(usage_metadata, dict):
                        prompt_tokens = usage_metadata.get("promptTokenCount")
                        candidates_tokens = usage_metadata.get("candidatesTokenCount")
                        total_usage_tokens = usage_metadata.get("totalTokenCount")
                        input_tokens = (
                            prompt_tokens
                            if isinstance(prompt_tokens, int)
                            else None
                        )
                        output_tokens = (
                            candidates_tokens
                            if isinstance(candidates_tokens, int)
                            else None
                        )
                        total_tokens = (
                            total_usage_tokens
                            if isinstance(total_usage_tokens, int)
                            else None
                        )
        except httpx.TimeoutException as exc:
            raise ProviderError(
                ProviderErrorType.timeout,
                "Gemini timed out.",
            ) from exc
        except httpx.RequestError as exc:
            raise ProviderError(
                ProviderErrorType.provider_unavailable,
                "Gemini could not be reached.",
            ) from exc
        except httpx.HTTPStatusError as exc:
            error_type = error_type_from_status(exc.response.status_code)
            if exc.response.status_code == 400:
                try:
                    error_body = exc.response.json()
                except (json.JSONDecodeError, ValueError):
                    error_body = None
                if isinstance(error_body, dict):
                    rendered_error = json.dumps(error_body)
                    if "API_KEY_INVALID" in rendered_error:
                        error_type = ProviderErrorType.provider_auth_failed
            raise ProviderError(
                error_type,
                "Gemini returned an error.",
            ) from exc

        yield {
            "finish_reason": finish_reason or "",
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "total_tokens": total_tokens,
        }
