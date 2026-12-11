from collections.abc import AsyncGenerator
from enum import StrEnum
from typing import Protocol

from httpx import AsyncClient

from gateway.errors import ErrorScope, GatewayError
from gateway.schemas import ChatRequest, ChatStreamChunk, ProviderResult


class ProviderErrorType(StrEnum):
    rate_limited = "rate_limited"
    provider_unavailable = "provider_unavailable"
    timeout = "timeout"
    bad_request = "bad_request"
    provider_auth_failed = "provider_auth_failed"
    unknown = "unknown"
    UNKNOWN = "unknown"


def error_type_from_status(status: int) -> ProviderErrorType:
    if status == 429:
        return ProviderErrorType.rate_limited
    if status in (401, 403):
        return ProviderErrorType.provider_auth_failed
    if status in (400, 404, 413, 422):
        return ProviderErrorType.bad_request
    if status in (408, 504):
        return ProviderErrorType.timeout
    if status >= 500:
        return ProviderErrorType.provider_unavailable
    return ProviderErrorType.unknown


class ProviderAdapter(Protocol):
    async def complete(
        self,
        request: ChatRequest,
        client: AsyncClient,
        *,
        model: str,
        api_key: str | None,
    ) -> ProviderResult: ...

    def stream(
        self,
        request: ChatRequest,
        client: AsyncClient,
        *,
        model: str,
        api_key: str | None,
    ) -> AsyncGenerator[ChatStreamChunk, None]: ...


class ProviderError(GatewayError):
    def __init__(self, code: ProviderErrorType, message: str) -> None:
        status_code = {
            ProviderErrorType.rate_limited: 429,
            ProviderErrorType.provider_unavailable: 503,
            ProviderErrorType.timeout: 504,
            ProviderErrorType.bad_request: 400,
            ProviderErrorType.provider_auth_failed: 502,
            ProviderErrorType.unknown: 502,
        }[code]
        retryable = code in (
            ProviderErrorType.rate_limited,
            ProviderErrorType.provider_unavailable,
            ProviderErrorType.timeout,
        )
        scope = {
            ProviderErrorType.rate_limited: ErrorScope.MODEL,
            ProviderErrorType.provider_unavailable: ErrorScope.MODEL,
            ProviderErrorType.timeout: ErrorScope.MODEL,
            ProviderErrorType.bad_request: ErrorScope.REQUEST,
            ProviderErrorType.provider_auth_failed: ErrorScope.KEY,
            ProviderErrorType.unknown: ErrorScope.MODEL,
        }[code]
        super().__init__(
            message,
            code=code.value,
            status_code=status_code,
            retryable=retryable,
            scope=scope,
        )
        self.code = code
