from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum


class ErrorScope(StrEnum):
    REQUEST = "request"
    MODEL = "model"
    KEY = "key"
    PROVIDER = "provider"


class GatewayError(Exception):
    retryable = False

    def __init__(
        self,
        message: str,
        *,
        code: str = "gateway_error",
        status_code: int = 502,
        retryable: bool = False,
        scope: ErrorScope = ErrorScope.MODEL,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.error_code = code
        self.status_code = status_code
        self.retryable = retryable
        self.scope = scope


class ProviderTimeout(GatewayError):
    def __init__(self, message: str = "The provider timed out.") -> None:
        super().__init__(
            message,
            code="timeout",
            status_code=504,
            retryable=True,
            scope=ErrorScope.MODEL,
        )


class ProviderRateLimited(GatewayError):
    def __init__(
        self,
        message: str = "The provider rate-limited the request.",
        *,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(
            message,
            code="rate_limited",
            status_code=429,
            retryable=True,
            scope=ErrorScope.MODEL,
        )
        self.retry_after = retry_after


class ProviderModelNotFound(GatewayError):
    def __init__(self, message: str = "The provider model was not found.") -> None:
        super().__init__(
            message,
            code="model_not_found",
            status_code=404,
            scope=ErrorScope.MODEL,
        )


class ProviderServerError(GatewayError):
    def __init__(self, message: str = "The provider returned a server error.") -> None:
        super().__init__(
            message,
            code="provider_unavailable",
            status_code=503,
            retryable=True,
            scope=ErrorScope.MODEL,
        )


class ProviderBadRequest(GatewayError):
    def __init__(self, message: str = "The provider rejected the request.") -> None:
        super().__init__(
            message,
            code="bad_request",
            status_code=400,
            retryable=False,
            scope=ErrorScope.REQUEST,
        )


class ProviderAuthError(GatewayError):
    def __init__(self, message: str = "The provider rejected its credentials.") -> None:
        super().__init__(
            message,
            code="provider_auth_failed",
            status_code=502,
            retryable=False,
            scope=ErrorScope.KEY,
        )


class ProviderConnectionError(GatewayError):
    def __init__(self, message: str = "The provider could not be reached.") -> None:
        super().__init__(
            message,
            code="provider_unavailable",
            status_code=503,
            retryable=True,
            scope=ErrorScope.PROVIDER,
        )


def provider_error_from_http_status(
    status_code: int,
    headers: Mapping[str, str],
    provider_name: str,
    *,
    auth_error: bool = False,
) -> GatewayError:
    message = f"{provider_name} returned an HTTP {status_code} error."
    if auth_error or status_code in (401, 403):
        return ProviderAuthError(message)
    if status_code == 404:
        return ProviderModelNotFound(message)
    if status_code == 429:
        retry_after_header = headers.get("Retry-After")
        try:
            retry_after = (
                float(retry_after_header) if retry_after_header is not None else None
            )
        except ValueError:
            retry_after = None
        return ProviderRateLimited(message, retry_after=retry_after)
    if status_code in (408, 504):
        return ProviderTimeout(message)
    if 400 <= status_code < 500:
        return ProviderBadRequest(message)
    return ProviderServerError(message)
