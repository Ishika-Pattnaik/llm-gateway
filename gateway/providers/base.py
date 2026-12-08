from collections.abc import AsyncGenerator
from typing import Protocol

from httpx import AsyncClient

from gateway.schemas import ChatMessage, ChatRequest, ChatStreamChunk


class ProviderAdapter(Protocol):
    async def complete(self, request: ChatRequest) -> ChatMessage: ...

    def stream(
        self,
        request: ChatRequest,
        client: AsyncClient,
    ) -> AsyncGenerator[ChatStreamChunk, None]: ...


class ProviderError(Exception):
    def __init__(self, code: str, message: str, status_code: int) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
