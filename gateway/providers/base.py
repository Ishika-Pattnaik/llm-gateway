from typing import Protocol

from gateway.schemas import ChatMessage, ChatRequest


class ProviderAdapter(Protocol):
    async def complete(self, request: ChatRequest) -> ChatMessage: ...


class ProviderError(Exception):
    def __init__(self, code: str, message: str, status_code: int) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
