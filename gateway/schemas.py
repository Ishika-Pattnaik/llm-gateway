from datetime import datetime
from typing import Literal, TypedDict

from pydantic import BaseModel, Field, field_validator, model_validator

from gateway.route_service import ALLOWED_ROUTE_PROVIDERS


class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str = Field(min_length=1)


class ChatRequest(BaseModel):
    model: str = Field(min_length=1)
    stream: bool = False
    messages: list[ChatMessage] = Field(min_length=1)

    @model_validator(mode="after")
    def requires_user_message(self) -> "ChatRequest":
        if not any(message.role == "user" for message in self.messages):
            raise ValueError("At least one user message is required.")
        return self


class ChatTarget(BaseModel):
    provider: str
    model: str


class ChatResponse(BaseModel):
    id: str
    model: str
    message: ChatMessage
    target: ChatTarget


class Usage(BaseModel):
    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None


class ProviderResult(BaseModel):
    message: ChatMessage
    finish_reason: str | None = None
    usage: Usage | None = None


class TextStreamChunk(TypedDict):
    text: str


class FinalStreamChunk(TypedDict):
    finish_reason: str
    input_tokens: int | None
    output_tokens: int | None
    total_tokens: int | None


ChatStreamChunk = TextStreamChunk | FinalStreamChunk


class AdminTeamSummary(BaseModel):
    team_id: int
    request_count: int
    error_count: int
    total_tokens: int | None


class AdminSummaryResponse(BaseModel):
    start: datetime
    end: datetime
    teams: list[AdminTeamSummary]


class CreateTeamRequest(BaseModel):
    name: str = Field(min_length=1, max_length=120)


class CreateTeamResponse(BaseModel):
    team_id: int
    key_id: int
    name: str
    status: str
    api_key: str
    key_hint: str


class RevokeApiKeyResponse(BaseModel):
    key_id: int
    revoked_at: datetime


class RouteInput(BaseModel):
    provider: str
    model: str = Field(min_length=1)
    enabled: bool = True

    @field_validator("provider")
    @classmethod
    def provider_must_be_allowed(cls, value: str) -> str:
        if value not in ALLOWED_ROUTE_PROVIDERS:
            allowed = ", ".join(ALLOWED_ROUTE_PROVIDERS)
            raise ValueError(f"Provider must be one of: {allowed}.")
        return value

    @field_validator("model")
    @classmethod
    def model_must_not_be_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Model must not be empty.")
        return value


class RouteTargetsInput(BaseModel):
    targets: list[RouteInput] = Field(min_length=1)


class RouteTargetResponse(BaseModel):
    provider: str
    model: str
    enabled: bool


class RouteGroup(BaseModel):
    nickname: str
    targets: list[RouteTargetResponse]


class SetProviderKeyRequest(BaseModel):
    api_key: str = Field(min_length=1)

    @field_validator("api_key")
    @classmethod
    def api_key_must_not_be_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("API key must not be empty.")
        return value


class ProviderKeySetResponse(BaseModel):
    provider: str
    key_hint: str
    updated_at: datetime


class ProviderKeyListItem(BaseModel):
    provider: str
    key_hint: str
    created_at: datetime
    updated_at: datetime
