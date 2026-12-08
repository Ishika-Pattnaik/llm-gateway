from datetime import datetime
from typing import Literal, TypedDict

from pydantic import BaseModel, Field, model_validator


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


class ChatResponse(BaseModel):
    id: str
    model: str
    message: ChatMessage


class TextStreamChunk(TypedDict):
    text: str


class FinalStreamChunk(TypedDict):
    finish_reason: str
    input_tokens: int
    output_tokens: int
    total_tokens: int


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
