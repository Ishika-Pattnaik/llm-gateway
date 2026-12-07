from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncIterator
from uuid import uuid4

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from gateway.auth import get_current_team
from gateway.database import create_database_engine, create_session_factory
from gateway.models import ApiKey, Team
from gateway.providers.base import ProviderError
from gateway.providers.registry import provider_adapter
from gateway.schemas import (
    ChatMessage,
    ChatRequest,
    ChatResponse,
    CreateTeamRequest,
    CreateTeamResponse,
    RevokeApiKeyResponse,
)
from gateway.security import create_api_key, require_admin_token


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    engine = create_database_engine()
    app.state.db_engine = engine
    app.state.session_factory = create_session_factory(engine)
    try:
        yield
    finally:
        await engine.dispose()


app = FastAPI(title="LLM Gateway", lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def validation_error_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={
            "error": {
                "code": "invalid_request",
                "message": "Request body does not match the chat format.",
            }
        },
    )


@app.exception_handler(ProviderError)
async def provider_error_handler(
    request: Request, exc: ProviderError
) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error": {
                "code": exc.code,
                "message": exc.message,
            }
        },
    )


@app.exception_handler(HTTPException)
async def http_error_handler(request: Request, exc: HTTPException) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error": {
                "code": "http_error",
                "message": str(exc.detail),
            }
        },
    )


@app.get("/health")
async def health(request: Request) -> dict[str, str]:
    try:
        async with request.app.state.db_engine.connect() as connection:
            await connection.execute(text("SELECT 1"))
    except (SQLAlchemyError, OSError) as exc:
        raise HTTPException(
            status_code=503,
            detail="Database unavailable",
        ) from exc

    return {"status": "ok", "database": "ok"}


@app.post(
    "/admin/teams",
    response_model=CreateTeamResponse,
    status_code=201,
    dependencies=[Depends(require_admin_token)],
)
async def create_team(
    team_request: CreateTeamRequest,
    request: Request,
) -> CreateTeamResponse:
    api_key, key_hash, key_hint = create_api_key()
    session_factory = request.app.state.session_factory

    async with session_factory() as session:
        async with session.begin():
            team = Team(name=team_request.name)
            session.add(team)
            await session.flush()

            key_record = ApiKey(
                team_id=team.id,
                key_hash=key_hash,
                key_hint=key_hint,
            )
            session.add(key_record)
            await session.flush()

    return CreateTeamResponse(
        team_id=team.id,
        key_id=key_record.id,
        name=team.name,
        status=team.status,
        api_key=api_key,
        key_hint=key_hint,
    )


@app.post(
    "/admin/api-keys/{key_id}/revoke",
    response_model=RevokeApiKeyResponse,
    dependencies=[Depends(require_admin_token)],
)
async def revoke_api_key(key_id: int, request: Request) -> RevokeApiKeyResponse:
    session_factory = request.app.state.session_factory

    async with session_factory() as session:
        async with session.begin():
            api_key = await session.get(ApiKey, key_id)
            if api_key is None:
                raise HTTPException(status_code=404, detail="API key not found")
            revoked_at = api_key.revoked_at or datetime.now(timezone.utc)
            api_key.revoked_at = revoked_at

            response = RevokeApiKeyResponse(
                key_id=api_key.id,
                revoked_at=revoked_at,
            )

    return response


@app.post("/chat", response_model=ChatResponse)
async def chat(
    request: ChatRequest,
    _current_team: Team = Depends(get_current_team),
) -> ChatResponse:
    assistant_message = await provider_adapter.complete(request)
    return ChatResponse(
        id=f"req_{uuid4().hex}",
        model=request.model,
        message=assistant_message,
    )
