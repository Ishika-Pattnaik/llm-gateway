import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from time import perf_counter
from typing import Annotated, AsyncIterator, Literal
from uuid import uuid4

import httpx
from fastapi import (
    BackgroundTasks,
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Request,
)
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import case, func, select, text
from sqlalchemy.exc import SQLAlchemyError
from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import Response

from gateway.auth import get_current_team
from gateway.config import GATEWAY_PROVIDER, GATEWAY_PROVIDER_TIMEOUT_SECONDS
from gateway.database import create_database_engine, create_session_factory
from gateway.models import ApiKey, RequestRecord, Team
from gateway.providers.base import ProviderError
from gateway.providers.registry import provider_adapter
from gateway.request_records import save_request_record
from gateway.schemas import (
    AdminSummaryResponse,
    AdminTeamSummary,
    ChatMessage,
    ChatRequest,
    ChatResponse,
    ChatStreamChunk,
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
    app.state.http_client = httpx.AsyncClient(
        timeout=GATEWAY_PROVIDER_TIMEOUT_SECONDS,
    )
    try:
        yield
    finally:
        await app.state.http_client.aclose()
        await engine.dispose()


app = FastAPI(title="LLM Gateway", lifespan=lifespan)


def _request_id_content(request: Request) -> dict[str, str]:
    request_id = getattr(request.state, "request_id", None)
    if request_id is None:
        return {}
    return {"id": str(request_id)}


def _finish_total_time(request: Request) -> None:
    started_at = getattr(request.state, "total_started_at", None)
    if started_at is not None:
        request.state.total_ms = int((perf_counter() - started_at) * 1000)


def _encode_sse_event(data: dict[str, object]) -> str:
    return f"data: {json.dumps(data)}\n\n"


def _track_stream_chunk(request: Request, chunk: ChatStreamChunk) -> None:
    if "text" in chunk:
        if request.state.ttft_ms is None:
            request.state.ttft_ms = int(
                (perf_counter() - request.state.total_started_at) * 1000
            )
        return

    request.state.input_tokens = chunk["input_tokens"]
    request.state.output_tokens = chunk["output_tokens"]
    request.state.total_tokens = chunk["total_tokens"]


async def _persist_stream_record(
    request: Request,
    *,
    status: Literal["success", "provider_error", "client_disconnected"],
    error_type: str | None,
) -> None:
    save_task = asyncio.create_task(
        save_request_record(
            request.app.state.session_factory,
            request_id=request.state.request_id,
            team_id=request.state.team_id,
            api_key_id=request.state.api_key_id,
            model_requested=request.state.model_requested,
            provider=request.state.provider,
            model_used=request.state.model_used,
            status=status,
            error_type=error_type,
            is_stream=True,
            total_ms=request.state.total_ms,
            provider_ms=request.state.provider_ms,
            ttft_ms=request.state.ttft_ms,
            input_tokens=getattr(request.state, "input_tokens", None),
            output_tokens=getattr(request.state, "output_tokens", None),
            total_tokens=getattr(request.state, "total_tokens", None),
        )
    )
    try:
        await asyncio.shield(save_task)
    except asyncio.CancelledError:
        await asyncio.shield(save_task)
        raise


def _schedule_request_record(
    request: Request,
    background_tasks: BackgroundTasks,
    *,
    status: Literal["success", "provider_error"],
    error_type: str | None = None,
) -> None:
    _finish_total_time(request)
    background_tasks.add_task(
        save_request_record,
        request.app.state.session_factory,
        request_id=request.state.request_id,
        team_id=request.state.team_id,
        api_key_id=request.state.api_key_id,
        model_requested=request.state.model_requested,
        provider=request.state.provider,
        model_used=request.state.model_used,
        status=status,
        error_type=error_type,
        is_stream=getattr(request.state, "is_stream", False),
        total_ms=request.state.total_ms,
        provider_ms=request.state.provider_ms,
        ttft_ms=getattr(request.state, "ttft_ms", None),
    )


@app.middleware("http")
async def add_chat_request_id(
    request: Request,
    call_next: RequestResponseEndpoint,
) -> Response:
    if request.url.path != "/chat":
        return await call_next(request)

    request_id = uuid4()
    request.state.request_id = request_id
    request.state.total_started_at = perf_counter()
    request.state.provider_ms = 0

    response = await call_next(request)
    response.headers["X-Request-ID"] = str(request_id)
    return response


@app.exception_handler(RequestValidationError)
async def validation_error_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    _finish_total_time(request)
    return JSONResponse(
        status_code=422,
        content={
            **_request_id_content(request),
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
    background_tasks = BackgroundTasks()
    _schedule_request_record(
        request,
        background_tasks,
        status="provider_error",
        error_type=exc.code,
    )
    return JSONResponse(
        status_code=exc.status_code,
        content={
            **_request_id_content(request),
            "error": {
                "code": exc.code,
                "message": exc.message,
            }
        },
        background=background_tasks,
    )


@app.exception_handler(HTTPException)
async def http_error_handler(request: Request, exc: HTTPException) -> JSONResponse:
    _finish_total_time(request)
    return JSONResponse(
        status_code=exc.status_code,
        content={
            **_request_id_content(request),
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


@app.get(
    "/admin/summary",
    response_model=AdminSummaryResponse,
    dependencies=[Depends(require_admin_token)],
)
async def admin_summary(
    request: Request,
    start: Annotated[
        datetime,
        Query(description="Inclusive, timezone-aware start of the time range."),
    ],
    end: Annotated[
        datetime,
        Query(description="Exclusive, timezone-aware end of the time range."),
    ],
) -> AdminSummaryResponse:
    if start.utcoffset() is None or end.utcoffset() is None:
        raise HTTPException(
            status_code=400,
            detail="Start and end timestamps must include a timezone.",
        )
    if start >= end:
        raise HTTPException(
            status_code=400,
            detail="Start must be earlier than end.",
        )

    statement = (
        select(
            Team.id.label("team_id"),
            func.count(RequestRecord.id).label("request_count"),
            func.sum(
                case(
                    (
                        RequestRecord.status.in_(
                            (
                                "provider_error",
                                "rejected",
                                "client_disconnected",
                            )
                        ),
                        1,
                    ),
                    else_=0,
                )
            ).label("error_count"),
            func.sum(RequestRecord.total_tokens).label("total_tokens"),
        )
        .outerjoin(
            RequestRecord,
            (RequestRecord.team_id == Team.id)
            & (RequestRecord.created_at >= start)
            & (RequestRecord.created_at < end),
        )
        .group_by(Team.id)
        .order_by(Team.id)
    )

    async with request.app.state.session_factory() as session:
        result = await session.execute(statement)

    return AdminSummaryResponse(
        start=start,
        end=end,
        teams=[
            AdminTeamSummary(
                team_id=row.team_id,
                request_count=row.request_count,
                error_count=row.error_count,
                total_tokens=row.total_tokens,
            )
            for row in result.all()
        ],
    )


@app.post("/chat", response_model=ChatResponse)
async def chat(
    request: ChatRequest,
    http_request: Request,
    background_tasks: BackgroundTasks,
    _current_team: Team = Depends(get_current_team),
) -> ChatResponse | StreamingResponse:
    http_request.state.team_id = _current_team.id
    http_request.state.model_requested = request.model
    http_request.state.provider = GATEWAY_PROVIDER
    http_request.state.model_used = request.model
    http_request.state.is_stream = request.stream

    if request.stream:
        http_request.state.ttft_ms = None
        http_request.state.input_tokens = None
        http_request.state.output_tokens = None
        http_request.state.total_tokens = None
        provider_started_at = perf_counter()
        provider_stream = provider_adapter.stream(
            request,
            http_request.app.state.http_client,
        )
        try:
            first_chunk = await anext(provider_stream)
        except StopAsyncIteration as exc:
            raise ProviderError(
                code="provider_error",
                message="The provider returned an empty stream.",
                status_code=502,
            ) from exc
        finally:
            http_request.state.provider_ms = int(
                (perf_counter() - provider_started_at) * 1000
            )

        _track_stream_chunk(http_request, first_chunk)

        async def stream_events() -> AsyncIterator[str]:
            status: Literal[
                "success",
                "provider_error",
                "client_disconnected",
            ] = "provider_error"
            error_type = None
            try:
                yield _encode_sse_event(dict(first_chunk))
                async for chunk in provider_stream:
                    _track_stream_chunk(http_request, chunk)
                    yield _encode_sse_event(dict(chunk))
                yield "data: [DONE]\n\n"
                status = "success"
            except ProviderError as exc:
                status = "provider_error"
                error_type = exc.code
                yield _encode_sse_event(
                    {
                        "error": {
                            "code": exc.code,
                            "message": exc.message,
                        }
                    }
                )
                yield "data: [DONE]\n\n"
            except (asyncio.CancelledError, GeneratorExit):
                status = "client_disconnected"
                error_type = "client_disconnected"
                raise
            finally:
                try:
                    await provider_stream.aclose()
                finally:
                    http_request.state.provider_ms = int(
                        (perf_counter() - provider_started_at) * 1000
                    )
                    _finish_total_time(http_request)
                    await _persist_stream_record(
                        http_request,
                        status=status,
                        error_type=error_type,
                    )

        return StreamingResponse(
            stream_events(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache"},
        )

    provider_started_at = perf_counter()
    try:
        assistant_message = await provider_adapter.complete(
            request,
            http_request.app.state.http_client,
        )
    finally:
        http_request.state.provider_ms = int(
            (perf_counter() - provider_started_at) * 1000
        )

    _schedule_request_record(
        http_request,
        background_tasks,
        status="success",
    )
    return ChatResponse(
        id=str(http_request.state.request_id),
        model=request.model,
        message=assistant_message,
    )
