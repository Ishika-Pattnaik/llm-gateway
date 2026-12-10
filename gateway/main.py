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
    Body,
    Depends,
    FastAPI,
    HTTPException,
    Path,
    Query,
    Request,
)
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import case, delete, func, select, text
from sqlalchemy.exc import SQLAlchemyError
from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import Response

from gateway.auth import get_current_team
from gateway.config import GATEWAY_PROVIDER_TIMEOUT_SECONDS
from gateway.database import create_database_engine, create_session_factory
from gateway.models import ApiKey, ProviderKey, RequestRecord, Route, Team
from gateway.provider_keys import encrypt_key, get_provider_key
from gateway.providers.base import ProviderError, ProviderErrorType
from gateway.providers.registry import create_provider_adapters
from gateway.request_records import save_request_record
from gateway.route_service import (
    ALLOWED_ROUTE_PROVIDERS,
    RouteSpec,
    replace_routes,
    resolve_routes,
)
from gateway.schemas import (
    AdminSummaryResponse,
    AdminTeamSummary,
    ChatMessage,
    ChatRequest,
    ChatResponse,
    ChatStreamChunk,
    CreateTeamRequest,
    CreateTeamResponse,
    ProviderKeyListItem,
    ProviderKeySetResponse,
    RevokeApiKeyResponse,
    RouteGroup,
    RouteInput,
    RouteResponse,
    SetProviderKeyRequest,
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
    app.state.provider_adapters = create_provider_adapters()
    try:
        yield
    finally:
        await app.state.http_client.aclose()
        await engine.dispose()


app = FastAPI(title="LLM Gateway", lifespan=lifespan)
ROUTE_NICKNAME_PATTERN = r"^[a-z0-9][a-z0-9-]{0,63}$"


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
    status: Literal["success", "provider_error", "rejected"],
    error_type: str | None = None,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    total_tokens: int | None = None,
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
        total_ms=getattr(request.state, "total_ms", None),
        provider_ms=getattr(request.state, "provider_ms", None),
        ttft_ms=getattr(request.state, "ttft_ms", None),
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        total_tokens=total_tokens,
    )


def _rejected_chat_response(
    request: Request,
    background_tasks: BackgroundTasks,
    *,
    status_code: int,
    error_code: str,
    message: str,
) -> JSONResponse:
    _schedule_request_record(
        request,
        background_tasks,
        status="rejected",
        error_type=error_code,
    )
    return JSONResponse(
        status_code=status_code,
        content={
            **_request_id_content(request),
            "error": {
                "code": error_code,
                "message": message,
            },
        },
        background=background_tasks,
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
        error_type=exc.code.value,
    )
    return JSONResponse(
        status_code=exc.status_code,
        content={
            **_request_id_content(request),
            "error": {
                "code": exc.code.value,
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


def _validate_provider_key_provider(provider: str) -> None:
    if provider not in ALLOWED_ROUTE_PROVIDERS or provider == "fake":
        raise HTTPException(
            status_code=400,
            detail="Provider keys are not supported for this provider.",
        )


@app.put(
    "/admin/teams/{team_id}/provider-keys/{provider}",
    response_model=ProviderKeySetResponse,
    dependencies=[Depends(require_admin_token)],
)
async def set_team_provider_key(
    team_id: int,
    provider: str,
    payload: SetProviderKeyRequest,
    request: Request,
) -> ProviderKeySetResponse:
    _validate_provider_key_provider(provider)

    async with request.app.state.session_factory() as session:
        async with session.begin():
            team = await session.get(Team, team_id)
            if team is None:
                raise HTTPException(status_code=404, detail="Team not found.")

            result = await session.execute(
                select(ProviderKey).where(
                    ProviderKey.team_id == team_id,
                    ProviderKey.provider == provider,
                )
            )
            provider_key = result.scalar_one_or_none()
            if provider_key is None:
                provider_key = ProviderKey(
                    team_id=team_id,
                    provider=provider,
                    encrypted_key=encrypt_key(payload.api_key),
                    key_hint=payload.api_key[-4:],
                )
                session.add(provider_key)
            else:
                provider_key.encrypted_key = encrypt_key(payload.api_key)
                provider_key.key_hint = payload.api_key[-4:]

            await session.flush()
            await session.refresh(provider_key)
            response = ProviderKeySetResponse(
                provider=provider_key.provider,
                key_hint=provider_key.key_hint,
                updated_at=provider_key.updated_at,
            )

    return response


@app.get(
    "/admin/teams/{team_id}/provider-keys",
    response_model=list[ProviderKeyListItem],
    dependencies=[Depends(require_admin_token)],
)
async def list_team_provider_keys(
    team_id: int,
    request: Request,
) -> list[ProviderKeyListItem]:
    async with request.app.state.session_factory() as session:
        team = await session.get(Team, team_id)
        if team is None:
            raise HTTPException(status_code=404, detail="Team not found.")

        result = await session.execute(
            select(ProviderKey)
            .where(ProviderKey.team_id == team_id)
            .order_by(ProviderKey.provider)
        )
        return [
            ProviderKeyListItem(
                provider=provider_key.provider,
                key_hint=provider_key.key_hint,
                created_at=provider_key.created_at,
                updated_at=provider_key.updated_at,
            )
            for provider_key in result.scalars().all()
        ]


@app.delete(
    "/admin/teams/{team_id}/provider-keys/{provider}",
    status_code=204,
    dependencies=[Depends(require_admin_token)],
)
async def delete_team_provider_key(
    team_id: int,
    provider: str,
    request: Request,
) -> Response:
    _validate_provider_key_provider(provider)

    async with request.app.state.session_factory() as session:
        async with session.begin():
            team = await session.get(Team, team_id)
            if team is None:
                raise HTTPException(status_code=404, detail="Team not found.")

            result = await session.execute(
                delete(ProviderKey).where(
                    ProviderKey.team_id == team_id,
                    ProviderKey.provider == provider,
                )
            )
            if not result.rowcount:
                raise HTTPException(
                    status_code=404,
                    detail="Provider key not found.",
                )
    return Response(status_code=204)


@app.get(
    "/admin/routes",
    response_model=list[RouteGroup],
    dependencies=[Depends(require_admin_token)],
)
async def admin_routes(request: Request) -> list[RouteGroup]:
    async with request.app.state.session_factory() as session:
        result = await session.execute(
            select(Route).order_by(Route.nickname, Route.position)
        )
        rows = result.scalars().all()

    groups: list[RouteGroup] = []
    for row in rows:
        if not groups or groups[-1].nickname != row.nickname:
            groups.append(RouteGroup(nickname=row.nickname, routes=[]))
        groups[-1].routes.append(RouteResponse.model_validate(row))
    return groups


@app.put(
    "/admin/routes/{nickname}",
    response_model=RouteGroup,
    dependencies=[Depends(require_admin_token)],
)
async def put_admin_routes(
    request: Request,
    nickname: Annotated[str, Path(pattern=ROUTE_NICKNAME_PATTERN)],
    routes: Annotated[list[RouteInput], Body(min_length=1)],
) -> RouteGroup:
    specs = [
        RouteSpec(
            provider=route.provider,
            model=route.model,
            enabled=route.enabled,
        )
        for route in routes
    ]
    async with request.app.state.session_factory() as session:
        rows = await replace_routes(session, nickname, specs)
    return RouteGroup(
        nickname=nickname,
        routes=[RouteResponse.model_validate(row) for row in rows],
    )


@app.delete(
    "/admin/routes/{nickname}",
    status_code=204,
    dependencies=[Depends(require_admin_token)],
)
async def delete_admin_routes(
    request: Request,
    nickname: Annotated[str, Path(pattern=ROUTE_NICKNAME_PATTERN)],
) -> Response:
    async with request.app.state.session_factory() as session:
        async with session.begin():
            result = await session.execute(
                delete(Route).where(Route.nickname == nickname)
            )
            if not result.rowcount:
                raise HTTPException(
                    status_code=404,
                    detail="Route nickname not found.",
                )
    return Response(status_code=204)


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
    http_response: Response,
    _current_team: Team = Depends(get_current_team),
) -> ChatResponse | StreamingResponse:
    http_request.state.team_id = _current_team.id
    http_request.state.model_requested = request.model
    http_request.state.provider = "unknown"
    http_request.state.model_used = request.model
    http_request.state.is_stream = request.stream

    provider_api_key = None
    async with http_request.app.state.session_factory() as session:
        routes = await resolve_routes(session, request.model)
        if not routes:
            return _rejected_chat_response(
                http_request,
                background_tasks,
                status_code=404,
                error_code="model_not_found",
                message="No route is configured for this model name.",
            )

        route = routes[0]  # Use only the first route; later routes are for fallback.
        http_request.state.provider = route.provider
        http_request.state.model_used = route.model

        if route.provider != "fake":
            provider_api_key = await get_provider_key(
                session,
                _current_team.id,
                route.provider,
            )
            if provider_api_key is None:
                return _rejected_chat_response(
                    http_request,
                    background_tasks,
                    status_code=400,
                    error_code="provider_key_missing",
                    message="Your team has no key configured for this provider.",
                )

    adapter = http_request.app.state.provider_adapters[route.provider]

    if request.stream:
        http_request.state.ttft_ms = None
        http_request.state.input_tokens = None
        http_request.state.output_tokens = None
        http_request.state.total_tokens = None
        provider_started_at = perf_counter()
        provider_stream = adapter.stream(
            request,
            http_request.app.state.http_client,
            model=route.model,
            api_key=provider_api_key,
        )
        try:
            first_chunk = await anext(provider_stream)
        except StopAsyncIteration as exc:
            raise ProviderError(
                ProviderErrorType.UNKNOWN,
                "The provider returned an empty stream.",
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
                error_type = exc.code.value
                yield _encode_sse_event(
                    {
                        "error": {
                            "code": exc.code.value,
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
            headers={
                "Cache-Control": "no-cache",
                "X-Gateway-Provider": route.provider,
                "X-Gateway-Model": route.model,
            },
        )

    provider_started_at = perf_counter()
    try:
        provider_result = await adapter.complete(
            request,
            http_request.app.state.http_client,
            model=route.model,
            api_key=provider_api_key,
        )
    finally:
        http_request.state.provider_ms = int(
            (perf_counter() - provider_started_at) * 1000
        )

    http_response.headers["X-Gateway-Provider"] = route.provider
    http_response.headers["X-Gateway-Model"] = route.model

    usage = provider_result.usage
    _schedule_request_record(
        http_request,
        background_tasks,
        status="success",
        input_tokens=usage.input_tokens if usage else None,
        output_tokens=usage.output_tokens if usage else None,
        total_tokens=usage.total_tokens if usage else None,
    )
    return ChatResponse(
        id=str(http_request.state.request_id),
        model=request.model,
        message=provider_result.message,
    )
