import asyncio
import json
import logging
import random
from collections.abc import Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from time import perf_counter
from typing import Annotated, AsyncGenerator, AsyncIterator, Literal, TypeVar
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
from gateway.config import (
    BACKOFF_BASE,
    BACKOFF_MAX,
    CONNECT_TIMEOUT,
    FIRST_TOKEN_TIMEOUT,
    MAX_ATTEMPTS,
    STREAM_IDLE_TIMEOUT,
    TOTAL_TIMEOUT,
)
from gateway.database import create_database_engine, create_session_factory
from gateway.errors import (
    ErrorScope,
    GatewayError,
    ProviderAuthError,
    ProviderRateLimited,
    ProviderTimeout,
)
from gateway.models import ApiKey, ProviderKey, RequestRecord, Route, Team
from gateway.provider_keys import (
    ProviderKeyDecryptionError,
    encrypt_key,
    get_provider_key,
)
from gateway.providers.base import ProviderError, ProviderErrorType
from gateway.providers.registry import create_provider_adapters
from gateway.request_records import save_request_record
from gateway.route_service import (
    ALLOWED_ROUTE_PROVIDERS,
    RouteSpec,
    list_routes,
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
    ChatTarget,
    CreateTeamRequest,
    CreateTeamResponse,
    ProviderKeyListItem,
    ProviderKeySetResponse,
    ProviderResult,
    RevokeApiKeyResponse,
    RouteGroup,
    RouteInput,
    RouteTargetResponse,
    RouteTargetsInput,
    SetProviderKeyRequest,
)
from gateway.security import create_api_key, require_admin_token


logger = logging.getLogger(__name__)
_T = TypeVar("_T")


async def _retry_provider_call(operation: Callable[[], Awaitable[_T]]) -> _T:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            result = await operation()
        except GatewayError as exc:
            if not exc.retryable or attempt == MAX_ATTEMPTS:
                logger.warning(
                    "attempt %d/%d failed (%s), giving up",
                    attempt,
                    MAX_ATTEMPTS,
                    type(exc).__name__,
                )
                raise

            exponential_delay = min(BACKOFF_BASE, BACKOFF_MAX)
            for _ in range(attempt - 1):
                if exponential_delay >= BACKOFF_MAX / 2:
                    exponential_delay = BACKOFF_MAX
                    break
                exponential_delay *= 2
            delay = min(
                exponential_delay + random.uniform(0, exponential_delay),
                BACKOFF_MAX,
            )
            if isinstance(exc, ProviderRateLimited) and exc.retry_after is not None:
                delay = max(delay, exc.retry_after)

            logger.warning(
                "attempt %d/%d failed (%s), waiting %.1fs",
                attempt,
                MAX_ATTEMPTS,
                type(exc).__name__,
                delay,
            )
            await asyncio.sleep(delay)
        else:
            logger.info("attempt %d/%d succeeded", attempt, MAX_ATTEMPTS)
            return result

    raise RuntimeError("Provider retry loop ended unexpectedly.")


async def _try_target_chain(
    targets: Sequence[RouteSpec],
    operation: Callable[[RouteSpec], Awaitable[_T]],
) -> tuple[RouteSpec, _T]:
    provider_down: set[str] = set()
    failed_models: dict[str, set[str]] = {}
    failures: list[GatewayError] = []
    index = 0

    while index < len(targets):
        target = targets[index]
        if not target.enabled or target.provider in provider_down:
            index += 1
            continue

        try:
            return target, await operation(target)
        except GatewayError as exc:
            failures.append(exc)
            if exc.scope == ErrorScope.REQUEST:
                raise
            if exc.scope == ErrorScope.PROVIDER:
                provider_down.add(target.provider)
            elif exc.scope == ErrorScope.MODEL:
                provider_models = failed_models.setdefault(target.provider, set())
                provider_models.add(target.model)
                if len(provider_models) >= 2:
                    provider_down.add(target.provider)

            next_index = index + 1
            while next_index < len(targets):
                next_target = targets[next_index]
                if (
                    next_target.enabled
                    and next_target.provider not in provider_down
                ):
                    break
                next_index += 1

            if next_index < len(targets):
                logger.warning(
                    "target %d failed (%s, scope=%s), falling back to target %d",
                    index + 1,
                    target.model,
                    exc.scope.value,
                    next_index + 1,
                )
            index = next_index

    if failures:
        last_error = failures[-1]
        raise GatewayError(
            "All fallback targets failed. "
            f"Last error: {last_error.message}",
            code="fallback_exhausted",
            status_code=502,
            scope=last_error.scope,
        ) from last_error

    raise GatewayError(
        "No enabled targets are configured for this model.",
        code="model_not_found",
        status_code=404,
        scope=ErrorScope.MODEL,
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    engine = create_database_engine()
    app.state.db_engine = engine
    app.state.session_factory = create_session_factory(engine)
    app.state.http_client = httpx.AsyncClient(
        timeout=httpx.Timeout(
            timeout=TOTAL_TIMEOUT,
            connect=CONNECT_TIMEOUT,
        ),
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


async def _stream_with_timeouts(
    provider_stream: AsyncGenerator[ChatStreamChunk, None],
) -> AsyncGenerator[ChatStreamChunk, None]:
    try:
        try:
            chunk = await asyncio.wait_for(
                anext(provider_stream),
                timeout=FIRST_TOKEN_TIMEOUT,
            )
        except TimeoutError as exc:
            raise ProviderTimeout(
                "The provider did not produce its first chunk in time."
            ) from exc

        yield chunk

        while True:
            try:
                chunk = await asyncio.wait_for(
                    anext(provider_stream),
                    timeout=STREAM_IDLE_TIMEOUT,
                )
            except StopAsyncIteration:
                return
            except TimeoutError as exc:
                raise ProviderTimeout(
                    "The provider stream was idle for too long."
                ) from exc
            yield chunk
    finally:
        await provider_stream.aclose()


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
    scope: ErrorScope = ErrorScope.REQUEST,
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
                "scope": scope.value,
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
                "scope": ErrorScope.REQUEST.value,
            }
        },
    )


@app.exception_handler(GatewayError)
async def provider_error_handler(
    request: Request, exc: GatewayError
) -> JSONResponse:
    background_tasks = BackgroundTasks()
    _schedule_request_record(
        request,
        background_tasks,
        status="provider_error",
        error_type=exc.error_code,
    )
    return JSONResponse(
        status_code=exc.status_code,
        content={
            **_request_id_content(request),
            "error": {
                "code": exc.error_code,
                "message": exc.message,
                "scope": exc.scope.value,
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
                "scope": ErrorScope.REQUEST.value,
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
        routes = await list_routes(session)

    return [
        RouteGroup(
            nickname=route.nickname,
            targets=[
                RouteTargetResponse.model_validate(target)
                for target in route.targets
            ],
        )
        for route in routes
    ]


@app.put(
    "/admin/routes/{nickname}",
    response_model=RouteGroup,
    dependencies=[Depends(require_admin_token)],
)
async def put_admin_routes(
    request: Request,
    nickname: Annotated[str, Path(pattern=ROUTE_NICKNAME_PATTERN)],
    route_input: Annotated[RouteTargetsInput | list[RouteInput], Body()],
) -> RouteGroup:
    routes = (
        route_input.targets
        if isinstance(route_input, RouteTargetsInput)
        else route_input
    )
    if not routes:
        raise HTTPException(status_code=422, detail="At least one target is required.")

    specs = [
        RouteSpec(
            provider=route.provider,
            model=route.model,
            enabled=route.enabled,
        )
        for route in routes
    ]
    async with request.app.state.session_factory() as session:
        targets = await replace_routes(session, nickname, specs)
    return RouteGroup(
        nickname=nickname,
        targets=[
            RouteTargetResponse(
                provider=target.provider,
                model=target.model,
                enabled=target.enabled,
            )
            for target in targets
        ],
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

    provider_api_keys: dict[str, str | None] = {}
    provider_key_errors: dict[str, ProviderAuthError] = {}
    async with http_request.app.state.session_factory() as session:
        routes = await resolve_routes(session, request.model)
        if not routes:
            return _rejected_chat_response(
                http_request,
                background_tasks,
                status_code=404,
                error_code="model_not_found",
                message="No route is configured for this model name.",
                scope=ErrorScope.MODEL,
            )

        if not any(target.enabled for target in routes):
            return _rejected_chat_response(
                http_request,
                background_tasks,
                status_code=404,
                error_code="model_not_found",
                message="No enabled targets are configured for this model.",
                scope=ErrorScope.MODEL,
            )

        for target in routes:
            if not target.enabled or target.provider == "fake":
                continue
            if (
                target.provider in provider_api_keys
                or target.provider in provider_key_errors
            ):
                continue
            try:
                provider_api_keys[target.provider] = await get_provider_key(
                    session,
                    _current_team.id,
                    target.provider,
                )
            except ProviderKeyDecryptionError as exc:
                provider_key_errors[target.provider] = ProviderAuthError(str(exc))

    if request.stream:
        http_request.state.ttft_ms = None
        http_request.state.input_tokens = None
        http_request.state.output_tokens = None
        http_request.state.total_tokens = None
        provider_started_at = perf_counter()

        async def open_target_stream(
            target: RouteSpec,
        ) -> tuple[
            ChatStreamChunk,
            AsyncGenerator[ChatStreamChunk, None],
        ]:
            http_request.state.provider = target.provider
            http_request.state.model_used = target.model

            if target.provider in provider_key_errors:
                raise provider_key_errors[target.provider]
            provider_api_key = provider_api_keys.get(target.provider)
            if target.provider != "fake" and provider_api_key is None:
                raise ProviderAuthError(
                    "Your team has no key configured for this provider."
                )

            adapter = http_request.app.state.provider_adapters[target.provider]

            async def first_stream_chunk() -> tuple[
                ChatStreamChunk,
                AsyncGenerator[ChatStreamChunk, None],
            ]:
                provider_stream = adapter.stream(
                    request,
                    http_request.app.state.http_client,
                    model=target.model,
                    api_key=provider_api_key,
                )
                timed_stream = _stream_with_timeouts(provider_stream)
                try:
                    first_chunk = await anext(timed_stream)
                except StopAsyncIteration as exc:
                    raise ProviderError(
                        ProviderErrorType.UNKNOWN,
                        "The provider returned an empty stream.",
                    ) from exc
                return first_chunk, timed_stream

            return await _retry_provider_call(first_stream_chunk)

        try:
            winning_target, stream_result = await _try_target_chain(
                routes,
                open_target_stream,
            )
            first_chunk, timed_provider_stream = stream_result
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
                async for chunk in timed_provider_stream:
                    _track_stream_chunk(http_request, chunk)
                    yield _encode_sse_event(dict(chunk))
                yield "data: [DONE]\n\n"
                status = "success"
            except GatewayError as exc:
                status = "provider_error"
                error_type = exc.error_code
                yield _encode_sse_event(
                    {
                        "error": {
                            "code": exc.error_code,
                            "message": exc.message,
                            "scope": exc.scope.value,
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
                    await timed_provider_stream.aclose()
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
                "X-Gateway-Provider": winning_target.provider,
                "X-Gateway-Model": winning_target.model,
            },
        )

    provider_started_at = perf_counter()
    try:
        async def complete_target(target: RouteSpec) -> ProviderResult:
            http_request.state.provider = target.provider
            http_request.state.model_used = target.model

            if target.provider in provider_key_errors:
                raise provider_key_errors[target.provider]
            provider_api_key = provider_api_keys.get(target.provider)
            if target.provider != "fake" and provider_api_key is None:
                raise ProviderAuthError(
                    "Your team has no key configured for this provider."
                )

            adapter = http_request.app.state.provider_adapters[target.provider]

            async def complete_provider_call() -> ProviderResult:
                try:
                    return await asyncio.wait_for(
                        adapter.complete(
                            request,
                            http_request.app.state.http_client,
                            model=target.model,
                            api_key=provider_api_key,
                        ),
                        timeout=TOTAL_TIMEOUT,
                    )
                except TimeoutError as exc:
                    raise ProviderTimeout(
                        "The provider call exceeded its total time limit."
                    ) from exc

            return await _retry_provider_call(complete_provider_call)

        winning_target, provider_result = await _try_target_chain(
            routes,
            complete_target,
        )
    finally:
        http_request.state.provider_ms = int(
            (perf_counter() - provider_started_at) * 1000
        )

    http_response.headers["X-Gateway-Provider"] = winning_target.provider
    http_response.headers["X-Gateway-Model"] = winning_target.model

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
        target=ChatTarget(
            provider=winning_target.provider,
            model=winning_target.model,
        ),
    )
