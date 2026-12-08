import logging
from typing import Literal
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from gateway.models import RequestRecord

logger = logging.getLogger(__name__)


async def save_request_record(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    team_id: int,
    api_key_id: int,
    model_requested: str,
    provider: str,
    model_used: str,
    status: Literal[
        "success",
        "provider_error",
        "rejected",
        "client_disconnected",
    ],
    total_ms: int,
    provider_ms: int,
    ttft_ms: int | None = None,
    request_id: UUID | None = None,
    error_type: str | None = None,
    is_stream: bool = False,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    total_tokens: int | None = None,
) -> None:
    try:
        async with session_factory() as session:
            record = RequestRecord(
                team_id=team_id,
                api_key_id=api_key_id,
                model_requested=model_requested,
                provider=provider,
                model_used=model_used,
                status=status,
                error_type=error_type,
                is_stream=is_stream,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                total_tokens=total_tokens,
                total_ms=total_ms,
                provider_ms=provider_ms,
                ttft_ms=ttft_ms,
            )
            if request_id is not None:
                record.id = request_id

            session.add(record)
            await session.commit()
    except Exception:
        logger.exception(
            "Failed to save request record (request_id=%s)",
            request_id,
        )
