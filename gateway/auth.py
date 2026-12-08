from fastapi import Header, HTTPException, Request
from sqlalchemy import select
from sqlalchemy.orm import joinedload

from gateway.models import ApiKey, Team
from gateway.security import hash_api_key

INVALID_API_KEY_MESSAGE = "Invalid API key"


async def get_current_team(
    request: Request,
    authorization: str | None = Header(default=None),
) -> Team:
    if authorization is None:
        raise HTTPException(status_code=401, detail=INVALID_API_KEY_MESSAGE)

    parts = authorization.split()
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise HTTPException(status_code=401, detail=INVALID_API_KEY_MESSAGE)

    key_hash = hash_api_key(parts[1])
    session_factory = request.app.state.session_factory

    async with session_factory() as session:
        statement = (
            select(ApiKey)
            .options(joinedload(ApiKey.team))
            .where(
                ApiKey.key_hash == key_hash,
                ApiKey.revoked_at.is_(None),
            )
        )
        api_key = await session.scalar(statement)

    if api_key is None:
        raise HTTPException(status_code=401, detail=INVALID_API_KEY_MESSAGE)
    request.state.api_key_id = api_key.id
    if api_key.team.status != "active":
        raise HTTPException(status_code=403, detail="Team is blocked")

    return api_key.team
