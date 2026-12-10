from collections.abc import Sequence
from dataclasses import dataclass

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from gateway.models import Route


ALLOWED_ROUTE_PROVIDERS = ("fake", "gemini")


@dataclass(frozen=True)
class RouteSpec:
    provider: str
    model: str
    enabled: bool = True


async def resolve_routes(session: AsyncSession, nickname: str) -> list[Route]:
    result = await session.execute(
        select(Route)
        .where(Route.nickname == nickname, Route.enabled.is_(True))
        .order_by(Route.position)
    )
    return list(result.scalars().all())


async def replace_routes(
    session: AsyncSession,
    nickname: str,
    routes: Sequence[RouteSpec],
) -> list[Route]:
    if not routes:
        raise ValueError("At least one route is required.")

    async with session.begin():
        await session.execute(delete(Route).where(Route.nickname == nickname))
        route_rows = [
            Route(
                nickname=nickname,
                position=position,
                provider=route.provider,
                model=route.model,
                enabled=route.enabled,
            )
            for position, route in enumerate(routes)
        ]
        session.add_all(route_rows)
        await session.flush()
        result = await session.execute(
            select(Route)
            .where(Route.nickname == nickname)
            .order_by(Route.position)
        )
        return list(result.scalars().all())
