from collections.abc import Sequence
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from gateway.models import Route


ALLOWED_ROUTE_PROVIDERS = ("fake", "gemini")


@dataclass(frozen=True)
class RouteSpec:
    provider: str
    model: str
    enabled: bool = True


def _deserialize_targets(targets: list[dict[str, object]]) -> list[RouteSpec]:
    route_specs: list[RouteSpec] = []
    for target in targets:
        provider = target.get("provider")
        model = target.get("model")
        enabled = target.get("enabled", True)
        if (
            not isinstance(provider, str)
            or not isinstance(model, str)
            or not isinstance(enabled, bool)
        ):
            raise RuntimeError("Stored route target is invalid.")
        route_specs.append(
            RouteSpec(
                provider=provider,
                model=model,
                enabled=enabled,
            )
        )
    return route_specs


async def list_routes(session: AsyncSession) -> list[Route]:
    result = await session.execute(
        select(Route).order_by(Route.nickname)
    )
    return list(result.scalars().all())


async def resolve_routes(session: AsyncSession, nickname: str) -> list[RouteSpec]:
    result = await session.execute(
        select(Route).where(Route.nickname == nickname)
    )
    route = result.scalar_one_or_none()
    if route is None:
        return []
    return _deserialize_targets(route.targets)


async def replace_routes(
    session: AsyncSession,
    nickname: str,
    routes: Sequence[RouteSpec],
) -> list[RouteSpec]:
    if not routes:
        raise ValueError("At least one route is required.")

    async with session.begin():
        result = await session.execute(
            select(Route).where(Route.nickname == nickname)
        )
        route = result.scalar_one_or_none()
        targets = [
            {
                "provider": target.provider,
                "model": target.model,
                "enabled": target.enabled,
            }
            for target in routes
        ]
        if route is None:
            route = Route(nickname=nickname, targets=targets)
            session.add(route)
        else:
            route.targets = targets
        await session.flush()
        return list(routes)
