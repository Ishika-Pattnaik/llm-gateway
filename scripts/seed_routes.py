import asyncio
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gateway.database import create_database_engine, create_session_factory
from gateway.route_service import RouteSpec, replace_routes


async def main() -> None:
    model = os.getenv("GEMINI_MODEL")
    if not model or not model.strip():
        raise RuntimeError("GEMINI_MODEL must be set to seed tutor-fast.")

    engine = create_database_engine()
    try:
        session_factory = create_session_factory(engine)
        async with session_factory() as session:
            await replace_routes(
                session,
                "tutor-fast",
                [RouteSpec(provider="gemini", model=model)],
            )
            await replace_routes(
                session,
                "test-fake",
                [RouteSpec(provider="fake", model="fake-model")],
            )
    finally:
        await engine.dispose()

    print("Seeded routes: tutor-fast, test-fake")


if __name__ == "__main__":
    asyncio.run(main())
