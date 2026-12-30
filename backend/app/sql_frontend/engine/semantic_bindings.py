"""Bind published semantic sources through the caller's own Flight session."""

from typing import cast

from app.modules.access_control.security_context import SecurityContext
from app.sql_frontend.engine import current_engine
from app.sql_frontend.engine.lakespace import LakeSpaceSession


async def bind_sources(
    user: dict, database: str, schema: str, sources: list[str]
) -> dict[str, str]:
    identity = SecurityContext(
        user["username"],
        cast(str, user.get("active_role")),
        database=database,
        session_id=user.get("session_id"),
        security_context_version=int(user.get("security_context_version") or 1),
    )
    async with current_engine().connect_as_caller(
        user["username"], "", identity=identity
    ) as session:
        if not isinstance(session, LakeSpaceSession):
            raise RuntimeError("Semantic source binding requires the LakeSpace engine")
        await session.select_database(database)
        await session.select_schema(schema)
        return await session.bind_semantic_sources(sources)
