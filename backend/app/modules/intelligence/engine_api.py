"""Metadata lookup for SEMANTIC_VIEW in a caller's gateway session."""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from app.common.audit import write_audit_log
from app.core.metadata_actor import acting_as
from app.modules.access_control.security_context import SecurityContext, SecurityContextError
from app.modules.intelligence.semantic_views import semantic_view_service
from app.modules.llm_functions.engine_api import require_gateway_caller

router = APIRouter()
Identifier = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")]


class ResolveView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user: str = Field(min_length=1, max_length=256)
    role: str = Field(min_length=1, max_length=256)
    database: Identifier
    schema_name: Identifier = Field(alias="schema")
    name: Identifier


@router.post("/resolve", dependencies=[Depends(require_gateway_caller)])
async def resolve(call: ResolveView) -> dict:
    try:
        actor = SecurityContext(call.user, call.role, database=call.database)
    except SecurityContextError:
        raise HTTPException(403, "Invalid semantic view caller") from None
    with acting_as(actor):
        model = None
        try:
            model = await semantic_view_service.resolve_for_sql(
                actor, call.database, call.schema_name, call.name,
            )
        except Exception:
            raise HTTPException(503, "Semantic view resolution unavailable") from None
        finally:
            await write_audit_log(
                event_type="SEMANTIC_VIEW", action="RESOLVE", object_type="SEMANTIC_VIEW",
                user_name=actor.principal, active_role=actor.active_role,
                database_name=call.database, object_name=f"{call.schema_name}.{call.name}",
                status="SUCCESS" if model else "ERROR",
            )
        if not model:
            raise HTTPException(404, "Semantic view unavailable")
        return model
