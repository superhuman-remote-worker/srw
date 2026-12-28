"""``srw.memory/v1``: a project's named memories.

One connector per project (managed key ``project-memory:<project>``), next to
its knowledge base's; both lie in the same repository. Attaching it means
picking one of the project's memories, which the session, job or automation
stores (``memory_id``). Attached without a pick it gives nothing.

Only SRW creates it. The agent never gets it as a connector
(:meth:`MemoryDriver.runtime_allowed`): the memories of a run are read and
written through ``services.run_memories``, which decides at every call.

Design: knowledge-base/knowledge/features/memory_connector.md §4.2.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any
from uuid import UUID

from fastapi import HTTPException

from orchestrator.services.connector_drivers.base import (
    BindContext,
    ConnectorDraft,
    DatasourceDriver,
    DeploymentGates,
    NormalizedConnector,
    ValidationContext,
)
from orchestrator.services.connector_drivers.platform import PLATFORM_ENVIRONMENT
from shared.connectors.builtin import MEMORY_SPEC


def _config(config: Any) -> dict[str, Any]:
    value = config.get("project_id") if isinstance(config, Mapping) else None
    try:
        return {"project_id": str(UUID(str(value)))}
    except ValueError:
        raise HTTPException(400, "A memory connector names its project") from None


class MemoryDriver(DatasourceDriver):
    def __init__(self) -> None:
        super().__init__(MEMORY_SPEC)

    async def validate(
        self,
        draft: ConnectorDraft,
        *,
        existing: Mapping[str, Any] | None,
        ctx: ValidationContext,
    ) -> NormalizedConnector:
        """A create is SRW's alone; a stored one takes no other settings."""
        if existing is None and ctx.environment is not PLATFORM_ENVIRONMENT:
            raise HTTPException(400, "SRW creates a project's memory connector itself")
        if draft.credentials or draft.connection_url or draft.is_global:
            raise HTTPException(
                400,
                "A memory connector has no address, no credentials and is not public",
            )
        if existing is None:
            return NormalizedConnector(None, _config(draft.config), {})
        if draft.config is not None and _config(draft.config) != _config(
            existing.get("config")
        ):
            raise HTTPException(400, "SRW sets which project a memory connector names")
        return NormalizedConnector(None, None, None)

    def knowledge_note(self, row: Mapping[str, Any]) -> str | None:
        # The project's notes are for its agents, and no agent picks a memory.
        return None

    def runtime_allowed(self, row: Mapping[str, Any], gates: DeploymentGates) -> bool:
        return False

    def bind(
        self, row: Mapping[str, Any], credentials: Any, *, ctx: BindContext
    ) -> dict[str, Any] | None:
        return None
