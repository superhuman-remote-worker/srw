"""Request contracts of the knowledge base API (``/api/knowledge``)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

NoteStatus = Literal["active", "resolved", "superseded", "archived"]
SearchMode = Literal["hybrid", "words", "exact", "regex"]


class NoteFilters(BaseModel):
    """Which notes: the same names as the filters of the list."""

    model_config = ConfigDict(extra="forbid")

    type: list[str] = Field(default_factory=list)
    status: list[NoteStatus] = Field(default_factory=list)
    tag: list[str] = Field(default_factory=list)
    tag_mode: Literal["any", "all"] = "any"
    path_prefix: str | None = Field(None, max_length=1000)
    modified_after: datetime | None = None
    modified_before: datetime | None = None
    properties: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Header fields: a value, or an object with gte, lte and exists, "
            'e.g. {"person": "anna", "due": {"gte": "2027-01-01"}}'
        ),
    )

    @field_validator("type", "status", "tag", mode="before")
    @classmethod
    def _one_or_more(cls, value: Any) -> Any:
        return [value] if isinstance(value, str) else value


class KnowledgeSearch(NoteFilters):
    """Body of ``POST /api/knowledge/search``."""

    query: str = Field(..., min_length=1, max_length=2000)
    mode: SearchMode = "hybrid"
    bases: list[UUID] = Field(
        default_factory=list,
        max_length=16,
        description="Knowledge bases to search; empty means all you can reach",
    )
    limit: int = Field(20, ge=1, le=50)
    context: int = Field(
        1, ge=0, le=5, description="Neighbouring lines, for exact and regex"
    )


__all__ = ["KnowledgeSearch", "NoteFilters", "NoteStatus", "SearchMode"]
