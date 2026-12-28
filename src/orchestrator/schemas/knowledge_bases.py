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


class _CommitRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    message: str | None = Field(
        None, max_length=2000, description="Commit message; SRW writes one otherwise"
    )
    idempotency_key: str | None = Field(
        None,
        min_length=1,
        max_length=200,
        description="Send the same key and body again to repeat a request safely",
    )


class NoteRestore(_CommitRequest):
    """Bring back a previous file, optionally as a new note."""

    commit: str | None = None
    version: str | None = Field(None, max_length=64)
    id: str | None = None
    path: str | None = None


class _NoteWrite(_CommitRequest):
    """What creating and changing a note have in common."""

    description: str | None = Field(None, max_length=1000)
    aliases: list[str] | None = Field(None, max_length=50)
    superseded_by: str | None = Field(None, max_length=100)
    properties: dict[str, Any] = Field(
        default_factory=dict,
        max_length=200,
        description=(
            "Header fields of your own, e.g. due or person. A value sets a field "
            "and null removes it; fields you do not name stay"
        ),
    )


class NoteCreate(_NoteWrite):
    """Body of ``POST …/notes``."""

    title: str = Field(..., min_length=1, max_length=300)
    body: str = Field("", description="The text below the header, stored as sent")
    type: str | None = None
    status: NoteStatus | None = None
    tags: list[str] = Field(default_factory=list, max_length=100)
    path: str | None = Field(
        None, description="The file, e.g. knowledge/recipes/soup.md"
    )
    folder: str | None = Field(
        None, description="A folder for a file named after the note's id"
    )
    id: str | None = Field(None, description="Instead of one made from the title")


class NoteTextEdit(BaseModel):
    """Replace ``old`` with ``new``; it must stand there once, unless ``all``."""

    model_config = ConfigDict(extra="forbid")

    old: str = Field(..., min_length=1)
    new: str
    all: bool = False
    whole_line: bool = Field(
        False,
        description=(
            "Compare complete lines. An empty new removes the line, and a line that "
            "reads like new already is success"
        ),
    )


class NoteChangeRequest(_NoteWrite):
    """Body of ``PATCH …/notes/{note_id}``: only what is sent changes."""

    version: str | None = Field(
        None,
        max_length=64,
        description="The version you read; refused with 412 if it is another now",
    )
    title: str | None = Field(None, min_length=1, max_length=300)
    type: str | None = None
    status: NoteStatus | None = None
    tags: list[str] | None = Field(None, max_length=100)
    tags_add: list[str] = Field(default_factory=list, max_length=100)
    tags_remove: list[str] = Field(default_factory=list, max_length=100)
    body: str | None = Field(None, description="The whole text; needs version")
    edits: list[NoteTextEdit] = Field(default_factory=list, max_length=200)
    append: str | None = None
    prepend: str | None = None
    section: str | None = Field(
        None, max_length=500, description="A heading, for append and prepend"
    )


__all__ = [
    "KnowledgeSearch",
    "NoteChangeRequest",
    "NoteCreate",
    "NoteFilters",
    "NoteRestore",
    "NoteStatus",
    "NoteTextEdit",
    "SearchMode",
]
