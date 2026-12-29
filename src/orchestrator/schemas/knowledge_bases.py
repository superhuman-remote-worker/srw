"""Request contracts of the knowledge base API (``/api/knowledge``)."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StrictBool, field_validator

NoteStatus = Literal["active", "resolved", "superseded", "archived"]
SearchMode = Literal["hybrid", "words", "exact", "regex"]
Version = Annotated[str, Field(min_length=1, max_length=64, pattern=r"\S")]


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

    @field_validator("type", "status", "tag", "kind", mode="before", check_fields=False)
    @classmethod
    def _one_or_more(cls, value: Any) -> Any:
        return [value] if isinstance(value, str) else value


class KnowledgeSearch(NoteFilters):
    """Body of ``POST /api/knowledge/search``."""

    query: str = Field(..., min_length=1, max_length=2000)
    mode: SearchMode = "hybrid"
    kind: list[Literal["note", "file"]] = Field(default=["note", "file"], min_length=1)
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


class _Fields(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _Restore(_Fields):
    commit: str | None = None
    version: Version | None = None
    path: str | None = None


class NoteRestore(_Restore, _CommitRequest):
    """Bring back a previous file, optionally as a new note."""

    id: str | None = None


class _NoteWrite(_Fields):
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


class _Create(_NoteWrite):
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
    all: StrictBool = False
    whole_line: StrictBool = Field(
        False,
        description=(
            "Compare complete lines. An empty new removes the line, and a line that "
            "reads like new already is success"
        ),
    )


class _Change(_NoteWrite):
    path: str | None = None
    folder: str | None = None
    update_links: StrictBool = True

    version: Version | None = Field(
        None,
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


class NoteCreate(_Create, _CommitRequest):
    """Body of ``POST …/notes``."""


class NoteChangeRequest(_Change, _CommitRequest):
    """Only the fields sent in the patch change."""


class CreateOperation(_Create):
    op: Literal["create"]


class UpdateOperation(_Change):
    op: Literal["update"]
    id: str


class RestoreOperation(_Restore):
    op: Literal["restore"]
    id: str
    as_id: str | None = None


class DeleteOperation(_Fields):
    op: Literal["delete"]
    id: str
    version: Version | None = None


class PutFileOperation(_Fields):
    op: Literal["put_file"]
    path: str
    text: str
    version: Version | None = None


class _MoveFile(_Fields):
    to: str
    update_links: StrictBool = True
    version: Version | None = None


class FileMove(_MoveFile, _CommitRequest):
    """Move a file and optionally update links to it."""


class MoveFileOperation(_MoveFile):
    op: Literal["move_file"]
    path: str


class DeleteFileOperation(_Fields):
    op: Literal["delete_file"]
    path: str
    version: Version | None = None


Operation = Annotated[
    CreateOperation
    | UpdateOperation
    | RestoreOperation
    | DeleteOperation
    | MoveFileOperation
    | PutFileOperation
    | DeleteFileOperation,
    Field(discriminator="op"),
]


class KnowledgeChanges(_CommitRequest):
    operations: list[Operation] = Field(min_length=1, max_length=200)
    dry_run: StrictBool = False


__all__ = [
    "FileMove",
    "KnowledgeChanges",
    "Operation",
    "KnowledgeSearch",
    "NoteChangeRequest",
    "NoteCreate",
    "NoteFilters",
    "NoteRestore",
    "NoteStatus",
    "NoteTextEdit",
    "SearchMode",
]
