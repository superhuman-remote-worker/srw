"""Knowledge search, mutation and projection request contracts."""

from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator


class KnowledgeSearchRequest(BaseModel):
    """Request body for hybrid knowledge search."""

    query: str = Field(..., description="Search query text")
    limit: int = Field(10, ge=1, le=50, description="Max results to return")


class KnowledgeNoteUpdate(BaseModel):
    """Request body for updating a knowledge note."""

    status: str | None = Field(
        None, description="New status: active, resolved, superseded, archived"
    )
    add_tags: list[str] | None = Field(None, description="Tags to add")
    remove_tags: list[str] | None = Field(None, description="Tags to remove")


class KnowledgeNoteChange(BaseModel):
    """What an agent wants changed in an existing note; the rest stays."""

    content: str | None = Field(None, description="New text below the header")
    append: str | None = Field(None, description="Text for the end of the note")
    links: list[dict[str, Any]] = Field(
        default_factory=list, description="Links to add: [{type, target}]"
    )
    fields: dict[str, Any] = Field(
        default_factory=dict, description="Header fields to set; null removes one"
    )
    add_tags: list[str] = Field(default_factory=list)
    remove_tags: list[str] = Field(default_factory=list)
    release_again: bool = Field(
        False, description="Grant 'ready' anew although the tag is there"
    )

    @model_validator(mode="after")
    def _one_text(self) -> "KnowledgeNoteChange":
        if self.content is not None and self.append is not None:
            raise ValueError("content and append exclude each other")
        return self


class KnowledgeMaterializeRequest(BaseModel):
    """Request body for materialising one note into the project's KB repo."""

    slug: str = Field(
        ..., description="Note id — becomes knowledge/<slug>.md in the KB repo"
    )
    content: str | None = Field(
        None,
        description=(
            "Fully rendered OKF note markdown: the file of a new note. For an "
            "existing one (agent images from before 2026-12-25) only what "
            "differs from the file is changed."
        ),
    )
    change: KnowledgeNoteChange | None = Field(
        None, description="A change to an existing note, instead of content"
    )
    job_id: str | None = Field(
        None, description="Writing job UUID, for per-job commit attribution"
    )
    session_id: str | None = Field(
        None, description="Writing session UUID, for commit attribution"
    )
    expected_blob_sha: str | None = Field(
        None,
        description=(
            "Compare-and-swap token: the note's blob SHA as the caller read it. "
            "When set, the write is refused (failed/precondition-failed) if the "
            "KB repo holds a different blob — or none — at the path."
        ),
    )
    retrieval_messages: list[str] | None = Field(
        None,
        description=(
            "Synthetic retrieval queries for this note. Omitted/None leaves "
            "any already-indexed value alone — OKF frontmatter carries no "
            "such field, so only an explicit caller has an opinion."
        ),
    )
    mode: Literal["create", "update"] | None = Field(
        None,
        description=(
            "'create' refuses (failed/already-exists) when the note already "
            "exists anywhere in the vault, so a create never overwrites; "
            "'update' refuses (failed/precondition-failed) when it is gone. "
            "Omitted: the historical upsert. Either way an existing note is "
            "written where it lives, which may be a subfolder."
        ),
    )

    @model_validator(mode="after")
    def _content_or_change(self) -> "KnowledgeMaterializeRequest":
        if (self.content is None) == (self.change is None):
            raise ValueError("send either content or change")
        return self


class KnowledgeDeleteRequest(BaseModel):
    """Request body for the internal purge of one note (agent/purge callers)."""

    slug: str = Field(..., description="Note id — knowledge/<slug>.md in the KB repo")
    job_id: str | None = Field(
        None, description="Calling job UUID, for commit attribution"
    )
    session_id: str | None = Field(
        None, description="Calling session UUID, for commit attribution"
    )
    reason: str | None = Field(
        None, description="Why — journaled in the commit message"
    )
    expected_blob_sha: str | None = Field(
        None,
        description=(
            "Compare-and-swap token: the blob SHA the caller read. The delete is "
            "refused (failed/precondition-failed) if the repo holds another blob."
        ),
    )


class KnowledgeProjectionRequest(BaseModel):
    """Internal report of the projection leg of a canonical mutation."""

    synced: bool
    error: str | None = None
