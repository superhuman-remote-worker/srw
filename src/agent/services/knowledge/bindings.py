"""Agent handles for the bindings shared with the orchestrator."""

from typing import Optional

from shared.knowledge_bindings import (
    KnowledgeBinding as KnowledgeBinding,
    build_knowledge_bindings as build_knowledge_bindings,
    slugify_kb_alias as slugify_kb_alias,
)
from shared.native_kb import (
    NATIVE_PROJECT_CONFIG_KEY as NATIVE_PROJECT_CONFIG_KEY,
    native_kb_project_id as native_kb_project_id,
)


def split_note_handle(value: str) -> tuple[Optional[str], str]:
    """Split ``alias:slug`` while preserving legacy unqualified slugs."""
    slug = (value or "").lstrip()
    alias = ""
    if ":" in slug and not slug.startswith("knowledge/"):
        alias, slug = slug.split(":", 1)
        slug = slug.lstrip()
    # A trailing space can distinguish two Git paths.
    if not slug.startswith("knowledge/"):
        slug = slug.rstrip()
    return alias.strip() or None, slug
