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
    raw = (value or "").strip()
    if ":" not in raw or raw.startswith("knowledge/"):
        return None, raw
    alias, slug = raw.split(":", 1)
    return alias.strip() or None, slug.strip()
