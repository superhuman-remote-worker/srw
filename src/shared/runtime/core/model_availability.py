"""Model availability for a single dispatch, independent of provider credentials.

Only an explicit "0" means a role is deliberately absent. A legacy dispatch
without flags keeps its existing behavior, including transport errors.
"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, Mapping

if TYPE_CHECKING:
    from shared.runtime.core.loader import AgentConfig, MemoryConfig


VECTOR_AVAILABILITY_ENV_KEYS = (
    "SRW_EMBEDDING_AVAILABLE",
    "SRW_RERANK_AVAILABLE",
    "SRW_KB_EMBEDDING_AVAILABLE",
)

MEMORY_EMBEDDING_ENV_KEYS = (
    "EMBEDDING_PROVIDER",
    "EMBEDDING_MODEL",
    "EMBEDDING_SERVED_MODEL",
    "EMBEDDING_DIMENSIONS",
    "EMBEDDING_RECIPE",
    "EMBEDDING_BASE_URL",
    "EMBEDDING_API_KEY",
    "EMBEDDING_TLS_PINNED_CERT",
    "RERANK_MODEL",
    "RERANK_SERVED_MODEL",
    "RERANK_BASE_URL",
    "RERANK_API_KEY",
    "RERANK_TLS_PINNED_CERT",
)


def apply_memory_availability(
    memory_config: MemoryConfig, env_keys: Mapping | None
) -> None:
    """Restrict one workload's memory before binding tools, scorers or writers."""
    missing = [
        role
        for role in ("embedding", "rerank")
        if (env_keys or {}).get(f"SRW_{role.upper()}_AVAILABLE") == "0"
    ]
    if not missing:
        return
    memory_config.enabled = False
    memory_config.manager_enabled = False
    if memory_config.required:
        raise ValueError(
            "memory.required=true needs both embedding and rerank models. "
            f"Configure the missing role(s) in Settings → Models: {', '.join(missing)}."
        )


def runtime_model_config(
    config: AgentConfig, env_keys: Mapping
) -> tuple[AgentConfig, str | None]:
    """Apply dispatch-only limits without modifying a boot or resume snapshot.

    Return the error for each runtime's existing required-memory handling
    (a failed Session attach or a worker freeze). A text-only KB still has
    tools, but should not automatically inject notes into the prompt.
    """
    if not any(env_keys.get(key) == "0" for key in VECTOR_AVAILABILITY_ENV_KEYS):
        return config, None
    effective = replace(config, memory=replace(config.memory))
    if env_keys.get("SRW_KB_EMBEDDING_AVAILABLE") == "0":
        effective.knowledge_injection = replace(
            config.knowledge_injection, enabled=False
        )
    try:
        apply_memory_availability(effective.memory, env_keys)
    except ValueError as exc:
        return effective, str(exc)
    return effective, None
