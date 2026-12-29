"""Readiness for the Cockpit checklist and the job and Session admission gate.

One model can fill both the chat and auxiliary slots. Embedding and rerank
are auto-pinned when available. They block admission only for installations
that explicitly disable optional capability fallback. Dispatch separately
determines which vector features a particular workload can use.
"""

from __future__ import annotations

import logging
import os
from typing import Any

from orchestrator.services.llm_endpoint_probe import embedding_pin_problem
from shared.helm_provenance import AUTO_PIN_BREADCRUMB, SOURCE_DEFAULT

logger = logging.getLogger(__name__)

REQUIRED_CAPABILITIES = ("chat", "auxiliary")
VECTOR_CAPABILITIES = ("embedding", "rerank")
# Preserve pin order across startup, catalog updates, seeds and imports.
AUTO_PIN_CAPABILITIES = ("chat", "embedding", "auxiliary", "rerank")
OPTIONAL_CAPABILITIES = ("vision", "whisper", "tts")
REQUIRED_EXPERT_DEFAULTS = ("worker", "session")

# Strict installations retain the original four-role gate. Vision and
# audio remain optional in both modes.
DEFAULT_FALLBACK_OPTIONAL_TO_CHAT = True


async def compute_readiness(db: Any) -> dict[str, Any]:
    """Build the readiness payload consumed by the cockpit + dispatcher.

    Returns:
        ``{ready, missing_providers, missing_capabilities, missing_defaults,
        missing_expert_defaults, optional_capability_fallbacks}``.

        - ``ready`` is False iff any required capability is missing rows, a
          model default pin, or an application expert default.
        - ``missing_providers`` is non-empty only when *no* provider is
          configured at all (the existing onboarding gate's signal).
        - ``optional_capability_fallbacks`` carries the per-capability
          fallback target so the cockpit can render the right hint.
    """
    api_keys = await db.list_system_api_keys()
    endpoints = await db.list_system_llm_endpoints()
    # Search/fetch/TTS services share the endpoint table with model transports.
    # Use catalog rows rather than labels (operators can rename them).
    # A newly added endpoint without catalog rows still completes this first
    # setup step; model capabilities/defaults are checked separately below.
    research_only: set[str] = set()
    model_endpoints: set[str] = set()
    if endpoints and not api_keys:
        # Local: provider_catalog imports this module.
        from orchestrator.services.provider_catalog import endpoint_service_adapter

        for model in await db.list_models(provider_kind="endpoint"):
            ref = str(model["provider_ref"])
            caps = set(model.get("capabilities") or [])
            if endpoint_service_adapter([model]) or (
                caps
                and caps
                <= {
                    "search",
                    "fetch",
                    "live_voice",
                    "image_generation",
                    "media_embedding",
                }
            ):
                research_only.add(ref)
            else:
                model_endpoints.add(ref)
    research_only -= model_endpoints
    has_any_provider = bool(api_keys) or any(
        str(endpoint["id"]) not in research_only for endpoint in endpoints
    )

    counts = await db.count_enabled_models_by_capability()
    pinned_caps = set(await db.list_default_pin_capabilities())

    fallback_to_chat = await _fallback_optional_capabilities_to_chat(db)
    required = REQUIRED_CAPABILITIES if fallback_to_chat else AUTO_PIN_CAPABILITIES
    missing_capabilities = [cap for cap in required if counts.get(cap, 0) <= 0]
    # A default pin is required only when at least one row exists for the
    # capability; pinning into a thin air doesn't help anyone.
    missing_defaults = [
        cap for cap in required if counts.get(cap, 0) > 0 and cap not in pinned_caps
    ]

    # Report absent vector roles explicitly. They never use a chat model.
    optional_fallbacks: dict[str, str | None] = {
        cap: "disabled" for cap in VECTOR_CAPABILITIES if counts.get(cap, 0) <= 0
    }
    for cap in OPTIONAL_CAPABILITIES:
        if counts.get(cap, 0) > 0:
            optional_fallbacks[cap] = None  # natively available
        elif cap == "vision" and fallback_to_chat:
            optional_fallbacks[cap] = "use_chat"
        else:
            optional_fallbacks[cap] = None  # disabled (no fallback)

    missing_providers: list[str] = [] if has_any_provider else ["any"]

    missing_expert_defaults: list[str] = []
    if os.getenv("EXPERTS_DB_ENABLED", "true").lower().strip() in (
        "true",
        "1",
        "yes",
    ):
        # The query joins the pointer to its expert row, so a missing/corrupt
        # target is reported the same way as an absent pointer. Startup seeds
        # both slots; this check catches runtime/operator drift afterward.
        expert_defaults = await db.list_application_expert_defaults()
        configured_types = {
            str(row.get("expert_type") or row.get("default_type"))
            for row in expert_defaults
        }
        missing_expert_defaults = [
            expert_type
            for expert_type in REQUIRED_EXPERT_DEFAULTS
            if expert_type not in configured_types
        ]

    ready = (
        has_any_provider
        and not missing_capabilities
        and not missing_defaults
        and not missing_expert_defaults
    )

    return {
        "ready": ready,
        "missing_providers": missing_providers,
        "missing_capabilities": missing_capabilities,
        "missing_defaults": missing_defaults,
        "missing_expert_defaults": missing_expert_defaults,
        "optional_capability_fallbacks": optional_fallbacks,
    }


async def auto_pin_required_defaults(
    db: Any, *, checked_embeddings: set[str] | None = None, usage_ledger=None
) -> list[tuple[str, str]]:
    """Pin each unpinned conversational or vector role that has enabled rows.

    The pinned row is the one dispatch already falls back to when no pin
    exists (the first enabled row by ``display_label``, see
    ``PostgresDB.resolve_default_for_capability``), so auto-pinning changes
    no runtime behaviour: it only makes the choice visible in Admin → Models
    → Defaults and satisfies the readiness gate. In the usual one-model-at-a-
    time setup that is simply the first model added for the capability.

    Never replaces a pin: a capability that already names a model is skipped,
    and the write itself is conditional, so an admin pin racing this call
    wins. Auto pins carry ``updated_by=AUTO_PIN_BREADCRUMB`` so a declared
    ``llm.seed.defaults`` entry can still replace them.

    Returns the ``(capability, model_id)`` pairs it pinned.
    """
    pinned = set(await db.list_default_pin_capabilities())
    pinned_now: list[tuple[str, str]] = []
    for capability in AUTO_PIN_CAPABILITIES:
        if capability in pinned:
            continue
        candidates = await db.list_models_by_capability_alphabetical(capability)
        for candidate in candidates:
            model_id = candidate["model_id"]
            if capability != "embedding" or (
                checked_embeddings and model_id in checked_embeddings
            ):
                break
            problem = await embedding_pin_problem(
                db, candidate, usage_ledger=usage_ledger
            )
            if not problem:
                break
            logger.error("Cannot pin embedding model %s. %s", model_id, problem)
        else:
            continue
        if await db.pin_default_llm_model_if_unset(
            capability,
            model_id,
            updated_by=AUTO_PIN_BREADCRUMB,
            source=SOURCE_DEFAULT,
        ):
            logger.info(
                "auto-pinned default %s model to %s (no pin was set)",
                capability,
                model_id,
            )
            pinned_now.append((capability, model_id))
    return pinned_now


async def try_auto_pin_required_defaults(
    db: Any, *, checked_embeddings: set[str] | None = None, usage_ledger=None
) -> list[tuple[str, str]]:
    """:func:`auto_pin_required_defaults` for write paths that must not fail.

    Called after catalog writes (admin API, seed Job, subscription import,
    startup); a failure is logged and leaves the capability for the admin to
    pin, which is exactly the pre-auto-pin behaviour.
    """
    try:
        return await auto_pin_required_defaults(
            db, checked_embeddings=checked_embeddings, usage_ledger=usage_ledger
        )
    except Exception:
        logger.warning("auto-pinning required default models failed", exc_info=True)
        return []


async def _fallback_optional_capabilities_to_chat(db: Any) -> bool:
    """Read the ``llm.fallback_optional_capabilities_to_chat`` system flag.

    Default ``True`` (pragmatic — operators who want strict separation
    flip the flag).
    """
    row = await db.get_system_setting("llm.fallback_optional_capabilities_to_chat")
    if row is None:
        return DEFAULT_FALLBACK_OPTIONAL_TO_CHAT
    value = row.get("value")
    if isinstance(value, dict):
        return bool(value.get("enabled", DEFAULT_FALLBACK_OPTIONAL_TO_CHAT))
    if isinstance(value, bool):
        return value
    return DEFAULT_FALLBACK_OPTIONAL_TO_CHAT


def gate_error_detail(readiness: dict[str, Any]) -> dict[str, Any]:
    """Shape the 503 error body for ``POST /api/jobs`` / ``POST /api/persistent/threads``.

    Carries the same ``missing_*`` fields the cockpit reads from
    ``/api/system/readiness`` so the UI can deep-link to the right admin
    page from either source.
    """
    return {
        "error": "system_not_ready",
        "missing_providers": readiness.get("missing_providers", []),
        "missing_capabilities": readiness.get("missing_capabilities", []),
        "missing_defaults": readiness.get("missing_defaults", []),
        "missing_expert_defaults": readiness.get("missing_expert_defaults", []),
        "message": _build_message(readiness),
    }


def _build_message(readiness: dict[str, Any]) -> str:
    parts: list[str] = []
    if readiness.get("missing_providers"):
        parts.append("Configure at least one provider key or endpoint")
    if readiness.get("missing_capabilities"):
        caps = ", ".join(readiness["missing_capabilities"])
        parts.append(f"add a model row for: {caps}")
    if readiness.get("missing_defaults"):
        caps = ", ".join(readiness["missing_defaults"])
        parts.append(f"pin a default model for: {caps}")
    if readiness.get("missing_expert_defaults"):
        expert_types = ", ".join(readiness["missing_expert_defaults"])
        parts.append(f"select an application default expert for: {expert_types}")
    if not parts:
        return "System ready."
    return (
        "System not ready — "
        + "; ".join(parts)
        + ". Visit the relevant Admin settings to finish setup."
    )
