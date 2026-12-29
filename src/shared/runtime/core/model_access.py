"""Who may use a catalog model: the one predicate every model check calls.

A non-admin may use model ``m`` only if both hold
(``knowledge-base/knowledge/features/restricted_models.md`` § The rule):

1. ``model_selection`` allows ``m`` (no list, or ``m`` is on it), and
2. ``m`` is open to everyone, or a restricted row that lists the user or a
   project in scope. The resolver folds that into ``model_denied``: the ids
   of the restricted rows the principal is *not* listed for.

The second never widens the first. Admins skip both: their grants resolve to
``None``. Embedding and rerank are outside both settings (decision 4), so the
callers never ask this about them.

Framework-free: it reads a resolved grants dict, nothing else. Keeping the list
path (``/api/models``) and the check path (the PDP, the default resolver, the
delivery backstop) on this one function is what keeps them from disagreeing.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

#: The grants-dict key holding the restricted model ids a principal may not
#: use. Not a ``CATALOG`` key: never shown on the grants page, never sent to a
#: client (``/api/users/me/capabilities`` strips it), never printed to an agent.
MODEL_DENIED_KEY = "model_denied"

#: Capabilities outside both settings (decision 4): every user may use any
#: enabled embedding or rerank row, and a row whose only capabilities are these
#: cannot be restricted.
EXEMPT_CAPABILITIES = frozenset({"embedding", "media_embedding", "rerank"})

#: The helper capabilities a user can pick, which ``model_selection`` covers
#: since 0583 (decision 5). Embedding and rerank are exempt.
HELPER_CAPABILITIES = (
    "auxiliary",
    "vision",
    "whisper",
    "tts",
    "search",
    "fetch",
    "image_generation",
    "live_voice",
)


def model_allowed(model_id: Any, grants: Mapping[str, Any] | None) -> bool:
    """Whether the principal ``grants`` belongs to may use ``model_id``.

    ``grants is None`` is an admin (``resolve_runner_grants``'s bypass). A
    value that isn't a non-empty string is not a model and is not judged.
    """
    if grants is None or not isinstance(model_id, str) or not model_id:
        return True
    if model_id in (grants.get(MODEL_DENIED_KEY) or ()):
        return False
    allowed = grants.get("model_selection")
    return allowed is None or model_id in allowed


def refusal_reason(model_id: Any, grants: Mapping[str, Any] | None) -> str | None:
    """The violation text for a model ``model_allowed`` refuses, else ``None``.

    Restricted first: a model both restricted and off the list is reported as
    not available, which is the more specific reason. Both texts carry the
    ``model_selection:`` prefix every consumer of a violation keys on.
    """
    if model_allowed(model_id, grants):
        return None
    if model_id in ((grants or {}).get(MODEL_DENIED_KEY) or ()):
        return f"model_selection: model '{model_id}' is not available to you"
    return f"model_selection: model '{model_id}' is not in the permitted set"


_REFUSAL_PREFIX = "model_selection: model '"
_REFUSAL_SUFFIXES = ("' is not available to you", "' is not in the permitted set")


def refused_models(violations: Iterable[str]) -> list[str] | None:
    """The model ids a PDP refusal names, when EVERY violation is a model
    refusal (``refusal_reason``'s texts); ``None`` when any other grant is
    involved or nothing is. Lets an attach that only a model blocks answer
    like an unavailable model, naming it, instead of a bare grant denial."""
    models: list[str] = []
    seen = False
    for violation in violations:
        seen = True
        if not violation.startswith(_REFUSAL_PREFIX):
            return None
        rest = violation[len(_REFUSAL_PREFIX) :]
        suffix = next((s for s in _REFUSAL_SUFFIXES if rest.endswith(s)), None)
        if suffix is None:
            return None
        model = rest[: -len(suffix)]
        if model not in models:
            models.append(model)
    return models if seen else None


def allowed_ids(
    model_ids: Iterable[Any], grants: Mapping[str, Any] | None
) -> list[Any]:
    """``model_ids`` without the ones ``grants`` may not use, order kept."""
    return [m for m in model_ids if model_allowed(m, grants)]


def without_model_denied(grants: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """A copy of ``grants`` without the deny set, for anything a client or an
    agent reads: the deny list names exactly the models hidden from the user."""
    if grants is None:
        return None
    return {k: v for k, v in grants.items() if k != MODEL_DENIED_KEY}


__all__ = [
    "EXEMPT_CAPABILITIES",
    "HELPER_CAPABILITIES",
    "MODEL_DENIED_KEY",
    "allowed_ids",
    "model_allowed",
    "refusal_reason",
    "refused_models",
    "without_model_denied",
]
