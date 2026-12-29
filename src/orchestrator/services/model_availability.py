"""Whether a configured model can run, and the refusal when it cannot.

Design: ``knowledge-base/knowledge/features/unavailable_model_handling.md``.

The model registry (``shared.runtime.core.model_registry.resolve_model``, over
the admin catalog) is the only
authority for an executable model slot. When it cannot resolve a model the
answer is "not available" — dispatch never guesses a provider from the model
name. :class:`ModelUnavailable` is the one refusal for that case, raised by
the credential injectors once every slot has been checked, so a single
delivery reports all unavailable slots at once.

A slot that inherits its parent's model (``llm._inherit_llm`` on a roster
entry) is not checked by name: the child is overlaid with the parent's live
LLM when it is delegated (``agent/subagents/child.py::overlay_live_llm``), so
its frozen model name is a label, not a route.

Pure apart from :func:`unresolved_model_reason`, which reads the catalog
through the store it is given.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from shared.runtime.core.model_registry import UnknownModelError

logger = logging.getLogger(__name__)

# Why a model cannot run. ``disabled``: the admin catalog has the model but
# every row is ``enabled = false``. ``capability``: an enabled row exists but
# not for the slot's capability. ``unknown``: no registry source knows it.
REASON_DISABLED = "disabled"
REASON_CAPABILITY = "capability"
REASON_UNKNOWN = "unknown"
# ``endpoint_key``: the model resolves, but its endpoint's stored API key did
# not decrypt (the encryption key was rotated, or the row was copied from
# another installation). Carried as :class:`EndpointKeyUnreadable`, which
# names the endpoint for the message.
REASON_ENDPOINT_KEY = "endpoint_key"
# ``endpoint_pin``: the model resolves, but the TLS certificate pinned for its
# endpoint can't be read. A pin that can't be read is never treated as no pin.
# Carried as :class:`EndpointPinUnreadable`, which names the endpoint.
REASON_ENDPOINT_PIN = "endpoint_pin"
# ``not_allowed``: the model runs, but this principal may not use it — a
# restricted model they are not listed for, or one off their model_selection
# list (restricted_models.md, Layer 3).
REASON_NOT_ALLOWED = "not_allowed"
#: The refusals that name an endpoint: the fix is there, not another model.
_ENDPOINT_REASONS = (REASON_ENDPOINT_KEY, REASON_ENDPOINT_PIN)

MODEL_UNAVAILABLE_CODE = "model.unavailable"

# Where the user changes the model, for the refusal text (§ Messages).
WHERE_SESSION = "this session's settings"
WHERE_JOB = "the job's configuration"
WHERE_ACCOUNT = "Settings → Defaults"

# The cockpit's chat banner cuts a message at 240 characters (sanitizeError).
_MESSAGE_LIMIT = 240


@dataclass(frozen=True)
class ModelSlot:
    """One model-bearing section of a config (blob ``agent`` or override)."""

    label: str
    section: dict[str, Any]
    capability: str
    inherited: bool


def model_slots(config: dict[str, Any] | None) -> list[ModelSlot]:
    """Every model-bearing section of an ``agent`` blob or a
    ``config_override``-shaped dict — the two share these keys.

    ``llm``, the legacy ``llm.strategic`` / ``llm.tactical`` blocks (no-blob
    fallback path only), ``llm.summarization``, ``auxiliary``, the roster-wide
    ``subagents.llm`` and every roster entry's ``llm`` plus its own
    ``summarization``. Only mappings are returned; a section without a model is
    returned too (callers that inject credentials need it), so check
    :func:`slot_model` before treating a slot as a model.
    """
    # Lazy: the preferences router imports this module and must stay inert
    # without the agent config loader (test_preferences_dependency_isolation).
    from shared.runtime.core.loader import ROSTER_INHERIT_MARKER

    if not isinstance(config, dict):
        return []
    out: list[ModelSlot] = []

    def _add(label: str, section: object, capability: str) -> None:
        if isinstance(section, dict):
            out.append(
                ModelSlot(
                    label=label,
                    section=section,
                    capability=capability,
                    inherited=bool(section.get(ROSTER_INHERIT_MARKER)),
                )
            )

    llm = config.get("llm")
    _add("llm", llm, "chat")
    if isinstance(llm, dict):
        for key in ("strategic", "tactical", "summarization"):
            _add(f"llm.{key}", llm.get(key), "chat")
    _add("auxiliary", config.get("auxiliary"), "auxiliary")
    subagents = config.get("subagents")
    if isinstance(subagents, dict):
        _add("subagents.llm", subagents.get("llm"), "chat")
        roster = subagents.get("roster")
        if isinstance(roster, dict):
            for name, entry in roster.items():
                if not isinstance(entry, dict):
                    continue
                entry_llm = entry.get("llm")
                _add(f"subagents.roster.{name}.llm", entry_llm, "chat")
                if isinstance(entry_llm, dict):
                    _add(
                        f"subagents.roster.{name}.llm.summarization",
                        entry_llm.get("summarization"),
                        "chat",
                    )
    return out


#: Slot labels the delivery check refuses (Layer 3): the chat slots, the same
#: set the grants PDP walks (``capability_grants._fragment_models``). Every
#: other model slot is a helper slot: one the principal may not use falls back
#: instead (restricted_models.md § Build decisions, B5/B9).
def is_helper_slot(label: str) -> bool:
    """``auxiliary`` and every ``summarization`` slot: never refused, only
    replaced by an allowed model or cleared."""
    return label == "auxiliary" or label.endswith("summarization")


def slot_model(slot: ModelSlot) -> str | None:
    """The slot's model id, or ``None`` for no model / the bare ``inherit``
    sentinel (a model-less parent, not a model)."""
    from shared.runtime.core.loader import INHERIT_MODEL

    model = slot.section.get("model")
    if not model or model == INHERIT_MODEL:
        return None
    return str(model)


class EndpointKeyUnreadable(str):
    """:data:`REASON_ENDPOINT_KEY`, naming the endpoint whose stored key did
    not decrypt.

    A ``str`` equal to the constant, so every seam that passes a reason along
    (``inject_model_credentials``' return, ``UnavailableModel.reason``,
    comparisons with the ``REASON_*`` constants) carries it unchanged; the
    message and :meth:`UnavailableModel.as_dict` read :attr:`endpoint`.
    """

    endpoint: str

    def __new__(cls, endpoint: str) -> "EndpointKeyUnreadable":
        reason = super().__new__(cls, REASON_ENDPOINT_KEY)
        reason.endpoint = str(endpoint)
        return reason

    def __getnewargs__(self) -> tuple[str]:  # copy / pickle keep the endpoint
        return (self.endpoint,)


class EndpointPinUnreadable(str):
    """:data:`REASON_ENDPOINT_PIN`, naming the endpoint whose pinned
    certificate can't be read; carried like :class:`EndpointKeyUnreadable`."""

    endpoint: str

    def __new__(cls, endpoint: str) -> "EndpointPinUnreadable":
        reason = super().__new__(cls, REASON_ENDPOINT_PIN)
        reason.endpoint = str(endpoint)
        return reason

    def __getnewargs__(self) -> tuple[str]:  # copy / pickle keep the endpoint
        return (self.endpoint,)


def endpoint_key_unreadable(
    endpoint_row: dict[str, Any] | None, endpoint_id: str
) -> EndpointKeyUnreadable | None:
    """The refusal for an endpoint row whose stored key did not decrypt, else
    ``None``.

    The decrypted ``api_key`` is ``None`` both for a key that did not decrypt
    and for an endpoint registered without one; only the store's
    ``api_key_stored`` flag (whether the row holds a ciphertext, set before it
    decrypts — ``PostgresDB.get_user_llm_endpoint``) tells them apart. An
    endpoint registered without a key is not refused: it runs keyless.
    """
    if not endpoint_row or endpoint_row.get("api_key"):
        return None
    if endpoint_row.get("api_key_stored") is not True:
        return None
    return EndpointKeyUnreadable(endpoint_row.get("label") or endpoint_id)


@dataclass(frozen=True)
class UnavailableModel:
    slot: str
    model: str
    reason: str

    def as_dict(self) -> dict[str, str]:
        out = {"slot": self.slot, "model": self.model, "reason": str(self.reason)}
        endpoint = getattr(self.reason, "endpoint", None)
        if endpoint:
            out["endpoint"] = endpoint
        return out


def slot_display(slot: str) -> str:
    """A readable name for a slot label, for messages."""
    if slot == "llm":
        return "main model"
    if slot == "auxiliary":
        return "auxiliary model"
    if slot == "llm.summarization":
        return "summarization model"
    if slot in ("llm.strategic", "llm.tactical"):
        return f"{slot.split('.', 1)[1]} model"
    if slot == "subagents.llm":
        return "helper agents' model"
    prefix = "subagents.roster."
    if slot.startswith(prefix):
        rest = slot[len(prefix) :]
        if rest.endswith(".llm.summarization"):
            return f"helper agent {rest[: -len('.llm.summarization')]}'s summarization model"
        if rest.endswith(".llm"):
            return f"helper agent {rest[: -len('.llm')]}"
    return slot


def _clip(text: str) -> str:
    if len(text) <= _MESSAGE_LIMIT:
        return text
    return text[: _MESSAGE_LIMIT - 1].rstrip() + "…"


class ModelUnavailable(Exception):
    """One or more configured models cannot run.

    ``entries`` names every unavailable slot. :meth:`message` renders the
    user-facing text; ``where`` says where the user can change the model and
    ``is_admin`` adds the re-enable hint for a disabled model.
    """

    code = MODEL_UNAVAILABLE_CODE

    def __init__(self, entries: list[UnavailableModel]):
        if not entries:
            raise ValueError("ModelUnavailable needs at least one entry")
        self.entries = list(entries)
        super().__init__(self.message())

    def message(self, *, where: str | None = None, is_admin: bool = False) -> str:
        return render_unavailable_message(self.entries, where=where, is_admin=is_admin)

    def detail(
        self, *, where: str | None = None, is_admin: bool = False
    ) -> dict[str, Any]:
        """The HTTP ``detail`` object: the cockpit shows ``message``."""
        return {
            "code": self.code,
            "message": self.message(where=where, is_admin=is_admin),
            "entries": [entry.as_dict() for entry in self.entries],
        }


def render_unavailable_message(
    entries: list[UnavailableModel],
    *,
    where: str | None = None,
    is_admin: bool = False,
) -> str:
    """The § Messages text of the design note, for one or more entries.

    An endpoint whose stored key did not decrypt, or whose pinned certificate
    can't be read, is named first, once however many slots use it: choosing
    another model is not the fix, repairing the endpoint is. Any other entries
    follow in their own wording.
    """
    key_entries = [e for e in entries if e.reason == REASON_ENDPOINT_KEY]
    pin_entries = [e for e in entries if e.reason == REASON_ENDPOINT_PIN]
    model_entries = [e for e in entries if e.reason not in _ENDPOINT_REASONS]
    parts: list[str] = []
    if key_entries:
        parts.append(_endpoint_key_text(key_entries))
    if pin_entries:
        parts.append(_endpoint_pin_text(pin_entries))
    if model_entries:
        parts.append(_model_text(model_entries, where=where))
    text = " ".join(parts)
    if is_admin and any(e.reason == REASON_DISABLED for e in entries):
        text += " You can re-enable it in Settings → Models → Catalog."
    return _clip(text)


def _endpoint_labels(entries: list[UnavailableModel]) -> list[str]:
    labels: list[str] = []
    for entry in entries:
        label = getattr(entry.reason, "endpoint", None) or entry.model
        if label not in labels:
            labels.append(label)
    return labels


def _endpoint_pin_text(entries: list[UnavailableModel]) -> str:
    labels = _endpoint_labels(entries)
    if len(labels) == 1:
        return (
            f"The certificate pinned for the model endpoint '{labels[0]}' can't "
            "be read. Trust its certificate again or remove the pin in "
            "Settings → Models."
        )
    listed = ", ".join(f"'{label}'" for label in labels)
    return (
        f"The certificates pinned for the model endpoints {listed} can't be "
        "read. Trust their certificates again or remove the pins in "
        "Settings → Models."
    )


def _endpoint_key_text(entries: list[UnavailableModel]) -> str:
    labels = _endpoint_labels(entries)
    if len(labels) == 1:
        return (
            f"The model endpoint '{labels[0]}' has a stored API key that can't "
            "be decrypted. Re-add the key in Settings → Models."
        )
    listed = ", ".join(f"'{label}'" for label in labels)
    return (
        f"The model endpoints {listed} have stored API keys that can't be "
        "decrypted. Re-add the keys in Settings → Models."
    )


def _model_text(entries: list[UnavailableModel], *, where: str | None) -> str:
    place = where or "the settings"
    if len(entries) == 1:
        entry = entries[0]
        name = slot_display(entry.slot)
        if entry.reason == REASON_UNKNOWN:
            text = (
                f"The model `{entry.model}` ({name}) is not configured on this "
                f"installation. Choose another model in {place}."
            )
        elif entry.reason == REASON_CAPABILITY:
            text = (
                f"The model `{entry.model}` cannot be used as the {name}. "
                f"Choose another model in {place}."
            )
        elif entry.reason == REASON_NOT_ALLOWED:
            text = (
                f"The model `{entry.model}` ({name}) is not available to you. "
                f"Choose another model in {place}, or ask your administrator."
            )
        else:
            text = (
                f"The model `{entry.model}` ({name}) is no longer available. "
                f"Choose another model in {place}, or ask your administrator."
            )
    else:
        listed = ", ".join(f"`{e.model}` ({slot_display(e.slot)})" for e in entries)
        text = (
            f"These models are no longer available: {listed}. "
            f"Choose other models in {place}, or ask your administrator."
        )
    return text


def keeps_explicit_transport(section: dict[str, Any], reason: str) -> bool:
    """Whether an unresolved slot still runs on a route its config names.

    A model the registry does not know (or not for this capability) may carry
    an explicit ``provider`` or ``base_url`` from its config — a self-hosted
    endpoint an expert names, say. That route is the caller's, not a guess, so
    it is kept. A *disabled* catalog model is refused even then: the admin
    turned it off.
    """
    if reason == REASON_DISABLED:
        return False
    return bool(section.get("base_url") or section.get("provider"))


def render_fallback_notice(notice: dict[str, Any]) -> str:
    """The § Messages fallback notice for a skipped default: the user's own, or
    a system default their models do not include."""
    slot = notice["slot"]
    kind = "model" if slot == "llm" else slot_display(slot)
    if str(notice.get("source") or "").startswith("system."):
        text = (
            f"The system's default {kind} `{notice['skipped']}` is not available to you"
        )
    else:
        text = f"Your default {kind} `{notice['skipped']}` is no longer available"
    if notice.get("used"):
        text += f", so this session uses `{notice['used']}`"
    return _clip(f"{text}. Choose a new default in {WHERE_ACCOUNT}.")


async def stale_account_model_reason(
    model_id: str, *, user_id: str | None, capability: str, store: Any
) -> str | None:
    """Why a stored account preference names a model that cannot run, else
    ``None`` — also ``None`` when the registry has no source installed yet
    (before startup, or a unit test), because that is "cannot tell", not
    "unavailable". Uses the module resolver, which is what a test patches."""
    from shared.runtime.core import model_registry

    if not model_registry.lookups_registered():
        return None
    return await model_unavailable_reason(
        model_id,
        user_id=user_id,
        capability=capability,
        store=store,
        resolve_model=model_registry.resolve_model,
    )


async def unresolved_model_reason(store: Any, model_id: str) -> str:
    """Why the registry could not resolve ``model_id`` — call it only after
    ``resolve_model`` raised ``UnknownModelError``.

    Reads every catalog row naming the model regardless of ``enabled``
    (``store.catalog_model_states``). The lookup only words the refusal, so a
    store without that method (a test fake) or a failed read yields
    ``unknown`` rather than breaking the dispatch that is being refused.
    """
    lookup = getattr(store, "catalog_model_states", None)
    if lookup is None:
        return REASON_UNKNOWN
    try:
        rows = await lookup(model_id) or []
    except Exception:  # noqa: BLE001 — wording only; the refusal stands
        logger.warning(
            "Model availability: catalog lookup for %r failed; reporting it as unknown",
            model_id,
            exc_info=True,
        )
        return REASON_UNKNOWN
    if not rows:
        return REASON_UNKNOWN
    if any(row.get("enabled") for row in rows):
        return REASON_CAPABILITY
    return REASON_DISABLED


async def model_unavailable_reason(
    model_id: str,
    *,
    user_id: str | None,
    capability: str,
    store: Any,
    resolve_model: Callable[..., Awaitable[Any]],
) -> str | None:
    """``None`` when ``model_id`` resolves for ``capability``, else the reason."""
    try:
        await resolve_model(model_id, capability=capability)
        return None
    except UnknownModelError:
        return await unresolved_model_reason(store, model_id)


async def unavailable_slots(
    config: dict[str, Any] | None,
    *,
    user_id: str | None,
    store: Any,
    resolve_model: Callable[..., Awaitable[Any]],
) -> list[UnavailableModel]:
    """Every non-inherited model slot of ``config`` whose model cannot run.

    Used where the full credential injection is not wanted (input admission,
    a settings change): it only asks the registry.
    """
    found: list[UnavailableModel] = []
    for slot in model_slots(config):
        model = slot_model(slot)
        if model is None or slot.inherited:
            continue
        reason = await model_unavailable_reason(
            model,
            user_id=user_id,
            capability=slot.capability,
            store=store,
            resolve_model=resolve_model,
        )
        if reason is None or keeps_explicit_transport(slot.section, reason):
            continue
        found.append(UnavailableModel(slot=slot.label, model=model, reason=reason))
    return found


__all__ = [
    "MODEL_UNAVAILABLE_CODE",
    "REASON_CAPABILITY",
    "REASON_DISABLED",
    "REASON_ENDPOINT_KEY",
    "REASON_ENDPOINT_PIN",
    "REASON_NOT_ALLOWED",
    "REASON_UNKNOWN",
    "WHERE_ACCOUNT",
    "WHERE_JOB",
    "WHERE_SESSION",
    "EndpointKeyUnreadable",
    "EndpointPinUnreadable",
    "ModelSlot",
    "ModelUnavailable",
    "UnavailableModel",
    "endpoint_key_unreadable",
    "is_helper_slot",
    "keeps_explicit_transport",
    "model_slots",
    "model_unavailable_reason",
    "render_fallback_notice",
    "render_unavailable_message",
    "slot_display",
    "slot_model",
    "stale_account_model_reason",
    "unavailable_slots",
    "unresolved_model_reason",
]
