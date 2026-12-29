"""Per-provider model discovery for the Admin → Providers key save flow.

When an admin saves or rotates a system API key, the orchestrator calls
``discover_models(provider, api_key)`` to fetch the provider's model
listing, runs each entry through the family matcher, and stages the
result on ``system_api_keys.discovery_cache_json``. The cockpit reads
that cache to render a confirmation dialog so the admin can pick which
models actually become catalog rows — one source of truth, no automatic
catalog growth.

Provider sources match the table in ``knowledge-base/knowledge/features/models_yaml_removal.md``:

| Provider   | Source                                                        |
|------------|---------------------------------------------------------------|
| openai     | GET https://api.openai.com/v1/models                          |
| google     | GET https://generativelanguage.googleapis.com/v1beta/models   |
| groq       | GET https://api.groq.com/openai/v1/models                     |
| openrouter | GET https://openrouter.ai/api/v1/models                       |
| mistral    | GET https://api.mistral.ai/v1/models                          |
| cortecs    | GET https://api.cortecs.ai/v1/models                          |
| anthropic  | Skipped — no authed listing with the metadata we need         |
| vision     | Skipped — env-bridge provider, not a chat catalog source      |

Each candidate carries:

- ``model_id``                — provider-native identifier
- ``detected_family``         — output of family_matcher.detect_family()
- ``supported``               — True iff family ≠ "default"
- ``suggested_capabilities``  — best-effort capabilities[] from the ID
- ``suggested_display_label``

ElevenLabs is an endpoint, not a key: Discover on it asks
:func:`discover_elevenlabs_models`, and the admin adds all or some.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Iterable, Mapping
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit

import httpx

from orchestrator.seed.llm_config import ELEVENLABS_DEFAULT_VOICE
from orchestrator.services import family_matcher
from orchestrator.services.llm_endpoint_probe import (
    declares_live_voice,
    is_image_generation_id,
)
from orchestrator.services.live.voice_models import ELEVENLABS, ELEVENLABS_KEY_ENV
from orchestrator.services.subscription_discovery import (
    SUPPORT_NEEDS_REVIEW,
    SUPPORT_SUPPORTED,
    DiscoveryResult,
    ModelCandidate,
)
from orchestrator.services.tts import _elevenlabs_error_message
from shared.hidden_credentials import hide_transport_credentials
from shared.live_voice.row import ONLY, ROW_KEY
from shared.tls_pinning import TlsPin, httpx_client_kwargs

logger = logging.getLogger(__name__)


# Discovery cache TTL — provider catalogs change on the order of weeks.
# 24h cap prevents stale lists from blocking new model adoption while keeping
# API call volume low. Admin can force-rediscover via the explicit endpoint.
DISCOVERY_CACHE_TTL = timedelta(hours=24)

# Providers we know how to enumerate. Anthropic and the env-bridge "vision"
# provider are deliberately absent — see module docstring for the rationale.
DISCOVERABLE_PROVIDERS = {
    "openai",
    "google",
    "groq",
    "openrouter",
    "mistral",
    "cortecs",
}


# Substrings that flag a chat-capable model as also serving vision.
# Matched lower-case. Plain substring (not regex) for ergonomics: every
# ID variant of a known multimodal family stays covered.
#
# Adding a new entry: prefer the most specific common prefix (e.g.
# ``claude-opus`` covers claude-opus-4-1, claude-opus-4-7 etc; we don't
# need a separate row per dot-version).
_MULTIMODAL_PATTERNS = (
    "gpt-4o",
    "gpt-4-vision",
    "gpt-5",  # GPT-5 family is multimodal end-to-end
    "gemini-1.5",  # gemini-1.5-pro, -flash, -flash-8b all do vision
    "gemini-2",  # gemini-2.x family is multimodal
    "gemini-3",
    "gemini-4",
    "claude-opus",
    "claude-sonnet",
    "claude-3.5",
    "claude-3.7",
    "claude-haiku",
    "claude-4",  # claude-4 family is multimodal
    "qwen2-vl",
    # DeepSeek V4.1 Flash; V4 Pro and the older deepseek-v4-flash are text-only.
    "deepseek-flash",
    "deepseek-v4.1-flash",
    "deepseek-v4-flash-vision-exp",
    "qwen2.5-vl",
    # The 27B is the open vision-language model; the 2.4T-A95B is text-only.
    "qwen3.8-27b",
    # M4 takes image and video; older MiniMax rows are set by hand.
    "minimax-m4",
    # GLM-5.4 takes image and video; the GLM-5.3 flagship is text-only.
    "glm-5.4",
    # Mistral 3 multimodal generalists (Large 3 / Medium 3.5 / Small 4) + Pixtral.
    # Codestral / Ministral stay text-only, so no entry for them.
    "mistral-large",
    "mistral-medium",
    "mistral-small",
    "pixtral",
)


def _is_multimodal_chat(model_id: str) -> bool:
    """True when ``model_id`` is a known multimodal chat family."""
    lower = model_id.lower()
    return any(p in lower for p in _MULTIMODAL_PATTERNS)


def _capability_from_model_id(model_id: str) -> str:
    """Best-effort PRIMARY capability guess from a provider model ID.

    Heuristics, evaluated top-down (a listing entry that declares
    ``live_voice`` skips them, see :func:`_candidate_from_id`):
    - ``gpt-live``/``realtime`` substring → ``live_voice``
    - an image-generation id (``gpt-image``, ``dall-e``, ``imagen``,
      ``…-image``) → ``image_generation``, before the multimodal and vision
      rules so ``gemini-3-pro-image`` is not filed as chat+vision
    - ``embedding`` substring → ``embedding``
    - ``whisper`` substring → ``whisper``
    - ``tts``/``speech`` substring → ``tts``
    - matches a known multimodal-chat family → ``chat`` (the array form
      picks up ``vision`` separately via :func:`_is_multimodal_chat`)
    - bare ``vision``/``image`` substring → ``vision`` (vision-only model)
    - everything else → ``chat``

    Returns the singular primary capability — internal helper consumed
    by :func:`_capabilities_from_model_id` to decide whether to auto-
    expand chat into ``[chat, auxiliary]`` and add ``vision`` for
    multimodal chat families.
    """
    lower = model_id.lower()
    if "gpt-live" in lower or "realtime" in lower:
        # A live voice model is never a chat row (it is bound by a phone-line
        # connector, not as an LLM).
        return "live_voice"
    if is_image_generation_id(model_id):
        # A text-to-image model is never a chat or vision row; the agent's
        # generate_image tool calls it.
        return "image_generation"
    if "embedding" in lower:
        return "embedding"
    if "whisper" in lower:
        return "whisper"
    if "tts" in lower or "speech" in lower:
        return "tts"
    # Multimodal chat IDs are PRIMARY chat — vision is a secondary
    # capability surfaced via the array. Check this BEFORE the bare
    # 'vision' branch so gpt-4-vision-preview routes to chat (not vision).
    if _is_multimodal_chat(model_id):
        return "chat"
    # Vision-only / image-input models that aren't part of a known
    # multimodal-chat family (e.g. florence-vision, dall-e-3-image).
    if "vision" in lower or "image" in lower:
        return "vision"
    return "chat"


def _capabilities_from_model_id(model_id: str) -> list[str]:
    """Best-effort ``capabilities[]`` array for a provider model ID.

    Chat-capable IDs auto-expand to ``[chat, auxiliary]`` (chat-capable
    LLMs always serve auxiliary). Known multimodal families (gpt-4o,
    gemini-2, claude-opus, etc.) additionally pick up ``vision``.

    Embedding / whisper / tts / vision-only IDs land as singletons —
    each lives on its own runtime path and shouldn't be conflated with
    chat by the discovery default.
    """
    primary = _capability_from_model_id(model_id)
    if primary != "chat":
        return [primary]
    caps = ["chat", "auxiliary"]
    if _is_multimodal_chat(model_id):
        caps.append("vision")
    return caps


def _candidate_from_id(
    model_id: str, *, display_label: str | None = None, live_voice: bool = False
) -> dict[str, Any]:
    """Wrap a provider-native model ID in the shape the cockpit expects.

    ``supported = (detected_family != "default")``: when the family matcher
    has a non-default rule for this ID, we ship custom prompts/settings for
    it and the dialog defaults the row to checked. Models that fall through
    to ``default`` work but get plain prompts — surfaced as "Generic" with
    the row default-unchecked so the admin opts in deliberately.
    """
    detection = family_matcher.detect_family(model_id)
    return {
        "model_id": model_id,
        "detected_family": detection.family,
        "supported": detection.family != "default",
        "suggested_capabilities": (
            ["live_voice"] if live_voice else _capabilities_from_model_id(model_id)
        ),
        "suggested_display_label": display_label or model_id,
    }


async def _fetch_openai(api_key: str) -> list[dict[str, Any]]:
    """OpenAI ``/v1/models`` returns ``{"data": [{"id": "..."}, ...]}``."""
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(
            "https://api.openai.com/v1/models",
            headers={"Authorization": f"Bearer {api_key}"},
        )
        resp.raise_for_status()
        data = resp.json().get("data") or []
    return [
        _candidate_from_id(item["id"], live_voice=declares_live_voice(item))
        for item in data
        if isinstance(item, dict) and item.get("id")
    ]


async def _fetch_groq(api_key: str) -> list[dict[str, Any]]:
    """Groq exposes the OpenAI-shaped ``/openai/v1/models`` listing."""
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(
            "https://api.groq.com/openai/v1/models",
            headers={"Authorization": f"Bearer {api_key}"},
        )
        resp.raise_for_status()
        data = resp.json().get("data") or []
    return [
        _candidate_from_id(item["id"], live_voice=declares_live_voice(item))
        for item in data
        if isinstance(item, dict) and item.get("id")
    ]


async def _fetch_openrouter(api_key: str) -> list[dict[str, Any]]:
    """OpenRouter exposes ``/api/v1/models``; IDs come pre-namespaced
    (`anthropic/claude-opus-4-7`). The family matcher's OpenRouter prefix
    rule recurses on the trailing segment, so we wrap every ID with
    ``openrouter/`` to keep the family detection deterministic."""
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(
            "https://openrouter.ai/api/v1/models",
            headers={"Authorization": f"Bearer {api_key}"},
        )
        resp.raise_for_status()
        data = resp.json().get("data") or []
    out: list[dict[str, Any]] = []
    for item in data:
        if not isinstance(item, dict):
            continue
        raw_id = item.get("id")
        if not raw_id:
            continue
        # OpenRouter IDs already include vendor/, so prepend openrouter/ to
        # trigger the recursive prefix rule in the matcher.
        wrapped = f"openrouter/{raw_id}"
        label = item.get("name") or raw_id
        out.append(_candidate_from_id(wrapped, display_label=label))
    return out


async def _fetch_google(api_key: str) -> list[dict[str, Any]]:
    """Google's Generative Language API uses an API-key query param. The
    response shape is ``{"models": [{"name": "models/gemini-...", ...}]}``;
    we strip the ``models/`` prefix to get the raw ID."""
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(
            "https://generativelanguage.googleapis.com/v1beta/models",
            params={"key": api_key},
        )
        resp.raise_for_status()
        data = resp.json().get("models") or []
    out: list[dict[str, Any]] = []
    for item in data:
        if not isinstance(item, dict):
            continue
        raw_name = item.get("name") or ""
        # Google returns names like "models/gemini-2.5-pro" — strip the prefix.
        model_id = raw_name.split("/", 1)[-1] if raw_name else ""
        if not model_id:
            continue
        label = item.get("displayName") or model_id
        out.append(_candidate_from_id(model_id, display_label=label))
    return out


async def _fetch_mistral(api_key: str) -> list[dict[str, Any]]:
    """Mistral exposes the OpenAI-shaped ``/v1/models`` listing. IDs are bare
    (`mistral-large-latest`, `codestral-latest`), which the family matcher's
    mistral rule maps to the ``mistral`` family."""
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(
            "https://api.mistral.ai/v1/models",
            headers={"Authorization": f"Bearer {api_key}"},
        )
        resp.raise_for_status()
        data = resp.json().get("data") or []
    return [
        _candidate_from_id(item["id"], live_voice=declares_live_voice(item))
        for item in data
        if isinstance(item, dict) and item.get("id")
    ]


async def _fetch_cortecs(api_key: str) -> list[dict[str, Any]]:
    """Cortecs exposes the OpenAI-shaped ``/v1/models`` listing; with a key it
    lists what that key's routing settings allow. IDs are bare slugs
    (`glm-5.4`, `gpt-5.4`) that would collide with the labs' own rows, so every
    ID is wrapped with ``cortecs/``: the loader's Cortecs factory strips it
    again, and the family matcher recurses on the bare ID."""
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(
            "https://api.cortecs.ai/v1/models",
            headers={"Authorization": f"Bearer {api_key}"},
        )
        resp.raise_for_status()
        data = resp.json().get("data") or []
    return [
        _candidate_from_id(f"cortecs/{item['id']}", display_label=item["id"])
        for item in data
        if isinstance(item, dict) and item.get("id")
    ]


_FETCHERS = {
    "openai": _fetch_openai,
    "groq": _fetch_groq,
    "openrouter": _fetch_openrouter,
    "google": _fetch_google,
    "mistral": _fetch_mistral,
    "cortecs": _fetch_cortecs,
}


async def discover_models(provider: str, api_key: str) -> list[dict[str, Any]]:
    """Fetch the provider's model listing, return the cockpit-ready candidates.

    Returns an empty list for providers we can't enumerate (anthropic,
    vision) so the caller can stage an empty cache without special-casing.
    Errors are caught and logged — discovery failures must not break the
    key-save path. Admin can retry via ``rediscover``.
    """
    fetcher = _FETCHERS.get(provider)
    if fetcher is None:
        return []
    try:
        return await fetcher(api_key)
    except Exception as exc:
        logger.warning(
            "discovery: %s listing failed: %s", provider, exc, exc_info=False
        )
        return []


#: What ElevenLabs' list leaves out: it says of a model only whether it speaks.
_ELEVENLABS_RECOGNITION = (
    {"model_id": "scribe_v3", "name": "ElevenLabs Scribe v3"},
    {"model_id": "scribe_v2", "name": "ElevenLabs Scribe v2"},
)


def _elevenlabs_candidate(
    entry: Mapping[str, Any], rows: Mapping[str, Mapping[str, Any]]
) -> ModelCandidate | None:
    """One listed model; ``None`` for what SRW has no use for: voice changers,
    and a recognition that wants an open line (the voice gateway sends
    stretches of speech)."""
    model_id = entry.get("model_id")
    if not isinstance(model_id, str) or not model_id:
        return None
    if model_id.startswith("scribe_"):
        if model_id.endswith(("_live", "_realtime")):
            return None
        capability = "whisper"
        # Dictation speaks only OpenAI's format.
        params = {"provider": ELEVENLABS, ROW_KEY: {ONLY: True}}
    elif entry.get("can_do_text_to_speech") is True:
        capability = "tts"
        # Without a voice of its own, read-aloud with this model says nothing.
        params = {"provider": ELEVENLABS, "voice": ELEVENLABS_DEFAULT_VOICE}
    else:
        return None
    on_request = entry.get("requires_alpha_access") is True
    row = rows.get(model_id)
    return ModelCandidate(
        model_id=model_id,
        display_label=str(entry.get("name") or model_id),
        family=ELEVENLABS,
        capabilities=(capability,),
        params=params,
        support=SUPPORT_NEEDS_REVIEW if on_request else SUPPORT_SUPPORTED,
        support_reason=(
            "ElevenLabs gives access to this model on request" if on_request else None
        ),
        registered=row is not None,
        registered_catalog_id=str(row.get("id")) if row is not None else None,
    )


async def discover_elevenlabs_models(
    *,
    base_url: str,
    api_key: str | None,
    catalog_rows: Iterable[Mapping[str, Any]],
    tls_pin: TlsPin | None = None,
) -> DiscoveryResult:
    """The models of an ElevenLabs account that speak or recognise speech.

    Address and key are read as a voice reads them
    (``live.voice_models.stage_server``): the address may lack ``/v1``, and an
    endpoint without a key uses the installation's. A failed listing is
    ``ok=False``, never an empty account.
    """
    address = base_url.rstrip("/")
    if not urlsplit(address).path:
        address += "/v1"
    url = address + "/models"
    shown = hide_transport_credentials(url)
    key = (api_key or os.environ.get(ELEVENLABS_KEY_ENV) or "").strip()
    if not key:
        return DiscoveryResult(
            ok=False,
            probe_url=shown,
            error=(
                "This endpoint has no key: set one under Admin → Models → Providers, "
                f"or {ELEVENLABS_KEY_ENV} for the installation."
            ),
        )
    try:
        # No redirects: the key would travel with one.
        async with httpx.AsyncClient(
            timeout=15.0,
            follow_redirects=False,
            **httpx_client_kwargs(tls_pin, asynchronous=True),
        ) as client:
            resp = await client.get(url, headers={"xi-api-key": key})
    except httpx.HTTPError as exc:
        error = f"{type(exc).__name__}: {exc}"
        return DiscoveryResult(ok=False, probe_url=shown, error=error)
    if resp.status_code != 200:
        return DiscoveryResult(
            ok=False,
            probe_url=shown,
            error=_elevenlabs_error_message(resp),
            status=resp.status_code,
        )
    try:
        listed = resp.json()
    except ValueError:
        listed = None
    if not isinstance(listed, list):
        return DiscoveryResult(
            ok=False,
            probe_url=shown,
            error="ElevenLabs did not answer with a list of models.",
            status=resp.status_code,
        )
    rows = {str(row.get("model_id")): row for row in catalog_rows}
    found: dict[str, ModelCandidate] = {}
    for entry in (*listed, *_ELEVENLABS_RECOGNITION):
        candidate = (
            _elevenlabs_candidate(entry, rows) if isinstance(entry, Mapping) else None
        )
        if candidate is not None:
            found.setdefault(candidate.model_id, candidate)
    return DiscoveryResult(
        ok=True,
        probe_url=shown,
        status=resp.status_code,
        candidates=sorted(
            found.values(), key=lambda c: (c.support != SUPPORT_SUPPORTED, c.model_id)
        ),
    )


def is_discovery_cache_fresh(cache_at: datetime | None) -> bool:
    """Return True when the cached discovery payload is still within TTL."""
    if cache_at is None:
        return False
    if cache_at.tzinfo is None:
        cache_at = cache_at.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc) - cache_at < DISCOVERY_CACHE_TTL


def build_cache_payload(
    provider: str, candidates: list[dict[str, Any]]
) -> dict[str, Any]:
    """Wrap candidates with provenance for storage on the key row.

    The cockpit reads this back via ``GET .../keys/{provider}/discovery``;
    the timestamp lets the UI show "Last discovered N hours ago" without
    a separate query.
    """
    return {
        "provider": provider,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "count": len(candidates),
        "candidates": candidates,
    }
