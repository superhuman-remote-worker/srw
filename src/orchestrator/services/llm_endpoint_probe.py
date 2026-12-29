"""Shared probe helper for LLM endpoint connectivity + model discovery.

Both the ``POST /endpoints/{id}/test`` (connectivity check) and the
``POST /endpoints/{id}/discover`` (import flow) endpoints call into the
same probe: ``GET {base_url}/models`` with the endpoint's Bearer token.
The test handler cares only about success/status; the discover handler
additionally parses the ``data`` array and attaches a capability hint
per model so the UI can prefill the per-row capability <select>.

A server with no model list (TEI) answers that probe 404. Endpoint Test
then tries the declared capability. Testing an embedding row always makes
embedding requests to measure its vector length.

Both probes take the endpoint's pinned certificate (``tls_pin``): the client
then trusts exactly that certificate, checked in the handshake before any
request byte. Without a pin they verify as before.

The capability hint is a name-based heuristic, not authoritative — users
are expected to override it at import time when the provider's naming
convention doesn't line up (e.g., ``text-embedding-3-*`` → embedding, but
a homegrown ``my-multimodal-8b`` would be tagged ``chat`` and the user
flips it to ``vision`` before committing).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import partial
from typing import Any

import math
import re
import httpx

from shared.embedding_recipes import (
    PREFIXES,
    VECTOR_SIZE,
    embedding_request,
    picture_content,
    recipe_for_model,
)
from shared.hidden_credentials import hide_transport_credentials
from shared.runtime.core.model_registry import family_of
from shared.runtime.core.transport_resolution import provider_base_url, wire_model_id
from shared.tls_pinning import TlsPin, httpx_client_kwargs


@dataclass
class ProbeResult:
    """Outcome of a model-list or capability request to an LLM endpoint.

    ``models`` is empty on any non-2xx response or on parse failure; callers
    that only care about connectivity (the ``/test`` endpoint) should
    ignore it.
    """

    ok: bool
    status: int | None
    error: str | None
    probe_url: str
    models: list[dict[str, Any]] = field(default_factory=list)
    dimensions: int | None = None


def _is_live_voice_id(name: str) -> bool:
    """A live (full-duplex voice) model by its name: never a chat row, so it
    is classified before the chat fallback."""
    return "gpt-live" in name or "realtime" in name


# Image-generation model ids (text-to-image / image edit). Anchored on
# segment boundaries so a chat model that merely mentions images is not
# swept up; video generators stay out (no SRW workflow for them).
_IMAGE_GENERATION_PATTERNS = (
    re.compile(r"gpt-image"),
    re.compile(r"chatgpt-image"),
    re.compile(r"dall-?e"),
    re.compile(r"(?:^|[-_/])imagen(?:$|[-_.\d])"),
    re.compile(r"nano-banana"),
    re.compile(r"(?:^|[-_/])image(?:$|[-_.])"),
)


def is_image_generation_id(model_id: str) -> bool:
    """A text-to-image model by its id: never a chat or vision row.

    Classified before the multimodal-chat and vision heuristics, so
    ``gemini-3-pro-image`` lands as ``image_generation`` and not as
    chat+auxiliary+vision, and ``dall-e-3`` not as ``vision``.
    """
    name = model_id.lower()
    if re.search(r"(?:^|[-_/])video(?:$|[-_.])", name):
        return False
    return any(p.search(name) for p in _IMAGE_GENERATION_PATTERNS)


def declares_live_voice(item: Any) -> bool:
    """A model listing entry that says it is a live voice model.

    SRW's voice gateway lists each profile with ``"capabilities":
    ["live_voice"]``: a profile's id is the operator's name for it and need
    not contain ``gpt-live`` or ``realtime``. Only this declaration is
    honoured; other servers' capability vocabularies differ from the
    catalog's."""
    capabilities = item.get("capabilities") if isinstance(item, dict) else None
    return isinstance(capabilities, list) and "live_voice" in capabilities


def _capability_hint(model_id: str) -> str:
    """Heuristic: map a model_id to the most likely PRIMARY capability slot.

    Treated as a suggestion — the UI lets the user override per-row before
    import. Pattern checks run in decreasing specificity so ``whisper`` and
    ``embed`` hit before the ``vision``/``vl`` fallbacks.

    Returns the singular primary capability — used by the legacy
    ``capability_hint`` wire field and by callers that want one label.
    The full ``capability_hints`` array (with auxiliary auto-expansion
    and multimodal-vision detection) lives in :func:`_capability_hints`.
    """
    name = model_id.lower()
    if _is_live_voice_id(name):
        return "live_voice"
    if is_image_generation_id(name):
        return "image_generation"
    if "whisper" in name:
        return "whisper"
    if "tts" in name or name.endswith("-speech") or "text-to-speech" in name:
        return "tts"
    if "rerank" in name:
        return "rerank"
    if "embed" in name or name.endswith("-embedding"):
        return "embedding"
    if "vision" in name or "-vl" in name or "multimodal" in name:
        return "vision"
    # Deliberately no 'auxiliary' heuristic — auxiliary is a role, not a
    # naming convention. Users pick which chat models should fill it.
    return "chat"


def _capability_hints(model_id: str) -> list[str]:
    """Heuristic: map a model_id to the most likely ``capabilities[]``.

    Chat-capable IDs auto-expand to ``[chat, auxiliary]`` (chat-capable
    LLMs always serve auxiliary). The result mirrors the discovery
    service's :func:`_capabilities_from_model_id` semantics, intentionally
    minus the multimodal-vision heuristic — endpoint probes return raw
    server inventories with arbitrary IDs, and we don't want to claim
    vision capability without explicit naming evidence.
    """
    primary = _capability_hint(model_id)
    if primary != "chat":
        return [primary]
    return ["chat", "auxiliary"]


def _is_web_page(resp: httpx.Response) -> bool:
    """True when the body is an HTML page rather than an API response.

    An HTML page means the base URL reaches a web UI or a non-LLM service
    (SearXNG answers ``/models`` with its 404 page). Echoing the page as the
    error would bury the one useful fact under markup.
    """
    content_type = resp.headers.get("content-type", "").lower()
    return "html" in content_type or resp.text.lstrip().startswith("<")


def _web_page_error(resp: httpx.Response, probe_url: str) -> str:
    return (
        f"HTTP {resp.status_code}: {probe_url} answered with a web page, "
        "not an OpenAI-compatible model list."
    )


async def probe_endpoint_models(
    base_url: str,
    api_key: str | None,
    *,
    timeout: float = 10.0,
    tls_pin: TlsPin | None = None,
) -> ProbeResult:
    """Probe ``{base_url}/models`` and return the parsed model list.

    Does not raise. Transport errors land in ``ProbeResult.error`` so both
    the test and discover handlers can surface them without wrapping; a
    server that does not present ``tls_pin`` is one of them, and receives
    no request.
    """
    probe_url = base_url.rstrip("/") + "/models"
    shown_url = hide_transport_credentials(probe_url)
    headers: dict[str, str] = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    try:
        async with httpx.AsyncClient(
            timeout=timeout, **httpx_client_kwargs(tls_pin, asynchronous=True)
        ) as client:
            resp = await client.get(probe_url, headers=headers)
    except httpx.HTTPError as e:
        return ProbeResult(
            ok=False,
            status=None,
            error=f"{type(e).__name__}: {e}",
            probe_url=shown_url,
        )

    if not (200 <= resp.status_code < 300):
        return ProbeResult(
            ok=False,
            status=resp.status_code,
            # JSON error bodies (a bad key, an unknown route) are what LLM
            # servers send and stay verbatim.
            error=(
                _web_page_error(resp, shown_url)
                if _is_web_page(resp)
                else (resp.text[:500] if resp.text else None)
            ),
            probe_url=shown_url,
        )

    try:
        payload = resp.json()
    except ValueError as e:
        return ProbeResult(
            ok=False,
            status=resp.status_code,
            error=(
                _web_page_error(resp, shown_url)
                if _is_web_page(resp)
                else f"Response body is not JSON: {e}"
            ),
            probe_url=shown_url,
        )

    raw = payload.get("data") if isinstance(payload, dict) else payload
    if not isinstance(raw, list):
        return ProbeResult(
            ok=True,
            status=resp.status_code,
            error=None,
            probe_url=shown_url,
            models=[],
        )

    models: list[dict[str, Any]] = []
    for item in raw:
        if isinstance(item, str):
            model_id = item
            owned_by = None
            context_window = None
        elif isinstance(item, dict):
            model_id = item.get("id") or item.get("name")
            owned_by = item.get("owned_by") or item.get("owner")
            # vLLM reports max_model_len; some Ollama/llama.cpp forks expose
            # context_length. Both name the same thing — the model's max
            # context in tokens. Fall back to None for servers that omit it.
            raw_ctx = item.get("max_model_len") or item.get("context_length")
            try:
                context_window = int(raw_ctx) if raw_ctx is not None else None
            except (TypeError, ValueError):
                context_window = None
            # The pydantic ge=1000 constraint on import would reject tiny
            # values; drop them here so a partial pre-fill still validates.
            if context_window is not None and context_window < 1000:
                context_window = None
        else:
            continue
        if not model_id:
            continue
        # Infer family from the model_id (gemma-4-31b → "gemma", gpt-oss-20b →
        # "gpt-oss"). family_of returns "default" on miss; surface that as
        # None so the runtime settings_matrix fallback kicks in instead of
        # locking the row to the literal "default" family.
        inferred_family = family_of(model_id)
        family = inferred_family if inferred_family != "default" else None
        models.append(
            {
                "id": model_id,
                "owned_by": owned_by,
                "capability_hints": (
                    ["live_voice"]
                    if declares_live_voice(item)
                    else _capability_hints(model_id)
                ),
                "family": family,
                "context_window": context_window,
            }
        )

    return ProbeResult(
        ok=True,
        status=resp.status_code,
        error=None,
        probe_url=shown_url,
        models=models,
    )


# Capabilities served by model servers that may have no model list: Hugging
# Face TEI answers ``POST /embeddings`` or ``POST /rerank`` but 404s
# ``GET /models``. In probe order, for a row that declares both.
_CAPABILITY_PROBE_ORDER = ("embedding", "rerank")


def capability_to_probe(capabilities: Any) -> str | None:
    """The capability a model row is tested by when its server has no model
    list: embedding, else rerank. ``None`` for any other row, so a chat row
    never spends a completion on a Test."""
    declared = capabilities if isinstance(capabilities, (list, tuple)) else ()
    for capability in _CAPABILITY_PROBE_ORDER:
        if capability in declared:
            return capability
    return None


def _capability_probe_request(
    capability: str, model: str, embedding: dict
) -> tuple[str, dict[str, Any], str]:
    """Path, body and required list field of a one-item capability call."""
    if capability == "embedding":
        recipe = embedding.get("recipe") or recipe_for_model(model)
        body = embedding_request(model, "ping", embedding.get("api", "content"), recipe)
        return "/embeddings", body, "data"
    return (
        "/rerank",
        {"model": model, "query": "ping", "documents": ["pong"]},
        "results",
    )


async def probe_endpoint_capability(
    *,
    base_url: str,
    api_key: str | None,
    capability: str,
    model: str,
    embedding: dict | None = None,
    timeout: float = 10.0,
    tls_pin: TlsPin | None = None,
) -> ProbeResult:
    """Make one minimal ``capability`` call against ``{base_url}``.

    ``model`` is the row's upstream name (its served id, else its catalog id);
    a routing prefix the provider rejects is dropped as SRW's embedding and
    rerank clients drop it. Same client settings as the model-list probe
    (timeout, ``tls_pin`` or else default TLS verification, Bearer key only
    when set) and the same host. Does not raise.
    """
    path, body, result_field = _capability_probe_request(
        capability, wire_model_id(model, base_url), embedding or {}
    )
    probe_url = base_url.rstrip("/") + path
    shown_url = hide_transport_credentials(probe_url)
    headers: dict[str, str] = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    try:
        async with httpx.AsyncClient(
            timeout=timeout, **httpx_client_kwargs(tls_pin, asynchronous=True)
        ) as client:
            resp = await client.post(probe_url, headers=headers, json=body)
    except httpx.HTTPError as e:
        return ProbeResult(False, None, f"{type(e).__name__}: {e}", shown_url)

    status = resp.status_code
    if _is_web_page(resp):
        return ProbeResult(
            False,
            status,
            f"HTTP {status}: {shown_url} answered with a web page, not a "
            f"{capability} response.",
            shown_url,
        )
    if not (200 <= status < 300):
        return ProbeResult(False, status, resp.text[:500] or None, shown_url)
    try:
        payload = resp.json()
    except ValueError as e:
        return ProbeResult(False, status, f"Response body is not JSON: {e}", shown_url)
    if not (isinstance(payload, dict) and payload.get(result_field)):
        return ProbeResult(
            False,
            status,
            f"HTTP {status}: {shown_url} answered without a {capability} result.",
            shown_url,
        )
    if capability == "embedding":
        data = payload["data"]
        first = data[0] if isinstance(data, list) and len(data) == 1 else None
        vector = first.get("embedding") if isinstance(first, dict) else None
        if (
            not isinstance(vector, list)
            or not vector
            or not all(type(n) in (float, int) and math.isfinite(n) for n in vector)
        ):
            return ProbeResult(
                False, status, "The model returned no usable embedding.", shown_url
            )
        size = len(vector)
        if size > VECTOR_SIZE:
            return ProbeResult(
                False,
                status,
                f"The model returned {size} numbers. SRW supports at most {VECTOR_SIZE}.",
                shown_url,
                dimensions=size,
            )
        return ProbeResult(True, status, None, shown_url, dimensions=size)
    return ProbeResult(True, status, None, shown_url)


def _picture_test_inputs(prefix: str):
    from io import BytesIO

    from PIL import Image

    for colour in ("red", "blue"):
        buf = BytesIO()
        Image.new("RGB", (64, 64), colour).save(buf, "JPEG")
        yield "pictures", picture_content(buf.getvalue(), "image/jpeg")
    for colour in ("red", "blue"):
        yield "text", f"{prefix}a {colour} square"


async def probe_picture_model(
    *,
    base_url: str,
    api_key: str | None,
    tls_pin: TlsPin | None,
    model: str,
    recipe: str | None,
    record_usage=None,
    api: str = "content",
    timeout: float = 10.0,
) -> ProbeResult:
    """Check that the server reads pictures and embeds questions in the same space."""
    from shared.runtime.services.embedding_service import (
        EmbeddingInvalidVectorError,
        single_vector,
        usable_vector,
    )

    url = base_url.rstrip("/") + "/embeddings"
    shown = hide_transport_credentials(url)
    model = wire_model_id(model, base_url)
    recipe = recipe or recipe_for_model(model)
    prefix = PREFIXES[recipe][0]
    vectors = []
    headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
    async with httpx.AsyncClient(
        timeout=timeout,
        headers=headers,
        **httpx_client_kwargs(tls_pin, asynchronous=True),
    ) as client:
        for what, item in _picture_test_inputs(prefix):
            result = None
            try:
                response = await client.post(
                    url, json=embedding_request(model, item, api, recipe)
                )
                try:
                    result = response.json()
                except ValueError:
                    if response.is_success:
                        return ProbeResult(
                            False,
                            response.status_code,
                            "The server did not return JSON.",
                            shown,
                        )
            except httpx.TimeoutException:
                return ProbeResult(
                    False, None, "The server did not answer in time.", shown
                )
            except httpx.HTTPError as exc:
                return ProbeResult(
                    False, None, f"The server did not answer: {exc}", shown
                )
            finally:
                if record_usage:
                    await record_usage(result, what == "pictures")
            status = response.status_code
            if not response.is_success:
                reason = (
                    f"The server does not accept {what}"
                    if status in (400, 415, 422)
                    else "The server could not complete the test"
                )
                return ProbeResult(
                    False,
                    status,
                    f"{reason}: HTTP {status} {response.text[:300]}",
                    shown,
                )
            try:
                vector = single_vector(result)
            except EmbeddingInvalidVectorError as exc:
                return ProbeResult(False, status, str(exc), shown)
            size = len(vector)
            if size > VECTOR_SIZE:
                return ProbeResult(
                    False,
                    status,
                    f"The model returned {size} numbers. SRW supports at most {VECTOR_SIZE}.",
                    shown,
                    dimensions=size,
                )
            if vectors and len(vectors[0]) != size:
                return ProbeResult(
                    False,
                    status,
                    "The model returned vectors of different lengths for the four examples.",
                    shown,
                )
            if not usable_vector(vector):
                return ProbeResult(
                    False,
                    status,
                    "The model returned only zeros. It did not read the example."
                    if not any(vector)
                    else "The model returned a vector that cannot be searched in half precision.",
                    shown,
                )
            norm = math.hypot(*vector)
            vectors.append([n / norm for n in vector])

    red, blue, red_text, blue_text = vectors

    def cosine(a, b):
        return sum(x * y for x, y in zip(a, b, strict=True))

    if cosine(red, blue) >= 0.999:
        return ProbeResult(
            False,
            status,
            "This model answers with the same vector for different pictures, so it does not read them.",
            shown,
        )
    if cosine(red_text, red) <= cosine(red_text, blue) or cosine(
        blue_text, blue
    ) <= cosine(blue_text, red):
        return ProbeResult(
            False,
            status,
            "The model could not match the words to the red and blue pictures.",
            shown,
        )
    return ProbeResult(True, status, None, shown, dimensions=size)


async def measure_embedding_row(
    store: Any,
    row: dict[str, Any],
    *,
    endpoint: dict[str, Any] | None = None,
    usage_ledger=None,
    pictures: bool | None = None,
) -> ProbeResult:
    """Only a successful test can replace the stored length."""
    from orchestrator.services import endpoint_tls

    pin = None
    if row["provider_kind"] == "endpoint":
        if endpoint is None:
            endpoint = await store.get_system_llm_endpoint(row["provider_ref"])
        if not endpoint:
            return ProbeResult(False, None, "The embedding endpoint is missing.", "")
        base_url = endpoint["base_url"]
        key = endpoint.get("api_key")
        pin = endpoint_tls.probe_pin(endpoint)
        if pin == endpoint_tls.UNUSABLE_PIN:
            return ProbeResult(
                False, None, "The endpoint's pinned certificate is unreadable.", ""
            )
    else:
        provider = row["provider_ref"]
        base_url = provider_base_url(provider)
        key = await store.get_system_api_key(provider)
        if not base_url or not key:
            return ProbeResult(
                False, None, f"No embedding URL or key for '{provider}'.", ""
            )

    model = row.get("served_model_id") or row["model_id"]
    facts = (row.get("params_json") or {}).get("embedding", {})
    if pictures is None:  # Catalog Test covers the whole row.
        pictures = "media_embedding" in row.get("capabilities", [])
    if pictures:
        from orchestrator.services.usage_ledger import record_picture_usage

        result = await probe_picture_model(
            record_usage=partial(record_picture_usage, usage_ledger, row["model_id"])
            if usage_ledger
            else None,
            base_url=base_url,
            api_key=key,
            tls_pin=pin,
            model=model,
            recipe=facts.get("recipe"),
            api=facts.get("api", "content"),
        )
    else:
        result = await probe_endpoint_capability(
            base_url=base_url,
            api_key=key,
            tls_pin=pin,
            capability="embedding",
            model=model,
            embedding=facts,
        )
    # A length that is too long is kept as a refusal of the model.
    if result.dimensions is not None and (result.ok or result.dimensions > VECTOR_SIZE):
        await store.set_embedding_dimensions(row, result.dimensions, endpoint=endpoint)
    return result


async def embedding_pin_problem(
    store: Any, row: dict[str, Any], *, kind: str = "embedding", usage_ledger=None
) -> str | None:
    """Allow a temporary outage. Refuse an incompatible model."""
    pictures = kind == "media_embedding"
    result = await measure_embedding_row(
        store, row, pictures=pictures, usage_ledger=usage_ledger
    )
    if not result.ok and pictures:
        if result.status in (400, 415, 422) or (
            result.status and 200 <= result.status < 300
        ):
            return result.error
    if result.dimensions is not None and result.dimensions > VECTOR_SIZE:
        return result.error
    return None


# Health routes of the services the chart can deploy (the chart's own probes
# use them), with the operation path their base URL may already end in.
_SERVICE_HEALTH_ROUTES = {
    "searxng": ("/healthz", "/search"),
    "crawl4ai": ("/health", "/crawl"),
}


async def probe_service_health(
    *, label: str, base_url: str, adapter: str, timeout: float = 10.0
) -> ProbeResult:
    """Test a service that is no model server by its health route.

    Hosted services (Tavily, ElevenLabs) have no free call that proves the
    key, so the result says that Test does not cover them. Does not raise.
    """
    route = _SERVICE_HEALTH_ROUTES.get(adapter.lower())
    if route is None:
        return ProbeResult(
            False,
            None,
            f"{label} is served by the {adapter} adapter; Test only checks model "
            "servers and the bundled search and fetch services.",
            base_url,
        )
    path, operation = route
    probe_url = base_url.rstrip("/").removesuffix(operation) + path
    shown_url = hide_transport_credentials(probe_url)
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            resp = await client.get(probe_url)
    except httpx.HTTPError as e:
        return ProbeResult(False, None, f"{type(e).__name__}: {e}", shown_url)
    status = resp.status_code
    if _is_web_page(resp):
        return ProbeResult(
            False,
            status,
            f"HTTP {status}: {shown_url} answered with a web page, not a health "
            "status.",
            shown_url,
        )
    if not (200 <= status < 300):
        return ProbeResult(False, status, resp.text[:500] or None, shown_url)
    return ProbeResult(True, status, None, shown_url)
