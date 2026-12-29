"""Embedding Service for generating text embeddings.

Used by RecallStore (Memory Light) for dense vector search.
Follows the same singleton pattern as VisionHelper.

Provider-based configuration via environment variables:
- EMBEDDING_PROVIDER: Provider to use ("local" or "openrouter", default: "local")
- EMBEDDING_MODEL: Model name (default: qwen3-embedding-8b)

Provider-specific env vars:
- local:       EMBEDDING_BASE_URL, EMBEDDING_API_KEY (falls back to OPENAI_API_KEY)
- openrouter:  OPENROUTER_API_KEY

A dispatched run carries the selected embedding model's endpoint and key as
EMBEDDING_BASE_URL and EMBEDDING_API_KEY with EMBEDDING_PROVIDER=local, also for
a model served by OpenRouter; "openrouter" is for an environment without one.
"""

import asyncio
import hashlib
import json
import logging
import os
from contextlib import suppress
from typing import List, Mapping, Optional
from urllib.parse import urlsplit

import openai
from openai import AsyncOpenAI

from shared.embedding_recipes import (
    PREFIXES,
    VECTOR_SIZE,
    embedding_request,
    min_score_for_model,
    picture_content,
    recipe_for_model,
)
from shared.tls_pinning import TlsPin, pinned_sdk_http_client

logger = logging.getLogger(__name__)

# Module-level singleton
_embedding_service: Optional["EmbeddingService"] = None
_kb_embedding_service: Optional["EmbeddingService"] = None
_kb_embedding_profile: Optional[
    tuple[
        str,
        str,
        Optional[str],
        Optional[str],
        str,
        int,
        Optional[str],
        Optional[str],
        Optional[str],
    ]
] = None
KB_EMBEDDING_ENV_KEYS = (
    "KB_EMBEDDING_PROVIDER",
    "KB_EMBEDDING_MODEL",
    "KB_EMBEDDING_SERVED_MODEL",
    "KB_EMBEDDING_BASE_URL",
    "KB_EMBEDDING_API_KEY",
    "KB_EMBEDDING_DIMENSIONS",
    "KB_EMBEDDING_RECIPE",
    "KB_EMBEDDING_PROFILE_ID",
    "KB_EMBEDDING_TLS_PINNED_CERT",
)


def _normalize_embedding_base_url(base_url: Optional[str]) -> str:
    """Canonical, credential-free endpoint identity used for vector stamps.

    Base URLs are configuration rather than user-facing links, but still avoid
    carrying URL userinfo, query strings, or fragments into the identity: those
    fields can contain credentials. Equivalent spellings (host casing, default
    ports, and a trailing slash) intentionally converge on one value.
    """
    if not base_url:
        return ""
    try:
        parsed = urlsplit(str(base_url).strip())
        if not parsed.scheme or not parsed.hostname:
            return "invalid-endpoint"
        scheme = parsed.scheme.lower()
        host = parsed.hostname.rstrip(".").lower()
        if ":" in host:
            host = f"[{host}]"
        port = parsed.port
        if port is not None and not (
            (scheme == "https" and port == 443) or (scheme == "http" and port == 80)
        ):
            host = f"{host}:{port}"
        path = (parsed.path or "").rstrip("/")
        return f"{scheme}://{host}{path}"
    except (TypeError, ValueError):
        return "invalid-endpoint"


def embedding_profile_fingerprint(
    provider: Optional[str],
    base_url: Optional[str],
    catalog_identity: Optional[str] = None,
    api: str = "content",
) -> str:
    """Return a stable, non-secret identity for an embedding transport.

    A model name and dimensions do not uniquely identify vectors: the same
    label can be served by another provider or endpoint after an admin routing
    change. The short digest is safe to persist in ``embedding_version``. API
    keys are deliberately not accepted, so credential rotation does not force
    a corpus rebuild and secret material can never enter the stamp.
    """
    canonical = json.dumps(
        {
            "catalog": str(catalog_identity or "").strip(),
            "endpoint": _normalize_embedding_base_url(base_url),
            "provider": str(provider or "local").strip().lower(),
            # Keep existing content profiles byte-for-byte unchanged.
            **({"api": api} if api != "content" else {}),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return f"pf-{hashlib.sha256(canonical.encode('utf-8')).hexdigest()[:16]}"


class EmbeddingDimensionError(RuntimeError):
    """Provider returned vectors that don't match the model dimension.

    A different length can mean the server switched models. Latch the
    failure so the next call cannot silently mix incompatible vectors.
    """


class EmbeddingInvalidVectorError(RuntimeError):
    """The provider returned an invalid batch or non-finite values (NaN/Inf).

    pgvector rejects non-finite values at INSERT, and the generic per-caller swallow used
    to collapse them into the same "skipping" state as an oversized batch —
    preventing targeted recovery. Typed so callers can count/report them
    separately (knowledge-base/knowledge/issues/
    embedding_batch_overflow_skips_citation_source_embeddings.md, fix 4).
    """


def usable_vector(vector: list[float]) -> bool:
    """Cosine distance needs a nonzero vector after rounding to binary16."""
    # Halfway to the smallest subnormal (2**-24) rounds to even, i.e. zero.
    return all(-65504 <= n <= 65504 for n in vector) and any(
        abs(n) > 2**-25 for n in vector
    )


def single_vector(response: object) -> list[float]:
    """Each picture or conversation must return exactly one vector."""
    import math

    data = response.get("data") if isinstance(response, dict) else None
    if not isinstance(data, list) or len(data) != 1 or not isinstance(data[0], dict):
        raise EmbeddingInvalidVectorError("The server must return exactly one vector.")
    vector = data[0].get("embedding")
    if (
        not isinstance(vector, list)
        or not vector
        or not all(type(n) in (float, int) and math.isfinite(n) for n in vector)
    ):
        raise EmbeddingInvalidVectorError(
            "The server returned an empty vector or invalid numbers."
        )
    return vector


class _QueryClient(openai.DefaultAsyncHttpxClient):
    """Meter each attempt while leaving retries and response handling to the SDK."""

    async def send(self, *args, **kwargs):
        result = None
        try:
            response = await super().send(*args, **kwargs)
            with suppress(ValueError):
                result = response.json()
            return response
        finally:
            await self.record_usage(result, False, None)


class EmbeddingService:
    """Service for generating text embeddings via configurable provider.

    Supports multiple providers (local endpoint, OpenRouter) selected
    via the EMBEDDING_PROVIDER environment variable. Each provider
    resolves its own base URL and API key from the environment.

    Example:
        ```python
        service = get_embedding_service()
        vector = await service.embed("Hello world")
        vectors = await service.embed_batch(["Hello", "World"])
        ```
    """

    OPENAI_API_URL = "https://api.openai.com/v1"
    OPENROUTER_API_URL = "https://openrouter.ai/api/v1"

    def __init__(
        self,
        model: Optional[str] = None,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        provider: Optional[str] = None,
        expected_dimensions: Optional[int] = None,
        profile_identity: Optional[str] = None,
        served_model: Optional[str] = None,
        tls_pin: Optional[TlsPin] = None,
        recipe: Optional[str] = None,
        picture_settings: Mapping | None = None,
        api: str = "content",
    ):
        """Initialize the Embedding Service.

        Configuration comes from the environment by default; any explicit
        kwarg overrides its env counterpart (slice 3 PR3 — the orchestrator's
        KB reindexer constructs an instance from catalog-resolved credentials,
        since the orchestrator pod carries no EMBEDDING_* env post
        models_yaml_removal).

        ``model`` is the catalog id; ``served_model`` is the upstream string
        its catalog row names, when it names one. ``EMBEDDING_SERVED_MODEL``
        is read only together with ``EMBEDDING_MODEL``: a served string
        belongs to the model it was dispatched with.

        ``tls_pin`` is the certificate the endpoint is pinned to. When the URL
        comes from ``EMBEDDING_BASE_URL`` the pin comes from
        ``EMBEDDING_TLS_PINNED_CERT`` (a broken one raises ``ValueError``,
        never an unpinned client); a caller that passes ``base_url`` passes
        ``tls_pin`` with it. A pin with a non-``https://`` URL raises too.
        """
        from shared.runtime.core.transport_resolution import served_model_from_env

        if not base_url and tls_pin is None:
            # The URL comes from the env (or a default): so does the pin.
            tls_pin = TlsPin.from_env("EMBEDDING")
            if (
                tls_pin is not None
                and (provider or os.getenv("EMBEDDING_PROVIDER", "local")).lower()
                == "openrouter"
            ):
                raise ValueError(
                    "EMBEDDING_TLS_PINNED_CERT is set but the openrouter provider "
                    "calls its public endpoint, which has no pin"
                )
        self.tls_pin = tls_pin

        self.provider = (provider or os.getenv("EMBEDDING_PROVIDER", "local")).lower()
        if model is None:
            served_model = served_model or served_model_from_env("EMBEDDING")
            recipe = recipe or os.getenv("EMBEDDING_RECIPE")
        self.catalog_model = model or os.getenv("EMBEDDING_MODEL", "qwen3-embedding-8b")
        self.served_model = served_model or None
        # The request (and the vector stamp) carries the upstream string.
        base_model = self.served_model or self.catalog_model

        # Provider batch ceiling. TEI-compatible backends 422 above 64 inputs;
        # embed_batch splits transparently so no caller ever needs to know.
        # 0/negative disables splitting (a provider without a limit).
        try:
            self.max_batch_size = int(os.getenv("EMBEDDING_MAX_BATCH_SIZE", "64"))
        except ValueError:
            self.max_batch_size = 64

        if self.provider == "openrouter":
            self.api_key = (
                api_key if api_key is not None else os.getenv("OPENROUTER_API_KEY", "")
            )
            self.base_url = base_url or self.OPENROUTER_API_URL
            # OpenRouter uses provider-prefixed model names
            self.model = f"qwen/{base_model}" if "/" not in base_model else base_model
        else:
            # "local" provider (default) — custom endpoint or OpenAI
            self.base_url = base_url or os.getenv(
                "EMBEDDING_BASE_URL", self.OPENAI_API_URL
            )
            if api_key is not None:
                self.api_key = api_key
            else:
                # A key follows its endpoint: OPENAI_API_KEY belongs to OpenAI
                # itself and is never the fallback for another embedding host.
                from shared.runtime.core.transport_resolution import (
                    is_openai_default_endpoint,
                )

                self.api_key = os.getenv("EMBEDDING_API_KEY") or (
                    os.getenv("OPENAI_API_KEY", "")
                    if is_openai_default_endpoint(self.base_url)
                    else ""
                )
            self.model = base_model
        # A provider-key catalog id keeps its routing prefix
        # (``openrouter/qwen/qwen3-embedding-8b``); the provider's own API
        # rejects it, so drop it when the request goes there.
        from shared.runtime.core.transport_resolution import wire_model_id

        self.model = wire_model_id(self.model, self.base_url)

        self.record_usage = None
        self.display_label = self.catalog_model
        if recipe and recipe.startswith("messages:"):
            api, recipe = recipe.split(":", 1)
        settings = picture_settings or {}
        self.api = settings.get("api", api)
        self.recipe = recipe or settings.get("recipe") or recipe_for_model(self.model)
        self._picture_model = picture_settings is not None
        self.min_score = settings.get("min_score", min_score_for_model(self.model))
        self._query_prefix, self._text_prefix = PREFIXES[self.recipe]
        self.expected_dimensions = (
            expected_dimensions
            if expected_dimensions is not None
            else int(os.getenv("EMBEDDING_DIMENSIONS", "4096"))
        )
        self.profile_identity = profile_identity
        self.profile_fingerprint = embedding_profile_fingerprint(
            self.provider,
            self.base_url,
            self.profile_identity,
            self.api,
        )
        #: Set once a dimension mismatch is detected; latches for the
        #: process lifetime (a mismatch is config, not transient).
        self.degraded_reason: Optional[str] = None

        if not self.api_key:
            logger.warning(
                "No API key found for embedding provider '%s'. "
                "Embedding calls will fail.",
                self.provider,
            )

        if (
            self.tls_pin is not None
            and self.provider != "openrouter"
            and not (base_url or os.getenv("EMBEDDING_BASE_URL"))
        ):
            raise ValueError(
                "a pinned certificate needs the https:// endpoint it belongs to, "
                "but no EMBEDDING_BASE_URL is set (the default is public OpenAI)"
            )
        client_kwargs: dict = {}
        http_client = pinned_sdk_http_client(
            openai.DefaultAsyncHttpxClient, self.tls_pin, self.base_url
        )
        if http_client is not None:
            client_kwargs["http_client"] = http_client
        self._client = AsyncOpenAI(
            api_key=self.api_key,
            base_url=self.base_url,
            **client_kwargs,
        )

        logger.info(
            f"EmbeddingService initialized (provider={self.provider}, "
            f"model={self.catalog_model}, served={self.served_model or 'none'}, "
            f"wire={self.model}, base_url={self.base_url})"
        )

    def _padded(self, vector: List[float]) -> List[float]:
        self._check_dimensions(vector)
        if len(vector) < VECTOR_SIZE:
            return vector + [0.0] * (VECTOR_SIZE - len(vector))
        return vector

    def _check_dimensions(self, vector: list[float]) -> None:
        if len(vector) == self.expected_dimensions and 0 < len(vector) <= VECTOR_SIZE:
            return
        self.degraded_reason = (
            f"Provider '{self.provider}' model '{self.model}' returned "
            f"{len(vector)}-dim vectors. Expected {self.expected_dimensions} "
            f"numbers, at most {VECTOR_SIZE}. Test the model in Admin → Models."
        )
        logger.error("EMBEDDING DIMENSION MISMATCH: %s", self.degraded_reason)
        raise EmbeddingDimensionError(self.degraded_reason)

    def _fail_fast_if_degraded(self) -> None:
        if self.degraded_reason:
            raise EmbeddingDimensionError(self.degraded_reason)

    async def embed(self, text: str) -> List[float]:
        """Embed text for storage."""
        return await self._embed_one(self._text_prefix + text)

    async def embed_query(self, text: str) -> List[float]:
        """Embed a question for retrieval."""
        question = self._query_prefix + text
        if self._picture_model:
            return self._padded(await self._picture_request(question, None))
        if self.record_usage and self.api == "content":
            http = pinned_sdk_http_client(_QueryClient, self.tls_pin, self.base_url)
            async with http or _QueryClient() as client:
                client.record_usage = self.record_usage
                sdk = self._client.with_options(http_client=client)
                return await self._embed_one(question, client=sdk)
        return await self._embed_one(question)

    async def embed_picture(
        self, data: bytes, media_type: str, *, project_id: str | None = None
    ) -> list[float]:
        """One request. The worker owns retries and stores the original length."""
        return await self._picture_request(
            picture_content(data, media_type), project_id
        )

    async def _picture_request(self, item, project_id):
        self._fail_fast_if_degraded()
        result = None
        try:
            result = await self._client.with_options(max_retries=0).post(
                "/embeddings",
                body=embedding_request(self.model, item, self.api, self.recipe),
                cast_to=object,
            )
        except openai.APIStatusError as exc:
            # A refusal can still report billable tokens.
            with suppress(ValueError):
                result = exc.response.json()
            raise
        finally:
            if self.record_usage:
                await self.record_usage(result, not isinstance(item, str), project_id)
        vector = single_vector(result)
        if not usable_vector(vector):
            raise EmbeddingInvalidVectorError("This vector cannot be searched.")
        self._check_dimensions(vector)
        return vector

    def same_model(self, other: "EmbeddingService") -> bool:
        """Can the two searches share one embed_query result?"""
        return (
            self.catalog_model,
            self.model,
            self.profile_fingerprint,
            self.expected_dimensions,
            self.recipe,
        ) == (
            other.catalog_model,
            other.model,
            other.profile_fingerprint,
            other.expected_dimensions,
            other.recipe,
        )

    def short_query(self, query: list[float]) -> list[float]:
        """Remove storage padding from this model's embed_query result."""
        return query[: self.expected_dimensions]

    async def _embed_one(self, text: str, *, client=None) -> List[float]:
        if self.api == "messages":
            return self._padded(await self._picture_request(text, None))
        self._fail_fast_if_degraded()
        response = await (client or self._client).embeddings.create(
            input=text,
            model=self.model,
        )
        return self._padded(response.data[0].embedding)

    def _check_finite(self, vector: List[float], position: int) -> None:
        """Reject NaN/Inf vectors before they reach pgvector (typed)."""
        import math

        if all(map(math.isfinite, vector)):
            return
        raise EmbeddingInvalidVectorError(
            f"provider '{self.provider}' model '{self.model}' returned a "
            f"non-finite embedding vector at input position {position}"
        )

    async def _embed_slice(self, texts: List[str]) -> List[List[float]]:
        """One bounded provider request with transient-only retry.

        Retry policy per the house rule (one layer per call path — no caller
        of embed_batch retries): 429/5xx/timeouts get two extra attempts via
        the shared classifier; deterministic 4xx (an oversize 422 can no
        longer happen, but validation errors still can) raises immediately.
        """
        from openai import BadRequestError, UnprocessableEntityError

        from shared.runtime.core.llm_retry import RetryPolicy, invoke_with_retry

        async def _attempt() -> List[List[float]]:
            response = await self._client.embeddings.create(
                input=[self._text_prefix + text for text in texts],
                model=self.model,
            )
            data = sorted(response.data, key=lambda x: x.index)
            if len(data) != len(texts) or any(
                item.index != i for i, item in enumerate(data)
            ):
                raise EmbeddingInvalidVectorError(
                    f"Expected one vector per input for {len(texts)} texts. "
                    f"The model returned {len(data)} vectors with missing or invalid indexes."
                )
            return [item.embedding for item in data]

        return await invoke_with_retry(
            _attempt,
            policy=RetryPolicy(
                max_attempts=3,
                base_delay=1.0,
                max_delay=15.0,
                # Deterministic validation failures (the 422 oversize class,
                # malformed input) re-fail identically — retrying them is pure
                # backend load. The shared classifier defaults unknown 4xx to
                # "transient", so pin them here per the never_retry doctrine.
                never_retry=(
                    UnprocessableEntityError,
                    BadRequestError,
                    EmbeddingInvalidVectorError,
                ),
            ),
            description=f"embedding batch ({len(texts)} inputs, {self.model})",
        )

    async def embed_batch(self, texts: List[str]) -> List[List[float]]:
        """Generate embeddings for multiple texts, splitting at the provider cap.

        THE batching seam (knowledge-base/knowledge/issues/
        embedding_batch_overflow_skips_citation_source_embeddings.md): inputs
        are split into consecutive slices of at most ``max_batch_size`` so a
        whole-source chunk list (observed up to 1,458 chunks) can never hit a
        TEI backend as one oversized request. Slices run sequentially and
        results concatenate in input order — index ``i`` of the return value
        is always the embedding of ``texts[i]``.

        Args:
            texts: List of texts to embed

        Returns:
            List of embedding vectors (same order as input)

        Raises:
            EmbeddingDimensionError: provider dimensionality doesn't match
                the model (latched — subsequent calls fail without I/O).
            EmbeddingInvalidVectorError: missing, duplicate or non-finite vectors.
        """
        self._fail_fast_if_degraded()
        if not texts:
            return []

        cap = self.max_batch_size if self.max_batch_size > 0 else len(texts)
        vectors: List[List[float]] = []
        if self.api == "messages":
            # Several user turns in one conversation still give only one vector.
            cap = min(cap, 4)
            for start in range(0, len(texts), cap):
                batch = await asyncio.gather(
                    *(self.embed(t) for t in texts[start : start + cap]),
                    return_exceptions=True,
                )
                for result in batch:
                    if isinstance(result, BaseException):
                        raise result
                    vectors.append(result)
            return vectors
        for start in range(0, len(texts), cap):
            vectors.extend(await self._embed_slice(texts[start : start + cap]))

        for position, vector in enumerate(vectors):
            vectors[position] = self._padded(vector)
            self._check_finite(vector, position)
        return vectors

    async def verify_dimensions(self, timeout: float = 20.0) -> Optional[bool]:
        """Probe the endpoint's dimensionality (B4 startup guard).

        Returns:
            True if the dimensionality matches, False on mismatch (degraded
            state is latched and the ERROR logged by the check itself), or
            None if the probe was inconclusive (endpoint unreachable /
            timeout) — connectivity issues are transient and must NOT latch.
        """
        try:
            await asyncio.wait_for(self.embed("dimension probe"), timeout=timeout)
            return True
        except EmbeddingDimensionError:
            return False
        except Exception as e:
            logger.warning(
                "Embedding dimension probe inconclusive (%s: %s) — endpoint "
                "unreachable? Dimensions will be checked on first real use.",
                type(e).__name__,
                e,
            )
            return None

    def health_snapshot(self) -> dict:
        """Status-endpoint view of the embedding path (see B4)."""
        return {
            "provider": self.provider,
            "model": self.model,
            "base_url": self.base_url,
            "expected_dimensions": self.expected_dimensions,
            "profile_fingerprint": self.profile_fingerprint,
            "degraded": self.degraded_reason is not None,
            "degraded_reason": self.degraded_reason,
        }


def validate_dispatched_profile(
    prefix: str, env: Optional[Mapping[str, str]] = None
) -> None:
    """Prevent a broken dispatch from using SDK defaults or another slot's key.

    The dispatcher gives even a keyless endpoint an explicit sentinel. Only
    the OpenRouter provider knows its public URL without a dispatched one.
    """
    if env is None:
        env = os.environ
    if env.get(f"SRW_{prefix}_AVAILABLE") != "1":
        return
    fields = ["MODEL", "API_KEY"]
    if (env.get(f"{prefix}_PROVIDER") or "").lower() != "openrouter":
        fields.append("BASE_URL")
    elif prefix == "EMBEDDING" and (url := env.get("EMBEDDING_BASE_URL")):
        # The legacy openrouter provider ignores the env URL and calls the
        # public endpoint. A key paired with another host must stay there.
        from shared.runtime.core.transport_resolution import same_endpoint

        if not same_endpoint(url, EmbeddingService.OPENROUTER_API_URL):
            raise ValueError(
                "EMBEDDING_BASE_URL does not match the OpenRouter provider"
            )
    for field in fields:
        key = f"{prefix}_{field}"
        if not (env.get(key) or "").strip():
            raise ValueError(f"Configured embedding profile is missing {key}")


def get_embedding_service() -> EmbeddingService:
    """Get or create the singleton EmbeddingService instance.

    Returns:
        EmbeddingService singleton
    """
    global _embedding_service
    available = os.getenv("SRW_EMBEDDING_AVAILABLE")
    if available == "0":
        raise RuntimeError("Embedding model is not configured for this workload")
    if _embedding_service is None:
        if available == "1":
            validate_dispatched_profile("EMBEDDING")
            _embedding_service = EmbeddingService(
                api_key=os.environ["EMBEDDING_API_KEY"]
            )
        else:
            _embedding_service = EmbeddingService()
    return _embedding_service


def get_kb_embedding_service() -> Optional[EmbeddingService]:
    """Return the embedding service used for all knowledge-base vectors.

    External OKF repositories are indexed centrally by the orchestrator.  A
    worker's regular ``EMBEDDING_*`` profile may be a per-user preference used
    by memory, so querying the central index with that profile can produce an
    incompatible vector (or an ``embedding_version`` that filters every row
    out).  Dispatch therefore supplies the orchestrator-owned profile under
    ``KB_EMBEDDING_*`` and this function keeps it on a separate singleton.

    A deliberately absent system model returns None for text-only search.
    Older/local deployments that do not yet dispatch a dedicated profile keep
    the historical behaviour by falling back to ``get_embedding_service()``.
    A *partial* dedicated profile does not fall back: once a KB model is
    declared, using a different user model would silently return wrong results,
    so the declared profile is constructed and any missing credential fails at
    the embedding call in the normal, visible way.
    """
    global _kb_embedding_profile, _kb_embedding_service
    if os.getenv("SRW_KB_EMBEDDING_AVAILABLE") == "0":
        return None
    validate_dispatched_profile("KB_EMBEDDING")

    model = os.getenv("KB_EMBEDDING_MODEL")
    if not model:
        return get_embedding_service()

    from shared.runtime.core.transport_resolution import served_model_from_env

    provider = os.getenv("KB_EMBEDDING_PROVIDER", "local").lower()
    served_model = served_model_from_env("KB_EMBEDDING")
    base_url = os.getenv("KB_EMBEDDING_BASE_URL")
    api_key = os.getenv("KB_EMBEDDING_API_KEY", "")
    dimensions = int(os.getenv("KB_EMBEDDING_DIMENSIONS", "4096"))
    recipe = os.getenv("KB_EMBEDDING_RECIPE")
    profile_identity = os.getenv("KB_EMBEDDING_PROFILE_ID")
    # With no KB base URL the service falls back to EMBEDDING_BASE_URL and its
    # own pin; a KB pin only travels with a KB URL.
    tls_pin = TlsPin.from_env("KB_EMBEDDING")
    if tls_pin is not None and not base_url:
        raise ValueError(
            "KB_EMBEDDING_TLS_PINNED_CERT is set but KB_EMBEDDING_BASE_URL is not"
        )
    profile = (
        provider,
        model,
        served_model,
        base_url,
        api_key,
        dimensions,
        recipe,
        profile_identity,
        tls_pin.sha256 if tls_pin else None,
    )

    # Compare the effective profile on every access. Worker pods can process a
    # later dispatch after an administrator changes the system embedding pin;
    # persistent pods also receive refreshed in-flight credentials on attach.
    if _kb_embedding_service is None or _kb_embedding_profile != profile:
        _kb_embedding_service = EmbeddingService(
            model=model,
            served_model=served_model,
            base_url=base_url,
            api_key=api_key,
            provider=provider,
            expected_dimensions=dimensions,
            recipe=recipe,
            profile_identity=profile_identity,
            tls_pin=tls_pin,
        )
        _kb_embedding_profile = profile
    return _kb_embedding_service


def apply_kb_embedding_env(env_keys: Optional[Mapping]) -> None:
    """Replace the process KB profile with one authoritative dispatch snapshot.

    Agent processes can be reused. Clear every known field first so switching
    from an endpoint-backed profile to a provider-backed profile (which omits a
    base URL), or to no knowledge scope at all, cannot retain a previous
    endpoint or credential.
    """
    global _kb_embedding_profile, _kb_embedding_service

    for key in KB_EMBEDDING_ENV_KEYS:
        os.environ.pop(key, None)
    if env_keys:
        for key in KB_EMBEDDING_ENV_KEYS:
            value = env_keys.get(key)
            if value is not None:
                os.environ[key] = str(value)
    _kb_embedding_service = None
    _kb_embedding_profile = None


def peek_embedding_service() -> Optional[EmbeddingService]:
    """Return the singleton if it already exists, without constructing it.

    For status surfacing: a status poll must not be the thing that
    instantiates (and logs) the service on agents that never use memory.
    """
    return _embedding_service
