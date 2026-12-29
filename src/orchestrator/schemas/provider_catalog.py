"""Provider key, endpoint and default model request contracts."""

from pydantic import BaseModel, Field, field_validator, model_validator


VALID_API_KEY_PROVIDERS = {
    "openai",
    "anthropic",
    "google",
    "groq",
    "openrouter",
    "mistral",
    "cortecs",
    "codex",
    "vision",
}


class ApiKeySet(BaseModel):
    """Request body for setting an API key for a provider."""

    api_key: str = Field(..., min_length=1, description="The API key value")
    label: str | None = Field(
        None, description="Optional label (e.g. 'team key', 'personal')"
    )


class LlmEndpointCreate(BaseModel):
    """Request body for registering a new LLM endpoint.

    The endpoint must be OpenAI-compatible (vLLM, Ollama, private gateway).
    ``base_url`` should be the full OpenAI path prefix, e.g.
    ``https://my-vllm.example/v1``. ``api_key`` is optional — some local
    servers don't require auth.
    """

    label: str = Field(..., min_length=1, max_length=200)
    base_url: str = Field(..., min_length=1)
    api_key: str | None = None
    allow_insecure: bool = Field(
        False,
        description=(
            "Opt-in for http:// URLs. Default rejects non-HTTPS to guard "
            "against copy-paste accidents."
        ),
    )


class LlmEndpointUpdate(BaseModel):
    """Partial update — only non-None fields are applied.

    ``clear_api_key=True`` nulls the stored key (for endpoints that
    transition from authenticated to anonymous). Ignored when ``api_key``
    is also set.
    """

    label: str | None = None
    base_url: str | None = None
    api_key: str | None = None
    clear_api_key: bool = False
    allow_insecure: bool = False


class EmbeddingChoice(BaseModel):
    text: str = Field(min_length=1)
    pictures: str | None = Field(min_length=1)


class AdminDefaultModelSet(BaseModel):
    """Request body for setting a default LLM model on the system.

    ``model`` is the model ID to resolve via the registry (e.g.
    ``RedHatAI/gemma-4-31B-it-FP8-Dynamic``, ``gpt-4o``). Pass an empty
    string to clear the default. The two live voices may name a stored voice
    instead: ``expert`` is its id.
    """

    model: str | None = Field(
        None, description="Model ID; empty string clears the default"
    )
    expert: str | None = Field(
        None,
        min_length=1,
        description="For live_voice and live_voice_fallback: the id of a voice that "
        "is shared with everybody, instead of model",
    )

    @model_validator(mode="after")
    def _one_of_them(self) -> "AdminDefaultModelSet":
        if (self.model is None) == (self.expert is None):
            raise ValueError("Give either model or expert")
        return self


# Slots admins can pin cluster-wide via Admin → Providers → Defaults. The
# system_settings key pattern is ``llm.default_<kind>_model``. ``tts`` is
# present even without a current consumer in src/services/ — landing the
# plumbing keeps the registry path uniform across audio capabilities.
#
# The ``chat`` slot is the cluster-wide chat default — used by the
# orchestrator dispatcher when a job/session doesn't carry its own model
# override (see resolve_default_for_capability("chat") at the dispatch
# call sites). Surfacing it in the cockpit's Defaults panel lets the
# readiness gate's ``Pin a default for: chat`` requirement actually have
# a UI to fulfill (it was previously phantom — the gate asked but the
# panel didn't render the dropdown).
VALID_DEFAULT_MODEL_KINDS = {
    "chat",
    "browser",
    "citation",
    "embedding",
    "vision",
    "auxiliary",
    "whisper",
    "tts",
    "search",
    "fetch",
    "search_fallback",
    "rerank",
    "live_voice",
    "live_voice_fallback",
    "image_generation",
    "media_embedding",
}


#: The catalog capability a default pin of each kind must name (``citation``
#: and ``browser`` are chat models; the search fallback is a search row and the
#: backup voice a live voice).
DEFAULT_PIN_CAPABILITY_BY_KIND: dict[str, str] = {
    "chat": "chat",
    "auxiliary": "auxiliary",
    "browser": "chat",
    "citation": "chat",
    "embedding": "embedding",
    "vision": "vision",
    "whisper": "whisper",
    "tts": "tts",
    "search": "search",
    "fetch": "fetch",
    "search_fallback": "search",
    "rerank": "rerank",
    "live_voice": "live_voice",
    "live_voice_fallback": "live_voice",
    "image_generation": "image_generation",
    "media_embedding": "media_embedding",
}


# System-scoped API keys only cover shared providers. Codex auth is
# user-bound through the proxy and isn't appropriate for a system key. Same set
# as the ``valid_system_api_key_provider`` CHECK on ``system_api_keys``.
VALID_SYSTEM_API_KEY_PROVIDERS = {
    "openai",
    "anthropic",
    "google",
    "groq",
    "openrouter",
    "mistral",
    "cortecs",
    "vision",
}


class SubscriptionModelImport(BaseModel):
    """Request body for bulk-registering discovered subscription models."""

    model_ids: list[str] | None = Field(
        None,
        description=(
            "Wire IDs to register, exactly as advertised. Omit to register "
            "every supported model ('Add all supported models')."
        ),
    )
    include_needs_review: bool = Field(
        False,
        description=(
            "Also register candidates whose protocol/source could not be "
            "resolved. They are stored flagged for review, on the neutral "
            "Chat Completions protocol."
        ),
    )
    context_window_cap: int | None = Field(
        None,
        gt=0,
        description=(
            "Upper bound for the imported rows' context window. Each row gets "
            "the smaller of this and the model's advertised maximum. Omit to "
            "store the advertised maximum unchanged."
        ),
    )


class LlmEndpointTlsPinSet(BaseModel):
    """Request body for trusting an endpoint's presented certificate.

    ``sha256`` is the fingerprint the admin reviewed, ``AB:CD:...`` (32 byte
    pairs); it is compared, upper-cased, with what the server presents now.
    """

    sha256: str = Field(
        ...,
        pattern=r"^([0-9A-Fa-f]{2}:){31}[0-9A-Fa-f]{2}$",
        min_length=95,
        max_length=95,
    )

    @field_validator("sha256")
    @classmethod
    def _upper(cls, value: str) -> str:
        return value.upper()
