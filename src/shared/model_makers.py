"""Which company makes a catalog model, and the colour it gets by default.

The legion view (knowledge-base/knowledge/features/legion_view_on_the_new_chat_landing.md
§ Model colour) fills each unit's dot with its model's colour. The admin can
store one per catalog row (``models.color``); when the row has none, the
model's *maker* decides (owner decision D3): copper Anthropic, lapis DeepSeek,
grey OpenAI, ink Moonshot (Kimi), and so on. "Maker" is the company that
built the model, not the transport: a Claude model served through OpenRouter
is still Anthropic.

The catalogue's ``family`` is a key of ``config/model_config_matrix.yaml``,
finer than a maker (four Claude families) and ``default`` for a model the
matrix does not match, so the maker comes from :data:`FAMILY_MAKER` with a
name fallback over the model's name. Stdlib only: ``shared.*`` may not import
``shared.runtime``, so this module does its own name matching rather than
calling ``family_of``.

The server sends a colour *key*; each client renders it (the Cockpit as
``var(--model-<key>)``, the CLI as a terminal colour). The keys are part of
the API contract: add, never rename.
"""

from __future__ import annotations

import hashlib
import re

# ---------------------------------------------------------------------------
# Colour keys
# ---------------------------------------------------------------------------

COLOR_COPPER = "copper"
COLOR_LAPIS = "lapis"
COLOR_GREY = "grey"
COLOR_INK = "ink"
COLOR_TEAL = "teal"
COLOR_VIOLET = "violet"
COLOR_MAUVE = "mauve"
COLOR_OLIVE = "olive"

#: A unit with no known model (an automation that never ran, a non-SRW
#: harness). Never stored in ``models.color``.
COLOR_NONE = "none"

#: The eight default keys, in the order the admin dialog offers them. A
#: preset chip stores its key in ``models.color``.
DEFAULT_COLOR_KEYS: tuple[str, ...] = (
    COLOR_COPPER,
    COLOR_LAPIS,
    COLOR_GREY,
    COLOR_INK,
    COLOR_TEAL,
    COLOR_VIOLET,
    COLOR_MAUVE,
    COLOR_OLIVE,
)

#: The pool of the stable pick for a model without a known maker colour:
#: every default except grey (OpenAI's) and ink (Kimi's), so an unknown model
#: never looks like one of theirs.
STABLE_PICK_KEYS: tuple[str, ...] = tuple(
    key for key in DEFAULT_COLOR_KEYS if key not in (COLOR_GREY, COLOR_INK)
)

#: What ``models.color`` accepts: the admin's own ``#rrggbb`` (the service
#: stores it lower-case) or one of the eight default keys.
MODEL_COLOR_PATTERN = r"^(#[0-9a-fA-F]{6}|" + "|".join(DEFAULT_COLOR_KEYS) + r")$"

# ---------------------------------------------------------------------------
# Makers
# ---------------------------------------------------------------------------

MAKER_ANTHROPIC = "anthropic"
MAKER_DEEPSEEK = "deepseek"
MAKER_OPENAI = "openai"
MAKER_MOONSHOT = "moonshot"
MAKER_GOOGLE = "google"
MAKER_QWEN = "qwen"
MAKER_MINIMAX = "minimax"
MAKER_ZAI = "zai"
MAKER_META = "meta"
MAKER_MISTRAL = "mistral"
MAKER_XAI = "xai"

#: Every maker code. The clients name them ("Default (Anthropic)", the
#: legend); add a display name there when adding one here.
MAKERS: tuple[str, ...] = (
    MAKER_ANTHROPIC,
    MAKER_DEEPSEEK,
    MAKER_OPENAI,
    MAKER_MOONSHOT,
    MAKER_GOOGLE,
    MAKER_QWEN,
    MAKER_MINIMAX,
    MAKER_ZAI,
    MAKER_META,
    MAKER_MISTRAL,
    MAKER_XAI,
)

#: Catalogue family -> maker. Every matrix family except ``default`` is here
#: (tests/test_model_makers.py fails when a new one arrives without a maker),
#: plus the families code writes outside the matrix: ``gpt-4o``, ``qwen`` and
#: ``llama`` (``family_of``) and ``openai-embedding`` (``detect_family``).
FAMILY_MAKER: dict[str, str] = {
    # Anthropic
    "claude-opus": MAKER_ANTHROPIC,
    "claude-opus-5": MAKER_ANTHROPIC,
    "claude-opus-5-5": MAKER_ANTHROPIC,
    "claude-sonnet": MAKER_ANTHROPIC,
    "claude-sonnet-5": MAKER_ANTHROPIC,
    "claude-haiku": MAKER_ANTHROPIC,
    "claude-fable": MAKER_ANTHROPIC,
    # DeepSeek
    "deepseek": MAKER_DEEPSEEK,
    "deepseek-v4.1-flash": MAKER_DEEPSEEK,
    # OpenAI
    "gpt-5": MAKER_OPENAI,
    "gpt-5.6": MAKER_OPENAI,
    "gpt-6": MAKER_OPENAI,
    "gpt-6.1-sol": MAKER_OPENAI,
    "gpt-6.2": MAKER_OPENAI,
    "gpt-6.3": MAKER_OPENAI,
    "codex": MAKER_OPENAI,
    "codex-spark": MAKER_OPENAI,
    "o-series": MAKER_OPENAI,
    "gpt-oss": MAKER_OPENAI,
    "gpt-4o": MAKER_OPENAI,
    "openai-embedding": MAKER_OPENAI,
    # Moonshot (Kimi); K2.x is ``default`` and reaches it by name.
    "kimi-k3": MAKER_MOONSHOT,
    # Google
    "gemini": MAKER_GOOGLE,
    "gemini-4-argon": MAKER_GOOGLE,
    "gemini-4-carbon": MAKER_GOOGLE,
    "gemini-4-neon": MAKER_GOOGLE,
    "gemini-4-hydrogen": MAKER_GOOGLE,
    "gemini-3.8-flash": MAKER_GOOGLE,
    "gemma": MAKER_GOOGLE,
    # Qwen (Alibaba)
    "qwen3.8-27b": MAKER_QWEN,
    "qwen3.8-max": MAKER_QWEN,
    "qwen": MAKER_QWEN,
    # MiniMax
    "minimax": MAKER_MINIMAX,
    "minimax-m3": MAKER_MINIMAX,
    "minimax-m4": MAKER_MINIMAX,
    # Z.ai (Zhipu)
    "glm": MAKER_ZAI,
    "glm-5.3": MAKER_ZAI,
    "glm-5.3-flash": MAKER_ZAI,
    "glm-5.4": MAKER_ZAI,
    # Meta, Mistral, xAI: a maker, but no colour of their own.
    "muse-spark-1.3": MAKER_META,
    "llama": MAKER_META,
    "mistral": MAKER_MISTRAL,
    "grok-4.7": MAKER_XAI,
}

#: The name fallback for ``default`` and unmapped families, over the model's
#: name (``served_model_id or model_id``), first match wins. The name may
#: carry a routing prefix (``openrouter/anthropic/claude-...``), so the
#: patterns search rather than anchor; only the o-series is anchored to the
#: start of a path segment, as a bare ``o1`` inside another name means
#: nothing, and the ``codex/`` transport prefix is not a Codex model.
#: DeepSeek comes before Qwen and Meta so its distills of their models stay
#: DeepSeek's; Qwen comes before Meta so an ``ollama/qwen...`` name is not
#: read as Llama. The Llama pattern skips the "llama" inside "ollama", so a
#: model Ollama serves (``ollama/glm-...``, ``ollama/grok-...``) keeps its own
#: maker, while ``ollama/llama3.3`` is still Meta's.
_NAME_MAKER: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"claude", re.IGNORECASE), MAKER_ANTHROPIC),
    (
        re.compile(
            r"gpt-|(?:^|/)o[1-9](?:$|[-:])|codex(?!/)|text-embedding", re.IGNORECASE
        ),
        MAKER_OPENAI,
    ),
    (re.compile(r"deepseek", re.IGNORECASE), MAKER_DEEPSEEK),
    (re.compile(r"kimi|moonshot", re.IGNORECASE), MAKER_MOONSHOT),
    (re.compile(r"gemini|gemma", re.IGNORECASE), MAKER_GOOGLE),
    (re.compile(r"minimax", re.IGNORECASE), MAKER_MINIMAX),
    (re.compile(r"qwen|qwq", re.IGNORECASE), MAKER_QWEN),
    (re.compile(r"(?<!o)llama|muse", re.IGNORECASE), MAKER_META),
    (
        re.compile(
            r"mistral|codestral|magistral|ministral|devstral|pixtral|voxtral",
            re.IGNORECASE,
        ),
        MAKER_MISTRAL,
    ),
    (re.compile(r"glm", re.IGNORECASE), MAKER_ZAI),
    (re.compile(r"grok", re.IGNORECASE), MAKER_XAI),
)

#: The default key of each maker that has one. Meta, Mistral and xAI have
#: none (eight colours, eleven makers): their models take the stable pick.
MAKER_COLOR_KEY: dict[str, str] = {
    MAKER_ANTHROPIC: COLOR_COPPER,
    MAKER_DEEPSEEK: COLOR_LAPIS,
    MAKER_OPENAI: COLOR_GREY,
    MAKER_MOONSHOT: COLOR_INK,
    MAKER_GOOGLE: COLOR_TEAL,
    MAKER_QWEN: COLOR_VIOLET,
    MAKER_MINIMAX: COLOR_MAUVE,
    MAKER_ZAI: COLOR_OLIVE,
}


_LLAMA = re.compile(r"(?<!o)llama", re.IGNORECASE)


def _ollama_read_as_llama(
    family: str | None, model_id: str | None, served_model_id: str | None
) -> bool:
    """Whether the family ``llama`` came only from the "llama" in "ollama".

    ``family_of`` gives ``llama`` to any id containing "llama", so a model
    Ollama serves (``ollama/grok-4``, ``ollama/gemma3``) arrives here with
    family ``llama`` when its row's family came from that helper (a seed
    entry without ``servedModelId``, the endpoint probe, discovery). Such a
    family says nothing about the maker: the name decides instead.
    """
    if family != "llama":
        return False
    return not any(_LLAMA.search(name or "") for name in (served_model_id, model_id))


def maker_of(
    model_id: str, family: str | None, served_model_id: str | None = None
) -> str | None:
    """The maker code of a catalog model, or ``None`` when it is not known.

    The family decides when it names a maker; otherwise (``default``, an
    unmapped or missing family) the model's name does: ``served_model_id``
    when set, else ``model_id``.
    """
    maker = FAMILY_MAKER.get(family or "")
    if maker is not None and not _ollama_read_as_llama(
        family, model_id, served_model_id
    ):
        return maker
    name = served_model_id or model_id or ""
    for pattern, name_maker in _NAME_MAKER:
        if pattern.search(name):
            return name_maker
    return None


def stable_color_key(model_id: str) -> str:
    """A chromatic default key picked from ``model_id`` alone.

    The same id always gets the same key, in every process: ``sha256``, not
    Python's salted ``hash()``. Never grey or ink.
    """
    digest = hashlib.sha256(model_id.encode("utf-8")).hexdigest()
    return STABLE_PICK_KEYS[int(digest[:8], 16) % len(STABLE_PICK_KEYS)]


def maker_and_default_key(
    model_id: str | None,
    family: str | None,
    served_model_id: str | None = None,
    *,
    known: bool = True,
) -> tuple[str | None, str]:
    """The maker code and the default key of a model, in one answer.

    * no model (``model_id`` empty or ``None``): no maker, ``none``;
    * a model the catalogue does not know (``known=False``: deleted, or its
      id renamed since the reference was stored): no maker, since the
      catalogue no longer says, and the colour of the maker its stored id
      names (``gemma-4-moe`` is Google's teal), else the stable pick by the
      id. Only the name counts: such a model has no family;
    * otherwise :func:`maker_of`, and the maker's key, or the stable pick by
      ``model_id`` when the maker is unknown or has no colour of its own.
    """
    if not model_id:
        return None, COLOR_NONE
    if not known:
        name_key = MAKER_COLOR_KEY.get(maker_of(model_id, None) or "")
        return None, name_key if name_key is not None else stable_color_key(model_id)
    maker = maker_of(model_id, family, served_model_id)
    key = MAKER_COLOR_KEY.get(maker or "")
    return maker, key if key is not None else stable_color_key(model_id)


def default_color_key(
    model_id: str | None,
    family: str | None,
    served_model_id: str | None = None,
    *,
    known: bool = True,
) -> str:
    """The key that applies when a model has no colour of its own: the key
    half of :func:`maker_and_default_key`."""
    return maker_and_default_key(model_id, family, served_model_id, known=known)[1]
