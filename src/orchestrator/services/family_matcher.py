"""Family auto-detection from model IDs.

The family taxonomy is the closed set of top-level keys in
``config/model_config_matrix.yaml`` (minus ``default``). A family appears
there iff we ship custom prompts, instructions, or settings for it.

This module pre-fills the family dropdown on the *Admin → Models* form and
the discovery confirmation dialog so the admin doesn't have to memorize the
mapping. The matcher is intentionally a small ordered regex list: families
are a closed set defined by the matrix YAML, so adding a new family
requires both a YAML edit (to surface custom prompts/settings) and a rule
here. Regex covers >95% of real model IDs deterministically; the dropdown
handles the rest with admin override.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import NamedTuple


class FamilyDetection(NamedTuple):
    """Outcome of :func:`detect_family`.

    ``source`` distinguishes a regex hit (``"matched"``) from the
    fallback to ``default`` (``"fallback"``); the API surface uses this so
    the cockpit can flag "we guessed, please confirm" vs. "we know."
    """

    family: str
    source: str  # "matched" | "fallback"


_FAMILY_RULES: list[tuple[re.Pattern, str | Callable[[re.Match], FamilyDetection]]] = [
    # OpenRouter prefix: strip and recurse on the trailing segment.
    # Handles `openrouter/anthropic/claude-opus-4-7` → claude-opus,
    # `openrouter/openai/text-embedding-3-large` → openai-embedding, etc.
    (
        re.compile(r"^openrouter/(.+)$"),
        lambda m: detect_family(m.group(1)),
    ),
    # Cortecs serves bare ids behind its routing prefix (`cortecs/glm-5.4`).
    (re.compile(r"^cortecs/(.+)$"), lambda m: detect_family(m.group(1))),
    # The codex/ transport prefix does not make a model a Codex variant.
    (re.compile(r"^codex/(.+)$", re.IGNORECASE), lambda m: detect_family(m.group(1))),
    # Anthropic. claude-opus-5-5 must beat claude-opus-5, which must beat the
    # generic claude-opus rule: only Opus 5.x accepts the full effort ladder,
    # and 5.5 moved the default effort, so each has its own matrix family
    # (family_of() in shared/runtime/core/model_registry.py encodes the same
    # precedence). 5.5 matches the hyphen and OpenRouter's dotted form; the
    # digit guard keeps a dated Opus 5 snapshot on claude-opus-5. Older ids
    # stay on `claude-opus` — "claude-opus-4-5" does not contain "claude-opus-5".
    (re.compile(r"claude-opus-5[.-]5(?!\d)", re.IGNORECASE), "claude-opus-5-5"),
    (re.compile(r"claude-opus-5", re.IGNORECASE), "claude-opus-5"),
    (re.compile(r"claude-opus", re.IGNORECASE), "claude-opus"),
    # Sonnet 5 and 5.5 before generic Sonnet: only 5.x takes the full ladder.
    (re.compile(r"claude-sonnet-5", re.IGNORECASE), "claude-sonnet-5"),
    (re.compile(r"claude-sonnet", re.IGNORECASE), "claude-sonnet"),
    (re.compile(r"claude-haiku", re.IGNORECASE), "claude-haiku"),
    # Fable 5 and 5.1 share one family (identical matrix knobs).
    (re.compile(r"claude-fable", re.IGNORECASE), "claude-fable"),
    # codex variants — must beat both gpt-5 and codex itself, since real
    # codex IDs (e.g. `gpt-5.3-codex`, `gpt-5.3-codex-spark`) contain both
    # the `gpt-5` prefix and the `codex` substring.
    (re.compile(r"codex-spark", re.IGNORECASE), "codex-spark"),
    (re.compile(r"codex", re.IGNORECASE), "codex"),
    (
        re.compile(r"(?:^|/)gpt-6\.1-sol(?:$|[-:])", re.IGNORECASE),
        "gpt-6.1-sol",
    ),
    # GPT-6.2 Astra and Sol share one family; family_of() matches the same ids.
    (
        re.compile(r"(?:^|/)gpt-6\.2-(?:astra|sol)(?:$|[-:])", re.IGNORECASE),
        "gpt-6.2",
    ),
    # GPT-6.3 Astra; family_of() matches the same ids.
    (
        re.compile(r"(?:^|/)gpt-6\.3-astra(?:$|[-:])", re.IGNORECASE),
        "gpt-6.3",
    ),
    # GPT-6 (Astra). Sits below the codex rules on purpose: those match any id
    # containing "codex", so a future gpt-6 codex variant keeps landing in the
    # codex family rather than here — family_of() in model_registry.py encodes
    # the same precedence.
    (re.compile(r"gpt-6", re.IGNORECASE), "gpt-6"),
    # GPT-5.6 tiers (Luna/Terra/Sol) — must beat the generic gpt-5 rule below.
    (re.compile(r"gpt-5\.6", re.IGNORECASE), "gpt-5.6"),
    # OpenAI gpt-5 family + o-series reasoning models
    (re.compile(r"gpt-5", re.IGNORECASE), "gpt-5"),
    (re.compile(r"^o[1-9](-|$)", re.IGNORECASE), "o-series"),
    # gpt-4 / gpt-4o use default prompts
    (re.compile(r"^gpt-4o", re.IGNORECASE), "default"),
    (re.compile(r"^gpt-4", re.IGNORECASE), "default"),
    # Google
    (re.compile(r"gemma", re.IGNORECASE), "gemma"),
    # Gemini 4 (Argon, Carbon, Neon, Hydrogen: one family each, named after
    # the model) and 3.8 Flash before the generic gemini rule — mirrors
    # family_of().
    (
        re.compile(
            r"(?:^|/)gemini-4-(argon|carbon|neon|hydrogen)(?![\w.])", re.IGNORECASE
        ),
        lambda m: FamilyDetection(
            family=f"gemini-4-{m.group(1).lower()}", source="matched"
        ),
    ),
    (
        re.compile(
            r"(?:^|/)gemini-3\.8-flash(?![\w.])(?!-(?:lite|image|tts|live))",
            re.IGNORECASE,
        ),
        "gemini-3.8-flash",
    ),
    (re.compile(r"gemini", re.IGNORECASE), "gemini"),
    # Other open-weight families
    (re.compile(r"gpt-oss", re.IGNORECASE), "gpt-oss"),
    # minimax-m4 and minimax-m3 must beat the generic `minimax` rule below —
    # real ids (e.g. `MiniMax-M4`, `minimax/minimax-m3`) contain the `minimax`
    # substring. The M4 guard keeps a later M4.x id off the family; mirrors
    # family_of().
    (re.compile(r"minimax[-_]?m4(?![\w.])", re.IGNORECASE), "minimax-m4"),
    (re.compile(r"minimax[-_]?m3", re.IGNORECASE), "minimax-m3"),
    (re.compile(r"minimax", re.IGNORECASE), "minimax"),
    # V4.1 Flash takes images, so it has its own family; mirrors family_of().
    (
        re.compile(
            r"(?:^|/)deepseek-(?:flash|v4\.1-flash|v4-flash-vision-exp)(?![\w.])",
            re.IGNORECASE,
        ),
        "deepseek-v4.1-flash",
    ),
    (re.compile(r"deepseek", re.IGNORECASE), "deepseek"),
    # Mistral 3 family + specialists (Codestral/Magistral/Ministral/Devstral/
    # Pixtral/Voxtral). Native api.mistral.ai serves bare ids; the openrouter
    # prefix rule above recurses here for `mistralai/...`. Mirrors family_of()
    # in src/core/model_registry.py and the `mistral` model_config_matrix family.
    (
        re.compile(
            r"mistral|codestral|magistral|ministral|devstral|pixtral|voxtral",
            re.IGNORECASE,
        ),
        "mistral",
    ),
    # GLM-5.4 (vision, 5.3's ladder; not glm-5.40), vision-capable Flash
    # before text-only 5.3, then older GLM models.
    (re.compile(r"glm-5\.4(?!\d)", re.IGNORECASE), "glm-5.4"),
    (re.compile(r"glm-5\.3-flash", re.IGNORECASE), "glm-5.3-flash"),
    (re.compile(r"glm-5\.3", re.IGNORECASE), "glm-5.3"),
    (re.compile(r"glm", re.IGNORECASE), "glm"),
    (
        re.compile(r"(?:^|/)muse-spark-1\.3(?:$|[-:])", re.IGNORECASE),
        "muse-spark-1.3",
    ),
    # Kimi K3 before the generic kimi rule; K2.x keeps default prompts.
    (re.compile(r"(?:^|/)kimi-k3(?![\w.])", re.IGNORECASE), "kimi-k3"),
    (re.compile(r"kimi", re.IGNORECASE), "default"),
    # Qwen3.8-27B only; the dot keeps Qwen3 8B (qwen3-8b) off it.
    (re.compile(r"(?:^|/)qwen3\.8-27b(?![\w.])", re.IGNORECASE), "qwen3.8-27b"),
    # Qwen3.8 Max and Max Prime; the open 2.4T-A95B is text-only and stays off.
    (re.compile(r"(?:^|/)qwen3\.8-max(?![\w.])", re.IGNORECASE), "qwen3.8-max"),
    # Grok 4.7 only; older 4.x rows keep default.
    (re.compile(r"(?:^|/)grok-4\.7(?![\w.])", re.IGNORECASE), "grok-4.7"),
    # Embeddings
    (re.compile(r"text-embedding", re.IGNORECASE), "openai-embedding"),
]


def detect_family(model_id: str) -> FamilyDetection:
    """Return the family that matches ``model_id``, with provenance.

    Falls through to ``("default", "fallback")`` when no rule matches.
    """
    if not model_id:
        return FamilyDetection(family="default", source="fallback")
    for pattern, target in _FAMILY_RULES:
        match = pattern.search(model_id)
        if match is None:
            continue
        if callable(target):
            return target(match)
        return FamilyDetection(family=target, source="matched")
    return FamilyDetection(family="default", source="fallback")
