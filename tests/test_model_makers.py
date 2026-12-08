"""The maker map behind the legion view's default model colours.

knowledge-base/knowledge/features/legion_view_on_the_new_chat_landing.md
§ Model colour: the catalogue family names the maker, a name fallback covers
``default`` and families outside the map, each maker with a colour of its own
gets its key, and everything else gets a stable pick that is never OpenAI's
grey or Kimi's ink.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from shared.model_makers import (
    COLOR_GREY,
    COLOR_INK,
    COLOR_NONE,
    DEFAULT_COLOR_KEYS,
    FAMILY_MAKER,
    MAKER_COLOR_KEY,
    MAKERS,
    MODEL_COLOR_PATTERN,
    STABLE_PICK_KEYS,
    default_color_key,
    maker_and_default_key,
    maker_of,
    stable_color_key,
)

ROOT = Path(__file__).resolve().parents[1]


def _matrix_families() -> list[str]:
    matrix = yaml.safe_load(
        (ROOT / "config/model_config_matrix.yaml").read_text(encoding="utf-8")
    )
    return [key for key in matrix if isinstance(key, str)]


def test_every_matrix_family_but_default_has_a_maker():
    families = _matrix_families()
    assert "default" in families
    missing = [f for f in families if f != "default" and f not in FAMILY_MAKER]
    assert missing == [], (
        f"model_config_matrix.yaml families without a maker: {missing}. "
        "Add them to shared/model_makers.py::FAMILY_MAKER."
    )
    assert "default" not in FAMILY_MAKER


def test_the_map_names_only_known_makers_and_keys():
    assert set(FAMILY_MAKER.values()) <= set(MAKERS)
    assert set(MAKER_COLOR_KEY) <= set(MAKERS)
    assert set(MAKER_COLOR_KEY.values()) == set(DEFAULT_COLOR_KEYS)
    assert COLOR_NONE not in DEFAULT_COLOR_KEYS


def test_the_keys_and_the_pattern_are_the_api_contract():
    assert DEFAULT_COLOR_KEYS == (
        "copper",
        "lapis",
        "grey",
        "ink",
        "teal",
        "violet",
        "mauve",
        "olive",
    )
    assert COLOR_NONE == "none"
    assert MODEL_COLOR_PATTERN == (
        r"^(#[0-9a-fA-F]{6}|copper|lapis|grey|ink|teal|violet|mauve|olive)$"
    )


@pytest.mark.parametrize(
    ("family", "key"),
    [
        ("claude-opus-5-5", "copper"),
        ("deepseek-v4.1-flash", "lapis"),
        ("gpt-6.2", "grey"),
        ("kimi-k3", "ink"),
        ("gemini-4-hydrogen", "teal"),
        ("qwen3.8-max", "violet"),
        ("minimax-m4", "mauve"),
        ("glm-5.4", "olive"),
    ],
)
def test_a_family_gives_its_makers_key(family, key):
    # The family decides even when the name says nothing.
    assert default_color_key("house-model", family, None) == key


def test_the_maker_is_the_maker_not_the_transport():
    assert maker_of("openrouter/anthropic/claude-sonnet-5", "default") == "anthropic"
    assert default_color_key("openrouter/anthropic/claude-sonnet-5", "default") == (
        "copper"
    )


@pytest.mark.parametrize(
    ("model_id", "maker", "key"),
    [
        ("gpt-4o", "openai", "grey"),
        ("gpt-4.1-mini", "openai", "grey"),
        ("o3-mini", "openai", "grey"),
        ("openrouter/openai/o4-mini", "openai", "grey"),
        ("text-embedding-3-large", "openai", "grey"),
        ("kimi-k2-0905", "moonshot", "ink"),
        ("moonshotai/kimi-k2.5", "moonshot", "ink"),
        ("qwen3-embedding-8b", "qwen", "violet"),
        ("openrouter/qwen/qwen3-embedding-8b", "qwen", "violet"),
        ("qwq-32b", "qwen", "violet"),
        ("ollama/qwen3:8b", "qwen", "violet"),
        ("deepseek-r1-distill-llama-70b", "deepseek", "lapis"),
        ("gemma-3-27b-it", "google", "teal"),
        ("z-ai/glm-4.6", "zai", "olive"),
        ("MiniMax-M2", "minimax", "mauve"),
    ],
)
def test_the_name_fallback_covers_the_default_family(model_id, maker, key):
    assert maker_of(model_id, "default", None) == maker
    assert default_color_key(model_id, "default", None) == key


def test_the_fallback_reads_the_served_name_first():
    assert maker_of("house-chat", "default", "kimi-k2") == "moonshot"
    assert default_color_key("house-chat", "default", "kimi-k2") == "ink"
    assert maker_of("house-chat", None, None) is None


def test_an_unmapped_family_falls_back_to_the_name():
    # Families code writes outside the map (e2e, elevenlabs, ...).
    assert maker_of("claude-haiku-4-5", "e2e") == "anthropic"
    assert maker_of("eleven_multilingual_v2", "elevenlabs") is None


@pytest.mark.parametrize(
    ("model_id", "maker"),
    [
        ("ollama/glm-4.6", "zai"),
        ("OLLAMA/glm-5.3", "zai"),
        ("ollama/grok-4", "xai"),
        ("ollama/mistral-small3.2", "mistral"),
        ("ollama/some-house-model", None),
        ("ollama/llama3.3", "meta"),
        ("ollama/llama3.3:70b", "meta"),
        ("llama-3.3-70b", "meta"),
        ("meta-llama/Llama-4-Scout", "meta"),
    ],
)
def test_the_ollama_transport_is_not_meta(model_id, maker):
    # "ollama" holds "llama": the Meta pattern must not read the transport.
    assert maker_of(model_id, "default") == maker


@pytest.mark.parametrize(
    ("model_id", "maker"),
    [
        ("ollama/grok-4", "xai"),
        ("ollama/gemma3:27b", "google"),
        ("ollama/gpt-oss:20b", "openai"),
        ("ollama/mistral-small3.2", "mistral"),
        ("ollama/some-house-model", None),
        ("ollama/llama3.3", "meta"),
        ("llama-3.3-70b", "meta"),
    ],
)
def test_the_family_family_of_gives_an_ollama_id_is_not_meta(model_id, maker):
    # family_of reads "llama" inside "ollama": rows whose family came from
    # it (a seed without servedModelId, the endpoint probe, discovery) must
    # still get the maker the name says, not Meta.
    from shared.runtime.core.model_registry import family_of

    assert maker_of(model_id, family_of(model_id)) == maker


def test_a_llama_family_trusts_a_llama_in_the_served_name():
    assert maker_of("ollama/house", "llama", served_model_id="llama3.3:70b") == "meta"
    assert maker_of("ollama/house", "llama", served_model_id="ollama/qwen3") == "qwen"


def test_a_bare_o_digit_or_the_codex_prefix_is_not_openai():
    assert maker_of("neo1-chat", "default") is None
    assert maker_of("codex/gemini-3.8-flash", "default") == "google"


def test_the_stable_pick_is_pinned():
    # sha256 of the id, first 8 hex digits, modulo the six chromatic keys.
    assert stable_color_key("muse-spark-1.3") == "lapis"
    assert stable_color_key("grok-4.7") == "olive"


def test_the_stable_pick_is_never_grey_or_ink():
    assert STABLE_PICK_KEYS == ("copper", "lapis", "teal", "violet", "mauve", "olive")
    picks = {stable_color_key(f"model-{n}") for n in range(500)}
    assert picks == set(STABLE_PICK_KEYS)
    assert COLOR_GREY not in picks and COLOR_INK not in picks


def test_makers_without_a_colour_take_the_stable_pick():
    for model_id, family, maker in (
        ("muse-spark-1.3", "muse-spark-1.3", "meta"),
        ("grok-4.7", "grok-4.7", "xai"),
        ("mistral-large-latest", "mistral", "mistral"),
        ("llama-3.3-70b", "default", "meta"),
    ):
        assert maker_of(model_id, family) == maker
        assert default_color_key(model_id, family) == stable_color_key(model_id)


def test_an_unknown_model_takes_the_stable_pick_by_its_id():
    assert maker_of("house-model-7", "default") is None
    assert default_color_key("house-model-7", "default") == stable_color_key(
        "house-model-7"
    )


def test_a_catalogue_miss_takes_its_makers_colour_from_its_name():
    # A deleted or renamed model has no family left, but its name still names
    # its maker (owner, 2026-12-08): on k3d a deleted gemma drew in MiniMax's
    # mauve, the stable pick of its id, beside a live MiniMax model.
    assert stable_color_key("gemma-4-moe") == "mauve"
    assert default_color_key("gemma-4-moe", None, None, known=False) == "teal"
    assert stable_color_key("claude-opus-4") == "mauve"
    assert default_color_key("claude-opus-4", None, None, known=False) == "copper"
    assert default_color_key("ollama/gemma3:27b", None, None, known=False) == "teal"
    # The stored family, if a caller passes one, is not trusted: only the name.
    assert default_color_key("gpt-4o", "deepseek", None, known=False) == COLOR_GREY


def test_a_catalogue_miss_without_a_maker_colour_takes_the_stable_pick():
    for model_id in ("house-model-7", "grok-4.7", "ollama/some-house-model"):
        assert default_color_key(model_id, None, None, known=False) == (
            stable_color_key(model_id)
        )


def test_a_catalogue_miss_names_no_maker():
    assert maker_and_default_key("gemma-4-moe", None, known=False) == (None, "teal")


@pytest.mark.parametrize("model_id", [None, ""])
def test_no_model_is_none(model_id):
    assert default_color_key(model_id, None, None) == COLOR_NONE
    assert default_color_key(model_id, None, None, known=False) == COLOR_NONE


def test_one_answer_gives_the_maker_and_its_key_for_known_missing_and_none():
    # The legion's models map needs both halves; a catalogue miss names no
    # maker however its id reads (its colour still follows the name), and no
    # model has neither.
    assert maker_and_default_key("claude-opus-5-5", "claude-opus-5-5") == (
        "anthropic",
        "copper",
    )
    assert maker_and_default_key("gpt-4.1-mini", "default") == ("openai", "grey")
    assert maker_and_default_key("muse-spark-1.3", "muse-spark-1.3") == (
        "meta",
        stable_color_key("muse-spark-1.3"),
    )
    assert maker_and_default_key("house-model-7", "default") == (
        None,
        stable_color_key("house-model-7"),
    )
    assert maker_and_default_key("claude-opus-4", None, known=False) == (
        None,
        "copper",
    )
    assert maker_and_default_key(None, None) == (None, COLOR_NONE)
    for model_id, family in (("claude-opus-5-5", "claude-opus-5-5"), ("x", None)):
        for known in (True, False):
            assert maker_and_default_key(model_id, family, known=known)[1] == (
                default_color_key(model_id, family, known=known)
            )
