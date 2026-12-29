"""Model-specific settings for text and picture embeddings."""

import base64
from collections.abc import Iterable
from typing import Any

VECTOR_SIZE = 4096
# Each pair gives the prefix for a question and for stored text.
PREFIXES = {
    "none": ("", ""),
    "qwen3-vl": ("", ""),
    "qwen3": (
        "Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery:",
        "",
    ),
    "gemma": ("task: search result | query: ", "title: none | text: "),
}


def recipe_for_model(model: str) -> str:
    name = model.lower()
    if "qwen3-vl-embedding" in name:
        return "qwen3-vl"
    if "qwen3-embedding" in name:
        return "qwen3"
    if "embeddinggemma" in name or "gemini-embedding-2" in name:
        return "gemma"
    return "none"


def picture_content(data: bytes, media_type: str) -> list[dict]:
    url = f"data:{media_type};base64,{base64.b64encode(data).decode('ascii')}"
    return [{"type": "image_url", "image_url": {"url": url}}]


def embedding_request(
    model: str, item: str | list[dict], api: str, recipe: str
) -> dict:
    """One picture or text, shared by indexing, search and the catalog test."""
    if api == "content":
        return {
            "model": model,
            "input": item if isinstance(item, str) else [{"content": item}],
        }
    parts = [{"type": "text", "text": item}] if isinstance(item, str) else item
    messages: list[dict] = []
    if recipe == "qwen3-vl":
        messages.append({"role": "system", "content": "Represent the user's input."})
    messages.append({"role": "user", "content": parts})
    # Without both flags vLLM can silently pool the wrong token.
    return {
        "model": model,
        "messages": messages,
        "add_generation_prompt": True,
        "add_special_tokens": True,
        "encoding_format": "float",
    }


def min_score_for_model(model: str) -> float | None:
    name = model.lower()
    if "embeddinggemma-2" in name:
        return 0.65
    if "qwen3-vl-embedding-2b" in name:
        return 0.36
    return None


def embedding_row_problem(facts: Any, capabilities: Iterable[str] | None) -> str | None:
    if not {"embedding", "media_embedding"}.intersection(capabilities or ()):
        return "Only a model with the embedding or media_embedding capability can have embedding settings."
    if not isinstance(facts, dict):
        return "The embedding settings must be an object."
    for name in facts:
        if name not in ("dimensions", "recipe", "api", "min_score"):
            return f"Unknown embedding setting '{name}'. Use dimensions, recipe, api or min_score."
    dimensions = facts.get("dimensions", VECTOR_SIZE)
    if type(dimensions) is not int or not 1 <= dimensions <= VECTOR_SIZE:
        return "Embedding dimensions must be a whole number from 1 to 4096."
    recipe = facts.get("recipe", "none")
    if not isinstance(recipe, str) or recipe not in PREFIXES:
        return "The embedding recipe must be none, qwen3, qwen3-vl or gemma."
    if facts.get("api", "content") not in ("content", "messages"):
        return "The embedding request format must be content or messages."
    score = facts.get("min_score")
    if score is not None and (type(score) not in (float, int) or not 0 <= score <= 1):
        return "The lowest picture score must be a number from 0 to 1 or null."
    return None
