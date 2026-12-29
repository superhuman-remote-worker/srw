"""Model-specific settings for text and picture embeddings."""

from collections.abc import Iterable
from typing import Any

VECTOR_SIZE = 4096
# Each pair gives the prefix for a question and for stored text.
PREFIXES = {
    "none": ("", ""),
    "qwen3": (
        "Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery:",
        "",
    ),
    "gemma": ("task: search result | query: ", "title: none | text: "),
}


def recipe_for_model(model: str) -> str:
    name = model.lower()
    if "qwen3-embedding" in name:
        return "qwen3"
    if "embeddinggemma" in name or "gemini-embedding-2" in name:
        return "gemma"
    return "none"


def min_score_for_model(model: str) -> float | None:
    name = model.lower()
    if "embeddinggemma-2" in name:
        return 0.66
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
        return "The embedding recipe must be none, qwen3 or gemma."
    if facts.get("api", "content") != "content":
        return "The picture request form must be content."
    score = facts.get("min_score")
    if score is not None and (type(score) not in (float, int) or not 0 <= score <= 1):
        return "The lowest picture score must be a number from 0 to 1 or null."
    return None
