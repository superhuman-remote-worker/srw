"""Model-specific text sent to the embedding endpoint."""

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


def embedding_row_problem(facts: Any, capabilities: Iterable[str] | None) -> str | None:
    if "embedding" not in (capabilities or ()):
        return "Only a model with the embedding capability can have embedding settings."
    if not isinstance(facts, dict):
        return "The embedding settings must be an object."
    for name in facts:
        if name not in ("dimensions", "recipe"):
            return f"Unknown embedding setting '{name}'. Use dimensions or recipe."
    dimensions = facts.get("dimensions", VECTOR_SIZE)
    if type(dimensions) is not int or not 1 <= dimensions <= VECTOR_SIZE:
        return "Embedding dimensions must be a whole number from 1 to 4096."
    recipe = facts.get("recipe", "none")
    if not isinstance(recipe, str) or recipe not in PREFIXES:
        return "The embedding recipe must be none, qwen3 or gemma."
    return None
