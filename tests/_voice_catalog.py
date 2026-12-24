"""The rows of ``tests/live_voice/catalog_voices.json`` as a model catalog."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

DATA = Path(__file__).parent / "live_voice"
CATALOG_VOICES = json.loads((DATA / "catalog_voices.json").read_text())
CAPABILITIES = {"stt": "whisper", "llm": "chat", "tts": "tts"}


def catalog_row(stage: str, row: dict[str, Any]) -> dict[str, Any]:
    """One row as ``PostgresDB.resolve_catalog_model`` answers it."""
    row = copy.deepcopy(row)
    endpoint = row.pop("endpoint", None)
    joined = {
        "provider_kind": "system" if endpoint is None else "endpoint",
        "served_model_id": None,
        "display_label": row["model_id"],
        "capabilities": [CAPABILITIES[stage]],
        "family": "default",
        "context_window": None,
        "params_json": None,
        "access": "everyone",
        "enabled": True,
    }
    if endpoint is not None:
        endpoint_id = str(uuid4())
        joined |= {
            "provider_ref": endpoint_id,
            "endpoint_id": endpoint_id,
            "endpoint_label": endpoint.get("label", "House"),
            "endpoint_base_url": endpoint["base_url"],
            "endpoint_transport_kind": endpoint.get("transport_kind"),
            "endpoint_tls_pin_cert": endpoint.get("pin"),
            "endpoint_tls_pin_sha256": None,
            "api_key": endpoint["api_key"],
        }
    return {**joined, **row}


class Catalog:
    """Only what the voice's lookup asks of the store."""

    def __init__(self, rows: dict[str, dict[str, Any]]):
        self.rows = {stage: catalog_row(stage, row) for stage, row in rows.items()}

    async def resolve_catalog_model(self, model: str, *, capability: str = "chat"):
        for row in self.rows.values():
            if (row["model_id"], row["enabled"]) == (model, True) and (
                capability in row["capabilities"]
            ):
                return copy.deepcopy(row)
        return None

    async def catalog_model_states(self, model: str):
        return [
            {"enabled": row["enabled"], "capabilities": row["capabilities"]}
            for row in self.rows.values()
            if row["model_id"] == model
        ]
