"""What uses a voice, or a model of one, before it is deleted or switched off.

A voice is named by a live automation (``job_shape.voice``, by its id), by
the roster of an expert (``$ref``) and by the installation's two default voices. A model is named by the ``engine`` of a
voice, of an expert's live entry, or of a voice written out in an automation.
The answers have the shape of ``PostgresDB.expert_delete_blockers``.

Design: knowledge-base/knowledge/features/browser_live_talk.md §4.11 "What a
live expert is in the lists".
"""

from __future__ import annotations

import json
from typing import Any, Mapping

from orchestrator.services.live.line_voices import BACKUP, PRIMARY, default_setting
from orchestrator.services.live.voices import is_voice_expert, voice_blocks
from orchestrator.services.manifest_experts import project_expert_resource
from orchestrator.services.manifest_store import decoded
from shared.runtime.core.subagent_roster import collect_roster_db_refs
from shared.runtime.live.live_block import engine_models

#: The experts whose definition has a text in it; read closer afterwards.
_EXPERTS_WITH = """
SELECT e.id, e.name, e.display_name, r.document
  FROM srw_resources r JOIN experts e ON e.id = r.linked_id
 WHERE r.kind = 'Expert' AND r.deleted_at IS NULL
   AND position(lower($1) IN lower(r.document::text)) > 0
 ORDER BY e.display_name, e.id
"""
_AUTOMATIONS_WITH = """
SELECT id, name, job_shape->'voice' AS voice FROM automations
 WHERE job_shape ? 'voice'
   AND position(lower($1) IN lower((job_shape->'voice')::text)) > 0
 ORDER BY name, id
"""


async def _experts_with(db: Any, text: str) -> list[dict[str, Any]]:
    # Escaped as it stands in the document's own text.
    wanted = json.dumps(text, ensure_ascii=False)[1:-1]
    return [
        project_expert_resource(
            {key: row[key] for key in ("id", "name", "display_name")},
            {
                "id": row["id"],
                "revision": None,
                "resource_version": None,
                **decoded({"document": row["document"]}),
            },
        )
        for row in await db.fetch(_EXPERTS_WITH, wanted)
    ]


def _use(kind: str, row: Mapping[str, Any], label: str) -> dict[str, str]:
    return {"type": kind, "id": str(row["id"]), "label": str(label)}


async def uses_of_voice(db: Any, expert_id: str) -> list[dict[str, str]]:
    """The live automations that name this voice, the experts whose roster
    refers to it, and the system defaults it is. Empty for an expert that is no voice."""
    if not is_voice_expert(await db.get_expert_by_id(str(expert_id))):
        return []
    wanted = str(expert_id)
    automations = [
        _use("automation", row, row["name"])
        for row in await db.fetch(_AUTOMATIONS_WITH, wanted)
        if _object(row["voice"]) == wanted
    ]
    experts = [
        _use("expert", row, row["display_name"])
        for row in await _experts_with(db, wanted)
        if wanted in _refs(row)
    ]
    defaults = [
        {"type": "default", "id": kind, "label": label}
        for kind, label in ((PRIMARY, "Live voice"), (BACKUP, "Backup voice"))
        if (await default_setting(db, kind)).get("expert") == wanted
    ]
    return automations + experts + defaults


async def uses_of_voice_model(db: Any, model_id: str) -> list[dict[str, str]]:
    """The voices, experts and automations whose voice speaks with this model."""
    found = [
        _use(
            "voice" if is_voice_expert(row) else "expert",
            row,
            row["display_name"],
        )
        for row in await _experts_with(db, model_id)
        if _speaks_with(row["config"], row.get("harness_config_layers"), model_id)
    ]
    for row in await db.fetch(
        _AUTOMATIONS_WITH, json.dumps(model_id, ensure_ascii=False)[1:-1]
    ):
        voice = _object(row["voice"])
        runtime = (voice.get("inline") or {}).get("runtime") if _is(voice) else None
        private = (runtime or {}).get("config") or {}
        if _speaks_with(private.get("config"), private.get("layers"), model_id):
            found.append(_use("automation", row, row["name"]))
    return found


def _is(value: Any) -> bool:
    return isinstance(value, Mapping)


def _object(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


def _refs(row: Mapping[str, Any]) -> set[str]:
    refs: set[str] = set()
    for part in (row.get("config"), *(row.get("harness_config_layers") or ())):
        refs |= {str(ref).lower() for ref in collect_roster_db_refs(part or {})}
    return refs


def _speaks_with(config: Any, layers: Any, model_id: str) -> bool:
    return any(
        model_id in engine_models(block.live)
        for block in voice_blocks(config, name="", layers=layers or ())
    )


__all__ = ["uses_of_voice", "uses_of_voice_model"]
