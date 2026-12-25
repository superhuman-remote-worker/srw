"""What uses a voice, or a model of one, before it is deleted or switched off.

A voice is named by a live automation (``job_shape.voice``, by its id), by
the roster of an expert (``$ref``) and by the installation's two default voices. A
model is named by the ``engine`` of a voice, of an expert's live entry, or of a voice
written out in an automation.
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
SELECT e.id, e.name, e.display_name, e.owner_id, r.document
  FROM srw_resources r JOIN experts e ON e.id = r.linked_id
 WHERE r.kind = 'Expert' AND r.deleted_at IS NULL
   AND position(lower($1) IN lower(r.document::text)) > 0
 ORDER BY e.display_name, e.id
"""
_AUTOMATIONS_WITH = """
SELECT id, name, owner_id, project_id, job_shape->'voice' AS voice
  FROM automations
 WHERE job_shape ? 'voice'
   AND position(lower($1) IN lower((job_shape->'voice')::text)) > 0
 ORDER BY name, id
"""


async def _experts_with(db: Any, text: str) -> list[dict[str, Any]]:
    # Escaped as it stands in the document's own text.
    wanted = json.dumps(text, ensure_ascii=False)[1:-1]
    return [
        project_expert_resource(
            {key: row[key] for key in ("id", "name", "display_name", "owner_id")},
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


async def _users_of(db: Any, voice_id: str) -> tuple[list[Any], list[Any]]:
    """The rows of the automations and of the experts that name this voice."""
    automations = [
        row
        for row in await db.fetch(_AUTOMATIONS_WITH, voice_id)
        if _object(row["voice"]) == voice_id
    ]
    experts = [
        row for row in await _experts_with(db, voice_id) if voice_id in _refs(row)
    ]
    return automations, experts


async def _told(
    db: Any, voice_id: str, automations: list[Any], experts: list[Any]
) -> list[dict[str, str]]:
    defaults = [
        {"type": "default", "id": kind, "label": label}
        for kind, label in ((PRIMARY, "Live voice"), (BACKUP, "Backup voice"))
        if (await default_setting(db, kind)).get("expert") == voice_id
    ]
    return (
        [_use("automation", row, row["name"]) for row in automations]
        + [_use("expert", row, row["display_name"]) for row in experts]
        + defaults
    )


async def uses_of_voice(db: Any, expert_id: str) -> list[dict[str, str]]:
    """The live automations that name this voice, the experts whose roster
    refers to it, and the system defaults it is. Empty for an expert that is no
    voice."""
    if not is_voice_expert(await db.get_expert_by_id(str(expert_id))):
        return []
    return await _told(db, str(expert_id), *await _users_of(db, str(expert_id)))


async def uses_by_others(db: Any, voice: Mapping[str, Any]) -> list[dict[str, str]]:
    """What could not speak with this voice any more once only its owner sees it.
    An automation in a project the voice is linked to keeps it. A job is no part of
    this: its voice is in its own frozen configuration."""
    voice_id, owner = str(voice["id"]), str(voice["owner_id"])
    linked = {
        str(row["project_id"])
        for row in await db.fetch(
            "SELECT project_id FROM project_experts WHERE expert_id = $1::uuid",
            voice_id,
        )
    }
    automations, experts = await _users_of(db, voice_id)
    return await _told(
        db,
        voice_id,
        [
            row
            for row in automations
            if str(row["owner_id"]) != owner and str(row["project_id"]) not in linked
        ],
        [row for row in experts if str(row["owner_id"]) != owner],
    )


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


__all__ = ["uses_by_others", "uses_of_voice", "uses_of_voice_model"]
