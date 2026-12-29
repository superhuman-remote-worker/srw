"""A page's talk that GPT-Live cannot hold begins on a line of the voice gateway;
browser_live_talk.md §4.11 "When a voice fails".

A line has the key and the address of one engine. So a backup voice that runs in
the voice gateway cannot speak on a line at OpenAI, and there the talk begins on
another line instead: the same request, the same job, another connector. It is
decided before there is a job (``start.py``), because a job's connectors are part
of what it freezes. A phone call stays on the line it rang on.

Which line: the first that takes the backup voice, of those the automation's owner
may use in its project, their own first, then by name. Its settings count for the talk (the
longest time, the end after silence), and it needs no automation of its own.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

from orchestrator.services.live.exchange import line_engine
from orchestrator.services.live.gateway import VoiceGatewayClient
from orchestrator.services.live.instructions import is_gpt_live
from orchestrator.services.live.line_voices import (
    BACKUP,
    backup_voice,
    default_setting,
    open_voice,
)
from orchestrator.services.live.pods import pod_endpoint
from orchestrator.services.live.saved_voice import live_jobs_project
from orchestrator.services.live.voices import NamedVoice, VoiceRefused
from shared.connectors.builtin import GPT_LIVE_SIP_SPEC
from shared.runtime.core.model_access import model_allowed


@dataclass(frozen=True)
class OtherLine:
    connector: dict[str, Any]
    #: Its gateway's address and key.
    engine: dict[str, Any] = field(repr=False)
    #: The backup voice, as it speaks there.
    backup: NamedVoice


async def backup_needs_a_gateway(db: Any) -> bool:
    """Whether the installation has a backup voice that runs in a voice gateway. A
    GPT-Live one helps on the line itself, and a broken one nowhere."""
    setting = await default_setting(db, BACKUP)
    if not setting:
        return False
    try:
        backup = await open_voice(db, setting)
    except VoiceRefused:
        return False
    return not is_gpt_live(backup.voice.engine.get("model"))


async def other_line(
    db: Any, automation: Mapping[str, Any], *, gateway: VoiceGatewayClient
) -> tuple[OtherLine | None, str | None]:
    """The line this automation's talk begins on when GPT-Live cannot hold it, and
    otherwise why the first that was looked at cannot take it; ``None`` for both
    when no backup needs one, or the automation may use no line of the gateway."""
    if not await backup_needs_a_gateway(db):
        return None, None
    from orchestrator.services.model_grants import resolve_model_grants

    owner_id = str(automation["owner_id"])
    owner = await db.get_user(owner_id) or {}
    project_id = live_jobs_project(owner, automation.get("project_id"))
    project_ids = [project_id] if project_id else []
    grants = await resolve_model_grants(db, user_id=owner_id, project_ids=project_ids)
    found = [
        (row, model)
        # An admin's talk does not go over somebody else's own line either.
        for row in await db.list_eligible_datasources(owner_id, project_ids)
        if row["type"] == GPT_LIVE_SIP_SPEC.legacy_type
        and (model := str((row.get("config") or {}).get("model") or ""))
        and not is_gpt_live(model)
        and model_allowed(model, grants)
    ]
    found.sort(
        key=lambda each: (
            str(each[0].get("created_by")) != owner_id,
            str(each[0]["name"]),
            str(each[0]["id"]),
        )
    )
    first_problem = None
    # By the line's model: lines with the same one stand at the same gateway.
    voices: dict[str, tuple[NamedVoice | None, str | None]] = {}
    for row, model in found:
        if model not in voices:
            voices[model] = await backup_voice(
                db, line_model=model, grants=grants, gateway=gateway, from_page=True
            )
        backup, problem = voices[model]
        engine = None
        if backup is not None:
            if await pod_endpoint(db, str(row["id"])) is None:
                problem = "its connector pod is not ready"
            else:
                engine, problem = await line_engine(db, model)
        if backup is not None and engine is not None:
            return OtherLine(connector=row, engine=engine, backup=backup), None
        first_problem = first_problem or (
            f"it would need the line {row['name']!r}, and there: {problem}"
        )
    return None, first_problem


def on_line(automation: Mapping[str, Any], connector_id: str) -> dict[str, Any]:
    """The automation as if it were on this line: its job gets the connector under
    the same name."""
    shape = dict(automation.get("job_shape") or {})
    execution = dict(shape.get("execution") or {})
    connectors = dict(execution.get("connectors") or {})
    connectors[shape.get("primary_connector")] = {"ref": {"uid": connector_id}}
    execution["connectors"] = connectors
    return {**automation, "job_shape": {**shape, "execution": execution}}


__all__ = ["OtherLine", "backup_needs_a_gateway", "on_line", "other_line"]
