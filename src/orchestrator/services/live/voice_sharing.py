"""A voice for everybody; browser_live_talk.md §4.11 "What a live expert is in the lists".

``is_global`` on an expert's create and update, as skills have it: an admin shares,
the owner can always take their own back. While it is shared only an admin changes
it, because everybody's jobs speak with it.

Only a voice is shared this way. An ordinary expert that is global has a wider
reach (it stands in every chat's and job's list and in other experts' rosters), so
it stays with a manifest in the shared catalog.
"""

from __future__ import annotations

from typing import Any, Mapping

from fastapi import HTTPException

from orchestrator.services.live.voice_uses import uses_by_others
from orchestrator.services.live.voices import is_voice_expert

_ONLY_A_VOICE = (
    "Only a voice can be published globally here. Apply an ordinary expert to the "
    "shared catalog with a manifest (scope: {kind: Catalog, name: shared})."
)
_ONLY_AN_ADMIN = "Only an admin may publish a voice globally"
_ADMINS_TO_CHANGE = "Only an admin may edit a global voice; un-publish it first"
_IN_THE_CATALOG = (
    "This voice stands in the shared catalog, so it is everybody's. Delete it there "
    "with its manifest, or make a copy of your own."
)
_OTHERS_SPEAK_WITH_IT = (
    "Voice is in use by others or as a system default and cannot be un-published; "
    "repoint or remove these first"
)


async def refuse_sharing(
    db: Any,
    existing: Mapping[str, Any] | None,
    *,
    wanted: bool | None,
    stays_voice: bool,
    user: Mapping[str, Any],
) -> None:
    """Refuse a save whose sharing does not work. ``existing`` is the expert before
    it (``None``: a new one), ``wanted`` its ``is_global`` (``None``: it does not
    say) and ``stays_voice`` whether the expert is a voice afterwards."""
    was = bool((existing or {}).get("is_global"))
    becomes = was if wanted is None else wanted
    was_voice = is_voice_expert(existing)
    if not stays_voice and (becomes if was_voice else becomes != was):
        raise HTTPException(422, _ONLY_A_VOICE)
    if not was_voice and becomes == was:
        return  # an ordinary expert's own rules
    if becomes and not user.get("is_admin"):
        raise HTTPException(403, _ADMINS_TO_CHANGE if was else _ONLY_AN_ADMIN)
    if was and not becomes:
        if _scope_kind(existing) == "Catalog":
            raise HTTPException(409, _IN_THE_CATALOG)
        blockers = await uses_by_others(db, existing)
        if blockers:
            raise HTTPException(
                409, {"message": _OTHERS_SPEAK_WITH_IT, "blockers": blockers}
            )


async def refuse_manifest_of_a_global_voice(
    db: Any, old: Mapping[str, Any] | None, user: Mapping[str, Any]
) -> None:
    """403 when a manifest changes ``old``, a voice that is everybody's, and
    ``user`` is no admin. Its scope is still its owner's account."""
    if user.get("is_admin") or not old or old.get("kind") != "Expert":
        return
    if not old.get("linked_id"):
        return
    row = await db.get_expert_by_id(str(old["linked_id"]))
    if row and row.get("is_global") and is_voice_expert(row):
        raise HTTPException(403, _ADMINS_TO_CHANGE)


def _scope_kind(expert: Mapping[str, Any]) -> str | None:
    metadata = (expert.get("manifest") or {}).get("metadata") or {}
    return (metadata.get("scope") or {}).get("kind")


__all__ = ["refuse_manifest_of_a_global_voice", "refuse_sharing"]
