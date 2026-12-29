"""The voice a live job names: who may use it, and whether it can run on the line.

A voice is a stored expert with ``driver: live``, named by its id or its name,
or the same definition inline. It is looked up with the rights of the user the
job runs as. Its model must be on, a live voice model, open to that user and
standing where the line stands. Every refusal names the voice.

A request and a save are refused. A voice that broke later, when nobody is
there to read a refusal, leaves a failed job instead (``admission.py``).

Design: knowledge-base/knowledge/features/browser_live_talk.md §4.11 "How a job
names its voice", "Which voice fits which line".
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Mapping
from uuid import UUID

from fastapi import HTTPException

from orchestrator.services.config_overrides import deep_merge_dicts
from orchestrator.services.live.instructions import (
    MAX_INSTRUCTION_CHARS,
    LiveVoice,
    catalog_voice,
    characters_too_long,
    is_gpt_live,
    spoken_name,
)
from orchestrator.services.live.voice_models import (
    OwnVoice,
    VoiceRefused,
    own_voice,
    usable_model,
)
from shared.runtime.core.srw_manifest_config import SRW_HARNESS_ADAPTER
from shared.runtime.live.live_block import (
    IS_A_VOICE,
    PRIMARY_KEY,
    LiveBlockError,
    Voice,
    find_live_entry,
    has_stages,
    is_live,
    live_entries,
    validate_voice_expert,
    validate_voice_test,
)

#: What a message calls a voice that has no name of its own.
INLINE_VOICE = "The voice of this job"
EXPERTS_VOICE = "The voice of this job's expert"


@dataclass(frozen=True)
class NamedVoice:
    """A voice that was found and may be used by the job's user."""

    voice: Voice
    #: How a message names it: ``The voice 'front-desk'``.
    label: str
    expert_id: str | None = None
    #: ``{uid, revision}`` of a stored voice, recorded with the job like the
    #: experts its roster refers to.
    dependency: dict[str, Any] | None = None
    #: The voice name its model's catalog row offers (``params.voice``).
    default_voice: str | None = None
    #: What a person calls a stored voice; an inline one has no such name.
    name: str | None = None
    #: One of the installation's two voices: nobody chose it for this job.
    default: bool = False

    def speaks_in(self, agent: Any) -> bool:
        """Whether the job with this resolved configuration has it. The
        installation's primary voice gives way to one the expert has."""
        if not self.voice.primary:
            return True
        found = find_live_entry(agent)
        live = found[1].get("live") if found is not None else None
        return isinstance(live, Mapping) and bool(live.get(PRIMARY_KEY))


def called(name: str) -> str:
    return f"The voice {name!r}"


def _object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return dict(value) if isinstance(value, Mapping) else {}


def known_as(row: Mapping[str, Any]) -> str:
    """What a person calls a stored expert. Its ``name`` may be made by SRW: the
    page's and a manifest's have an id in it."""
    return _known_as(row) or "without a name"


def _known_as(row: Mapping[str, Any]) -> str | None:
    metadata = (row.get("manifest") or {}).get("metadata") or {}
    name = row.get("display_name") or metadata.get("name") or row.get("name")
    return str(name) if name else None


def missing_voice(name: str | None) -> VoiceRefused:
    """One answer for a voice that is gone and one the user may not see.
    ``None``: it was chosen by its id, which tells a person nothing."""
    which = called(name) if name else "The chosen voice"
    return VoiceRefused(
        f"{which} does not exist or is not shared with the user this job runs as"
    )


def voice_config(row: Mapping[str, Any]) -> dict[str, Any]:
    """A stored or inline expert's own settings, its private layers included."""
    config = _object(row.get("config"))
    for layer in row.get("harness_config_layers") or []:
        config = deep_merge_dicts(config, _object(layer))
    return config


def is_voice_expert(row: Mapping[str, Any] | None) -> bool:
    """Whether this expert is a voice and nothing else (``driver: live``)."""
    if not row or row.get("harness_adapter", SRW_HARNESS_ADAPTER) != (
        SRW_HARNESS_ADAPTER
    ):
        return False
    return is_live(voice_config(row))


def refuse_voice_as_expert(row: Mapping[str, Any] | None) -> None:
    """422 where a job, a chat, a project or a default names a voice as its
    expert: it would run as a worker with every tool, silently."""
    if is_voice_expert(row):
        raise HTTPException(422, f"{known_as(row)}: {IS_A_VOICE}")


def refuse_unusable_voice(
    config: Any, prompts: Any = None, *, layers: Any = ()
) -> Voice | None:
    """422 when an expert that is saved is a voice, or holds one, that cannot be
    used as it is written: the one check of REST, manifests and inline experts.
    Stored experts are not asked again when they run."""
    config = voice_config({"config": config, "harness_config_layers": layers})
    try:
        voice = validate_voice_expert(config, _object(prompts))
        validate_voice_test(config)
    except LiveBlockError as exc:
        raise HTTPException(422, str(exc)) from None
    texts = [("live.prompt", {"prompt": voice.prompt})] if voice is not None else []
    # Of a live entry only one that says how it speaks: the facts of the others
    # are cut to the room there is, as before.
    texts += [
        (
            f"subagents.roster.{name}.live (persona, facts and prompt)",
            {
                key: live[key]
                for key in ("persona", "facts", "prompt")
                if isinstance(live.get(key), str)
            },
        )
        for name, live in live_entries(config)
        if live.get("prompt")
    ]
    for at, parts in texts:
        over = characters_too_long(**parts)
        if over:
            raise HTTPException(
                422,
                f"{at}: {over} characters too long. All texts of a voice share "
                f"{MAX_INSTRUCTION_CHARS} characters with SRW's own rules.",
            )
    return voice


@dataclass(frozen=True)
class VoiceBlock:
    """A ``live`` block with an ``engine``, as an expert has it."""

    #: What a message calls it.
    label: str
    #: Where it stands in the expert.
    at: str
    live: Mapping[str, Any]


def voice_blocks(config: Any, *, name: str, layers: Any = ()) -> list[VoiceBlock]:
    """The voice an expert is and each its live entries bring. ``name`` is the
    expert's."""
    config = voice_config({"config": config, "harness_config_layers": layers})
    blocks = [(called(name), "live", config.get("live") if is_live(config) else None)]
    for entry, live in live_entries(config):
        at = f"subagents.roster.{entry}"
        blocks.append((f"The voice of {name!r} ({at})", f"{at}.live", live))
    return [
        VoiceBlock(label, at, live)
        for label, at, live in blocks
        if isinstance(live, Mapping) and isinstance(live.get("engine"), Mapping)
    ]


async def refuse_missing_voice_models(
    db: Any,
    blocks: list[VoiceBlock],
    *,
    grants: Mapping[str, Any] | None = None,
) -> None:
    """422 for a voice that is saved with a model that is unknown, off, no live
    voice model or, with ``grants``, not open to its author, or with a setting
    its model's format does not have. The message starts with the field, as
    those of the other checks do, so that a form can show it there."""
    for block in blocks:
        try:
            await check_engine(
                db,
                block.live["engine"],
                label=block.label,
                line_model=None,
                grants=grants,
                user="you",
            )
        except VoiceRefused as exc:
            told = f"{block.at}.{exc.at}: {exc.reason}" if exc.at else str(exc)
            raise HTTPException(422, told) from None


def named_voice(row: Mapping[str, Any], label: str) -> NamedVoice:
    """The checked voice of an expert row, or :class:`VoiceRefused`."""
    if not is_voice_expert(row):
        raise VoiceRefused(
            f"{label} is an ordinary expert and no voice (a voice is an expert "
            "with driver: live)"
        )
    try:
        voice = validate_voice_expert(voice_config(row), _object(row.get("prompts")))
    except LiveBlockError as exc:
        raise VoiceRefused(f"{label} is not complete: {exc}") from None
    assert voice is not None  # is_voice_expert
    dependency = (
        {"uid": row["manifest_uid"], "revision": row["manifest_revision"]}
        if row.get("manifest_uid")
        else None
    )
    return NamedVoice(
        voice=voice,
        label=label,
        expert_id=str(row["id"]) if row.get("id") else None,
        dependency=dependency,
        name=_known_as(row),
    )


async def speaks_as(db: Any, voice: LiveVoice, model: str) -> str:
    """:func:`~orchestrator.services.live.instructions.spoken_name`, with the
    model's label (Admin → Models) where that names a voice by its model id."""
    name = spoken_name(voice, model)
    if name != model or is_gpt_live(model):
        return name
    row = await db.resolve_catalog_model(model, capability="live_voice")
    return str((row or {}).get("display_label") or name)


async def find_voice(
    db: Any,
    selection: Any,
    *,
    user_id: str | None,
    project_ids: list[str],
) -> NamedVoice:
    """The voice a job, an automation or a manifest names: an id, a name, or
    ``{"inline": ExpertSpec}``. A name is looked for among the user's own
    voices, then the project's, then those shared with everybody. A manifest's
    resolver has found it already."""
    if isinstance(selection, NamedVoice):
        return selection
    if not isinstance(selection, str):
        return _inline_voice(db, selection)
    wanted = selection.strip()
    user = await db.get_user(str(user_id)) if user_id else None
    try:
        expert_id = str(UUID(wanted))
    except ValueError:
        expert_id = None
    missing = missing_voice(None if expert_id else wanted)
    if user_id is None:
        raise missing
    if expert_id is not None:
        row = await db.get_expert_visible_by_id(
            expert_id,
            user_id=str(user_id),
            project_ids=project_ids,
            is_admin=bool((user or {}).get("is_admin")),
        )
        if row is None:
            raise missing
        return named_voice(row, called(known_as(row)))
    rows = [
        row
        for row in await db.list_experts_visible(
            user_id=str(user_id), project_ids=project_ids
        )
        if wanted in _names(row)
    ]
    voices = [row for row in rows if is_voice_expert(row)]
    if not voices:
        shipped = await _shipped_voice(db, wanted)
        if shipped is None and not rows:
            raise missing
        # An ordinary expert is refused here, and said to be one.
        return named_voice(shipped or rows[0], called(known_as(shipped or rows[0])))
    for nearest in (
        [row for row in voices if str(row.get("owner_id")) == str(user_id)],
        [row for row in voices if row.get("project_ids")],
        voices,
    ):
        if len(nearest) == 1:
            return named_voice(nearest[0], called(known_as(nearest[0])))
        if nearest:
            break
    raise VoiceRefused(
        f"There are {len(nearest)} voices named {wanted!r}; choose one by its id: "
        + ", ".join(sorted(str(row["id"]) for row in nearest))
    )


def _names(row: Mapping[str, Any]) -> set[Any]:
    """What a stored expert is called: its name, and for one that came in a
    manifest the name written there (its own has the resource's id in it)."""
    metadata = (row.get("manifest") or {}).get("metadata") or {}
    return {row.get("name"), metadata.get("name")}


async def _shipped_voice(db: Any, name: str) -> dict[str, Any] | None:
    """An expert of the shared catalogue; it is known by its name alone."""
    from orchestrator.services.manifest_experts import bundled_expert_for_execution

    try:
        row = await bundled_expert_for_execution(db, name)
    except HTTPException:
        return None
    return {**row, "id": None} if row else None


def _inline_voice(db: Any, selection: Any) -> NamedVoice:
    from orchestrator.schemas.inline_expert import InlineExpertSelection
    from orchestrator.services.inline_expert import admit_inline_expert
    from orchestrator.services.manifest_experts import (
        approved_srw_images,
        trusted_srw_image,
    )

    if not isinstance(selection, InlineExpertSelection):
        selection = InlineExpertSelection.model_validate(selection)
    try:
        row = admit_inline_expert(
            selection.inline,
            role="worker",
            trusted_image=trusted_srw_image(db),
            approved_images=approved_srw_images(db),
        )
    except HTTPException as exc:
        raise VoiceRefused(f"{INLINE_VOICE}: {exc.detail}") from None
    return named_voice(row, INLINE_VOICE)


@dataclass(frozen=True)
class UsableEngine:
    """An engine whose models are there and stand where the line stands."""

    #: The voice its model's catalog row offers, for an engine that names none.
    default_voice: str | None = None
    #: What a voice of three own models is made of; ``None`` for one model.
    own: OwnVoice | None = None


async def check_engine(
    db: Any,
    engine: Mapping[str, Any],
    *,
    label: str,
    line_model: str | None,
    grants: Mapping[str, Any] | None,
    user: str = "the user this job runs as",
    from_page: bool = False,
) -> UsableEngine:
    """The engine's models, or :class:`VoiceRefused` for one a talk on this line
    cannot run on. The key and the network target of a line belong to its own
    model, so the engine must stand where the line stands: another voice of the
    same gateway, a voice of its own there, or GPT-Live on a GPT-Live line. A
    phone call does not use another GPT-Live model than the line's, wherever that
    stands; a talk ``from_page`` does (``instructions.talk_model``)."""
    if has_stages(engine):
        own = await own_voice(db, engine, label=label, grants=grants, user=user)
        if line_model and is_gpt_live(line_model):
            raise VoiceRefused(
                f"This line runs at OpenAI. {label} is made of three models of its "
                "own and needs a line of the voice gateway; on this line only "
                "GPT-Live can speak."
            )
        return UsableEngine(own=own)
    model = str(engine.get("model") or "")
    row = await usable_model(
        db, model, "live_voice", label=label, grants=grants, user=user
    )
    if line_model and line_model != model:
        if is_gpt_live(line_model) != is_gpt_live(model):
            raise VoiceRefused(
                f"This line runs at OpenAI. {label} runs in the voice gateway and needs "
                "a line of the gateway; on this line only GPT-Live can speak."
                if is_gpt_live(line_model)
                else f"This line runs in the voice gateway. {label} is GPT-Live and "
                "needs a line at OpenAI."
            )
        line = await db.resolve_catalog_model(line_model, capability="live_voice")
        used = from_page or not is_gpt_live(model)
        if line is not None and used and _place(line) != _place(row):
            where = (
                "stands at another provider than this line's model, whose key a talk "
                "uses"
                if is_gpt_live(model)
                else "is installed in another voice gateway than this line's"
            )
            raise VoiceRefused(
                f"{label} {where}: its model {model!r} stands at {_called(row)!r}, "
                f"the line's {line_model!r} at {_called(line)!r}"
            )
    return UsableEngine(default_voice=catalog_voice(row))


def _place(row: Mapping[str, Any]) -> tuple[Any, Any]:
    """Which server a catalog row's model stands on."""
    return row.get("provider_kind"), str(
        row.get("endpoint_id") or row.get("provider_ref") or ""
    )


def _called(row: Mapping[str, Any]) -> str:
    """The same for a person; a provider of SRW's own list has no label."""
    return str(row.get("endpoint_label") or row.get("provider_ref") or "")


__all__ = [
    "EXPERTS_VOICE",
    "INLINE_VOICE",
    "NamedVoice",
    "UsableEngine",
    "VoiceBlock",
    "VoiceRefused",
    "called",
    "check_engine",
    "known_as",
    "speaks_as",
    "find_voice",
    "is_voice_expert",
    "missing_voice",
    "named_voice",
    "refuse_missing_voice_models",
    "refuse_unusable_voice",
    "refuse_voice_as_expert",
    "voice_blocks",
    "voice_config",
]
