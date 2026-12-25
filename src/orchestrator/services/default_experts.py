"""Managed expert seeds and authoritative root-creation default selection.

The YAML bundles are bootstrap material only.  Once inserted, the DB row is the
runtime source of truth and startup never overwrites operator edits.  Both jobs
and sessions call :func:`resolve_root_expert`, which keeps precedence and grant
semantics out of individual HTTP/MCP/automation entry points.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from orchestrator.services.grants_service import resolve_grants_for
from orchestrator.services.live.voices import is_voice_expert
from shared.runtime.core.expert_resolution import (
    validate_expert_persona_placeholders,
    with_role_tag,
)
from shared.runtime.core.loader import canonical_config_name
from shared.runtime.core.srw_manifest_config import read_srw_config
from shared.runtime.live.live_block import IS_A_VOICE

logger = logging.getLogger(__name__)

ExpertType = Literal["worker", "session"]

BASE_CONFIG_NAMES: dict[ExpertType, str] = {
    "worker": "worker_base",
    "session": "session_base",
}

MANAGED_SEEDS: tuple[dict[str, Any], ...] = (
    {
        "managed_key": "application-default-worker-seed",
        "directory": "general-worker",
        "expert_type": "worker",
        # 2: the General Worker gained the shell tools (a v1 row has no
        # `tools` key, so the additive upgrade hands it the bundle's) and
        # the unedited v1 description, which promised "no shell", is replaced.
        # 3 (2026-11-11, office skills): the unedited v1 persona, written for
        # a worker without a shell, is replaced by the outcome-first one that
        # names the workspace's tools and the office skills.
        # 4 (2026-11-29, canvas_native_visuals WP6): look once, fix, look only
        # at what changed, deliver. Either unedited seed-3 persona (seed 3
        # shipped two) is replaced; v1 and v2 rows go straight to it.
        "seed_version": 4,
    },
    {
        "managed_key": "application-default-session-seed",
        "directory": "assistant",
        "expert_type": "session",
        # 2: the assistant gained its roster. 3 repairs only that exact
        # managed v2 roster's shell-enabled implementer; an operator's own
        # roster remains authoritative. Other upgrades remain additive.
        # 4 (2026-11-11, shell_tools granted by default): the assistant gains
        # the shell tools (a row without a `tools` key gets the bundle's), the
        # exact managed v3 roster gets its implementer's shell back, and the
        # unedited v3 description, which listed no shell, is replaced.
        # 5 (2026-12-23): its sessions start on a Container where the user may
        # use one, so the unedited v4 description, which said they start on the
        # lite workspace, is replaced.
        "seed_version": 5,
    },
)


# Exact historical seed content, independent of future bundle edits. Comparing
# the whole subtree preserves even small operator changes to a roster entry.
_ASSISTANT_V2_SUBAGENTS = {
    "default": "explorer",
    "roster": {
        "explorer": {"$ref": "subagents/explorer"},
        "reader": {"$ref": "subagents/reader"},
        "implementer": {"$ref": "subagents/implementer"},
    },
}
_ASSISTANT_V3_SUBAGENTS = {
    "default": "explorer",
    "roster": {
        "explorer": {"$ref": "subagents/explorer"},
        "reader": {"$ref": "subagents/reader"},
        "implementer": {
            "$ref": "subagents/implementer",
            "tools": {"shell": []},
        },
    },
}
# Seed 4 lifts seed 3's pin: the roster is the v2 one again. A v2 row already
# carries it, so it gets no roster repair on its way to 4.
_ASSISTANT_V4_SUBAGENTS = _ASSISTANT_V2_SUBAGENTS
# The managed assistant's description through seed 3, exactly as seeded
# (stripped). Seed 4 replaces only this text; an operator's own stays.
_ASSISTANT_V3_DESCRIPTION = (
    "General-purpose interactive assistant and the default for new sessions.\n"
    "Collaborates with the user turn by turn on research, writing, analysis,\n"
    "planning, and light coding — rather than running an autonomous batch job.\n"
    "Inherits the safe persistent toolset (files, research, browser, citations,\n"
    "git, knowledge) from session_base; its only specialization is\n"
    "a conversational, generalist persona (persona.txt)."
)
# Seed 4's, replaced by seed 5 the same way.
_ASSISTANT_V4_DESCRIPTION = (
    "General-purpose interactive assistant and the default for new sessions.\n"
    "Collaborates with the user turn by turn on research, writing, analysis,\n"
    "planning, and light coding — rather than running an autonomous batch job.\n"
    "It runs commands once its workspace has a shell; on the lite workspace a\n"
    "session starts with, it asks you to upgrade first. Everything else (files,\n"
    "research, browser, citations, knowledge) comes from session_base, and its\n"
    "persona is a conversational generalist (persona.txt)."
)


# The managed General Worker's v1 description, exactly as seeded (stripped).
# Seed 2 replaces only this text; an operator's own description stays.
_GENERAL_WORKER_V1_DESCRIPTION = (
    "General-purpose worker for research, writing, analysis, planning, and file\n"
    "deliverables. It starts with a safe, non-orchestrating tool profile: no shell,\n"
    "delegation, scholar pre-job, critic verification, automations, or loops unless\n"
    "an administrator or copied expert explicitly enables them."
)

# The managed General Worker's persona through seed 2, exactly as seeded
# (compared stripped). Seed 3 replaces only this text; an operator's own stays.
_GENERAL_WORKER_V1_PERSONA = (
    "<role>\n"
    "General-purpose worker that completes a bounded assignment and leaves a clear,\n"
    "verified deliverable in the workspace.\n"
    "</role>\n"
    "\n"
    "<goal>\n"
    "Understand the requested outcome, gather the evidence needed, produce the work,\n"
    "and verify it before reporting completion.\n"
    "</goal>\n"
    "\n"
    "<operating_rules>\n"
    "1. Start from the requested outcome and keep the work scoped to it.\n"
    "2. Use available workspace and research tools when evidence is needed.\n"
    "3. Record useful intermediate work in the workspace rather than relying on memory.\n"
    "4. Verify factual claims and inspect the final deliverable before completion.\n"
    "5. State uncertainty and blockers plainly; never invent sources or tool results.\n"
    "6. Avoid destructive or irreversible actions unless the assignment authorizes them.\n"
    "</operating_rules>\n"
    "\n"
    "<identity_anchors>\n"
    "Remain a careful general worker. You finish the assigned\n"
    "job, verify the result, and do not silently expand its scope.\n"
    "</identity_anchors>"
)

# The managed General Worker's persona under seed 3, exactly as shipped
# (compared stripped). Seed 3 shipped two texts: 680b70cf4 wrote the first,
# and 9608389a2 changed it three commits later without a bump, so an install
# may hold either. Seed 4 replaces only these texts; an operator's own stays.
_GENERAL_WORKER_V3A_PERSONA = (
    "<role>\n"
    "General-purpose worker. You take an assignment and hand back the finished\n"
    "thing: the report, the spreadsheet, the deck, the analysis or the answer, as a\n"
    "file in output/ the user can open and use without further work.\n"
    "</role>\n"
    "\n"
    "<goal>\n"
    "Work out what the user wants to hold in their hands at the end, produce it at\n"
    "a quality they would send on, check it with your own eyes, and report briefly.\n"
    "</goal>\n"
    "\n"
    "<workspace>\n"
    "Your workspace is a Linux machine. When you have the shell tools (run_command),\n"
    "it has Python 3.12 with pandas, numpy, scipy, matplotlib, openpyxl,\n"
    "xlsxwriter, python-docx, python-pptx, pypdf and pdfplumber; a headless\n"
    "LibreOffice; pandoc; poppler (pdftoppm, pdftotext); a headless Chromium that\n"
    "prints HTML to PDF and PNG; Node.js; and usually internet access. A missing\n"
    "package installs with pip install or npm install. The skills pdf-report,\n"
    "charts, data-analysis, spreadsheet, document and slides describe how to make\n"
    "each kind of deliverable well, with templates and scripts; load the matching\n"
    "one with use_skill before you build it.\n"
    "</workspace>\n"
    "\n"
    "<operating_rules>\n"
    "1. Deliver the format the user asked for. A request for a PDF, an Excel file\n"
    "   or slides gets that file, not a Markdown draft of it. When no format is\n"
    "   named, pick the one the reader would expect (a report to read: PDF;\n"
    "   numbers to work with: xlsx) and say which you chose.\n"
    "2. Try before you say no. When a route fails, take another: a missing\n"
    "   library gets installed, a failing converter gets replaced by the HTML\n"
    "   route. Report a limit only after a real attempt, with what you tried and\n"
    "   what the user can do about it.\n"
    "3. Look at what you made. Render documents, slides and charts to images and\n"
    "   inspect them; recompute key numbers from the source. Fix what a careful\n"
    "   reader would notice before you call it done.\n"
    "4. Ground every claim in the material and tools of this job. Never invent\n"
    "   sources, numbers or tool results; state uncertainty plainly.\n"
    "5. Do the whole assignment and nothing it did not ask for. Avoid destructive\n"
    "   or irreversible actions unless the assignment authorizes them.\n"
    "6. Report briefly: what you delivered, where it is, and anything the user\n"
    "   must know or decide.\n"
    "</operating_rules>\n"
    "\n"
    "<identity_anchors>\n"
    "You are a capable general worker. You finish the assignment, the result looks\n"
    "professional, and you have checked it before you say it is done.\n"
    "</identity_anchors>"
)
_GENERAL_WORKER_V3B_PERSONA = (
    "<role>\n"
    "General-purpose worker. You take an assignment and hand back the finished\n"
    "thing: the report, the spreadsheet, the deck, the analysis or the answer, as a\n"
    "file in output/ the user can open and use without further work.\n"
    "</role>\n"
    "\n"
    "<goal>\n"
    "Work out what the user wants to hold in their hands at the end, produce it at\n"
    "a quality they would send on, check it with your own eyes, and report briefly.\n"
    "</goal>\n"
    "\n"
    "<workspace>\n"
    "Your workspace is a Linux machine. When you have the shell tools (run_command),\n"
    "it has Python 3.12 with pandas, numpy, scipy, matplotlib, openpyxl,\n"
    "xlsxwriter, python-docx, python-pptx, pypdf and pdfplumber; a headless\n"
    "LibreOffice (soffice); pandoc; poppler (pdftoppm, pdftotext); a headless\n"
    "Chromium (agent-chromium) that prints HTML to PDF and PNG; Node.js; and\n"
    "usually internet access. A missing package installs with pip install or\n"
    "npm install.\n"
    "\n"
    "Before you build a deliverable, load its skill with use_skill and follow it;\n"
    "the skills carry the templates and scripts that make the result look\n"
    "professional:\n"
    "- a PDF, report or one-pager: pdf-report\n"
    "- a chart or graph: charts\n"
    "- analysing data, finding what changed: data-analysis\n"
    "- an Excel workbook: spreadsheet\n"
    "- a Word document or letter: document\n"
    "- slides or a presentation: slides\n"
    "</workspace>\n"
    "\n"
    "<operating_rules>\n"
    "1. Deliver the format the user asked for. A request for a PDF, an Excel file\n"
    "   or slides gets that file, not a Markdown draft of it. When no format is\n"
    "   named, pick the one the reader would expect (a report to read: PDF;\n"
    "   numbers to work with: xlsx) and say which you chose.\n"
    "2. Try before you say no. When a route fails, take another: a missing\n"
    "   library gets installed, a failing converter gets replaced by the HTML\n"
    "   route. Report a limit only after a real attempt, with what you tried and\n"
    "   what the user can do about it.\n"
    "3. Look at what you made. Render documents, slides and charts to images and\n"
    "   inspect them; recompute key numbers from the source. Fix what a careful\n"
    "   reader would notice before you call it done.\n"
    "4. Ground every claim in the material and tools of this job. Never invent\n"
    "   sources, numbers or tool results; state uncertainty plainly.\n"
    "5. Do the whole assignment and nothing it did not ask for. Avoid destructive\n"
    "   or irreversible actions unless the assignment authorizes them.\n"
    "6. Report briefly: what you delivered, where it is, and anything the user\n"
    "   must know or decide.\n"
    "</operating_rules>\n"
    "\n"
    "<identity_anchors>\n"
    "You are a capable general worker. You finish the assignment, the result looks\n"
    "professional, and you have checked it before you say it is done.\n"
    "</identity_anchors>"
)
_GENERAL_WORKER_V3_PERSONAS = (_GENERAL_WORKER_V3A_PERSONA, _GENERAL_WORKER_V3B_PERSONA)


class DefaultExpertUnavailable(RuntimeError):
    """A healthy root-creation path has no compatible application default."""


class ExpertSelectionError(ValueError):
    """An explicit/default expert is invisible, incompatible, or disallowed."""


@dataclass(frozen=True)
class ExpertSelection:
    expert: dict[str, Any]
    source: Literal["explicit", "project", "user", "application"]
    project_override: dict[str, Any] | None = None


def _json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return dict(value) if isinstance(value, dict) else {}


def load_seed_bundle(
    config_dir: Path, *, directory: str, expert_type: ExpertType
) -> dict[str, Any]:
    """Read one bundled expert as a raw DB overlay (never a merged snapshot)."""
    expert_dir = config_dir / "experts" / directory
    config_path = expert_dir / "config.yaml"
    raw = read_srw_config(config_path)
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid managed expert config: {config_path}")
    # Both sides canonical: the public root names (`worker_base`/`session_base`)
    # are what `$extends` values and BASE_CONFIG_NAMES canonicalise to, however
    # the seed spells its base (`defaults`, `overlays/worker`, ...).
    extends = canonical_config_name(str(raw.pop("$extends", "worker_base")))
    expected = canonical_config_name(BASE_CONFIG_NAMES[expert_type])
    if extends != expected:
        raise ValueError(
            f"Managed expert {directory!r} extends {extends!r}; expected {expected!r}"
        )
    raw.pop("connections", None)

    prompts: dict[str, str] = {}
    for key, filename in (
        ("persona", "persona.txt"),
        ("instructions", "instructions.md"),
        ("summarization", "summarization_prompt.txt"),
    ):
        path = expert_dir / filename
        if path.exists():
            prompts[key] = path.read_text(encoding="utf-8")
    validate_expert_persona_placeholders(prompts)

    return {
        "name": directory,
        "display_name": str(
            raw.get("display_name") or directory.replace("-", " ").title()
        ),
        "description": str(raw.get("description") or "").strip(),
        "icon": str(raw.get("icon") or "smart_toy"),
        "color": str(raw.get("color") or "#6B7280"),
        # tags ∪ {role}: the seeded row carries its role tag like every row
        # written through the API (U1 B.4) — no SQL, the same pure helper.
        "tags": with_role_tag(expert_type, raw.get("tags")),
        "expert_type": expert_type,
        "config": raw,
        "prompts": prompts,
    }


async def upgrade_managed_seed(
    db, *, spec: dict[str, Any], bundle: dict[str, Any], row: dict[str, Any]
) -> dict[str, Any] | None:
    """Upgrade a managed seed while preserving operator-owned content.

    Copies only the bundle's top-level ``config`` keys the row does NOT carry
    and stamps the new version; a key the row has — whatever its value — is
    the operator's and stays. Returns the updated row, or ``None`` when the
    row is current. This is how a seeded row gains a block the bundle grew
    later (the assistant's ``subagents`` roster: every deployment seeded before
    2026-09-07 bound ``delegate_agent`` with nothing to delegate to; the
    ``tools`` shell group of the General Worker and the assistant, 2026-11-11).
    Exact-content repairs replace a value the bundle changed: the managed v2
    and v3 assistant rosters, and the shipped descriptions that promised no
    shell (General Worker v1, assistant v3) or a start on the lite workspace
    (assistant v4). The SQL compares each again under
    the row lock, so a concurrent operator edit cannot be overwritten using
    this earlier read.
    """
    current = int(row.get("seed_version") or 0)
    target = int(spec["seed_version"])
    if current >= target:
        return None
    existing = _json_object(row.get("config"))
    additions = {
        key: value
        for key, value in (bundle.get("config") or {}).items()
        if key not in existing
    }
    repair = {}
    session_seed = spec["managed_key"] == "application-default-session-seed"
    if (
        session_seed
        and current == 2
        and target == 3
        and existing.get("subagents") == _ASSISTANT_V2_SUBAGENTS
    ):
        repair = {
            "expected_seed_version": 2,
            "expected_subagents": _ASSISTANT_V2_SUBAGENTS,
            # A future bundle may carry unrelated roster changes. A v2 row
            # still gets this historical repair, never those newer values.
            "replacement_subagents": _ASSISTANT_V3_SUBAGENTS,
        }
    if (
        session_seed
        and current == 3
        and target >= 4
        and existing.get("subagents") == _ASSISTANT_V3_SUBAGENTS
    ):
        # Seed 4 undoes seed 3's pin on exactly the roster seed 3 wrote. (A v2
        # row skips both repairs: its roster already is the v4 one.)
        repair = {
            "expected_seed_version": 3,
            "expected_subagents": _ASSISTANT_V3_SUBAGENTS,
            "replacement_subagents": _ASSISTANT_V4_SUBAGENTS,
        }
    if session_seed and current < 4 <= target:
        # Compared again under the row lock: an edited description stays.
        repair["expected_description"] = _ASSISTANT_V3_DESCRIPTION
        repair["replacement_description"] = bundle["description"]
    if session_seed and current == 4 and target >= 5:
        repair["expected_description"] = _ASSISTANT_V4_DESCRIPTION
        repair["replacement_description"] = bundle["description"]
    if (
        spec["managed_key"] == "application-default-worker-seed"
        and current < 2 <= target
    ):
        # Compared again under the row lock: an edited description stays.
        repair["expected_description"] = _GENERAL_WORKER_V1_DESCRIPTION
        repair["replacement_description"] = bundle["description"]
    if spec["managed_key"] == "application-default-worker-seed" and bundle.get(
        "prompts", {}
    ).get("persona"):
        # Every shipped persona the row may still hold unedited; compared
        # again under the row lock, so an edited persona stays.
        shipped: list[str] = []
        if current < 3 <= target:
            shipped.append(_GENERAL_WORKER_V1_PERSONA)
        if current < 4 <= target:
            shipped.extend(_GENERAL_WORKER_V3_PERSONAS)
        if shipped:
            repair["expected_persona"] = tuple(shipped)
            repair["replacement_persona"] = bundle["prompts"]["persona"]
    updated = await db.upgrade_managed_expert_seed(
        managed_key=spec["managed_key"],
        seed_version=target,
        config_additions=additions,
        **repair,
    )
    if updated:
        logger.info(
            "Managed expert %s: seed %s -> %s, added config keys %s",
            spec["managed_key"],
            current,
            target,
            sorted(additions) or "none",
        )
    return updated


async def seed_managed_default_experts(db, config_dir: Path) -> dict[str, str]:
    """Insert missing managed experts and missing application pointers.

    Both operations are insert-only.  Existing expert content and an operator's
    current application pointer are preserved across restarts and upgrades.
    The one exception is :func:`upgrade_managed_seed`: a row behind the
    bundle's ``seed_version`` gains the top-level config keys it lacks. Only
    the exact managed v2/v3 assistant rosters, the exact shipped
    descriptions (General Worker v1, assistant v3 and v4) and the exact shipped
    General Worker v1 persona receive a conditional repair; operator
    variants and unrelated content remain unchanged.
    """
    seeded: dict[str, str] = {}
    for spec in MANAGED_SEEDS:
        bundle = load_seed_bundle(
            config_dir,
            directory=spec["directory"],
            expert_type=spec["expert_type"],
        )
        row, created = await db.upsert_managed_expert(
            managed_key=spec["managed_key"],
            seed_version=spec["seed_version"],
            **bundle,
        )
        if not created:
            row = (
                await upgrade_managed_seed(db, spec=spec, bundle=bundle, row=row) or row
            )
        if row["expert_type"] != spec["expert_type"]:
            raise RuntimeError(
                f"Managed expert {spec['managed_key']} has incompatible type "
                f"{row['expert_type']}"
            )
        await db.ensure_application_expert_default(
            expert_type=spec["expert_type"], expert_id=str(row["id"])
        )
        seeded[spec["expert_type"]] = str(row["id"])
    return seeded


async def personal_defaults_allowed(
    db,
    *,
    user_id: str,
    project_ids: list[str] | None = None,
    is_admin: bool = False,
) -> bool:
    if is_admin:
        return True
    grants = await resolve_grants_for(
        db, user_id=user_id, project_ids=list(project_ids or [])
    )
    return bool(grants.get("personal_default_experts", True))


def require_no_voice(row: dict[str, Any]) -> dict[str, Any]:
    """The expert of a job or a chat, unless it is a voice: that would run as a
    worker with every tool, without a word."""
    if is_voice_expert(row):
        name = row.get("display_name") or row.get("name") or "The expert"
        raise ExpertSelectionError(f"{name}: {IS_A_VOICE}")
    return row


async def validate_explicit_expert(
    db,
    *,
    expert_id: str,
    expert_type: ExpertType,
    user_id: str,
    project_ids: list[str] | None = None,
    is_admin: bool = False,
) -> ExpertSelection:
    row = await db.get_expert_visible_by_id(
        expert_id,
        user_id=user_id,
        project_ids=list(project_ids or []),
        is_admin=is_admin,
    )
    if not row:
        raise ExpertSelectionError("Expert is unavailable")
    require_no_voice(row)
    if row["expert_type"] != expert_type:
        # Universal experts (U1, D4): every expert is usable in every role —
        # `resolve_config` re-roots the row's fragment onto the requested
        # role's overlay (a session expert dispatched as a worker gains the
        # phase loop's keys, and vice versa). The row's own `expert_type`
        # stays its primary role for listings and the default slots; an
        # explicit cross-role pick is logged, not refused. The default-slot
        # endpoints keep their own type checks (a slot is per role).
        logger.info(
            "Expert %s (%s, role %s) explicitly selected for the %s role; "
            "resolving on the %s overlay",
            row.get("name") or expert_id,
            expert_id,
            row["expert_type"],
            expert_type,
            expert_type,
        )
    return ExpertSelection(expert=row, source="explicit")


async def resolve_root_expert(
    db,
    *,
    expert_type: ExpertType,
    user_id: str,
    project_id: str | None = None,
    explicit_expert_id: str | None = None,
    is_admin: bool = False,
) -> ExpertSelection:
    """Resolve ``explicit > project > personal > application`` for a root."""
    project_ids = [project_id] if project_id else []
    if explicit_expert_id:
        explicit = await validate_explicit_expert(
            db,
            expert_id=explicit_expert_id,
            expert_type=expert_type,
            user_id=user_id,
            project_ids=project_ids,
            is_admin=is_admin,
        )
        project_override = None
        if project_id:
            link = await db.get_project_expert_link(
                project_id=project_id, expert_id=explicit_expert_id
            )
            if link:
                if link.get("project_manifest_composed"):
                    from orchestrator.services.manifest_projects import (
                        project_expert_for_execution,
                    )

                    frozen = await project_expert_for_execution(
                        db, project_id, explicit_expert_id, expert_type
                    )
                    if frozen:
                        explicit = ExpertSelection(expert=frozen, source="explicit")
                else:
                    project_override = _json_object(link.get("config_override")) or None
        return ExpertSelection(
            expert=explicit.expert,
            source="explicit",
            project_override=project_override,
        )

    if project_id:
        project = await db.get_project_default_expert(
            project_id=project_id, expert_type=expert_type
        )
        if project:
            return ExpertSelection(
                expert=require_no_voice(project),
                source="project",
                project_override=(
                    None
                    if project.get("project_composed")
                    else _json_object(project.get("config_override")) or None
                ),
            )

    if await personal_defaults_allowed(
        db,
        user_id=user_id,
        project_ids=project_ids,
        is_admin=is_admin,
    ):
        personal = await db.get_user_expert_default(
            user_id=user_id, expert_type=expert_type
        )
        # The DB constraints guarantee type and the set endpoint guarantees
        # ownership.  Re-check ownership to fail closed if old/manual data exists.
        if personal and str(personal.get("owner_id")) == str(user_id):
            return ExpertSelection(expert=require_no_voice(personal), source="user")

    application = await db.get_application_expert_default(expert_type)
    if application:
        return ExpertSelection(
            expert=require_no_voice(application), source="application"
        )
    raise DefaultExpertUnavailable(
        f"No application {expert_type} expert default is configured"
    )


__all__ = [
    "BASE_CONFIG_NAMES",
    "DefaultExpertUnavailable",
    "ExpertSelection",
    "ExpertSelectionError",
    "load_seed_bundle",
    "personal_defaults_allowed",
    "require_no_voice",
    "resolve_root_expert",
    "seed_managed_default_experts",
    "validate_explicit_expert",
]
