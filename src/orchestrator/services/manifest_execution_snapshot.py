"""Canonical execution snapshots for the reference harness's existing callers.

Only this explicitly selected adapter reads SRW settings. Native admissions pass
an already authorized manifest directly to ``capture_execution`` and never enter
the loader, redactor or model/tool policy below. All admission writes use the
caller's connection; delivery rechecks authority and adds transient bindings to a
copy of the stored configuration.
"""

from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID

from fastapi import HTTPException

from shared.permission_modes import DEFAULT_PERMISSION_MODE
from orchestrator.services.config_overrides import NETWORK_CONFIG_KEY as NETWORK_KEY
from orchestrator.services.expert_unavailable import (
    ExpertUnavailable,
    unknown_expert,
)
from orchestrator.services.manifest_store import (
    RENDERED_BY_ANNOTATION,
    ManifestStore,
    decoded,
    without_rendered_by,
)
from shared.manifests.resolution import content_revision


SRW_ADAPTER = "srw/v1"
SNAPSHOT_FORMAT = "srw/resolved-config-v1"
# Loader-owned key of a job's frozen ``agent`` block: where its model came
# from (see :func:`job_model_source`). No authored layer can write it.
MODEL_SOURCE_KEY = "_model_source"
# Whether a session's auxiliary model was ``chosen`` (by the request, its
# Expert or the project's link to it) or is the ``default`` of its owner or the
# installation. The merged value does not say, and only a default may be
# replaced when it can no longer run
# (session_config_resolution.with_current_auxiliary_default). A session created
# before the record existed has none. Never delivered to the agent.
AUXILIARY_SOURCE_KEY = "_auxiliary_model_source"
# Next to it, what the default order skipped at admission: an account or
# system default the job's user may not use (restricted_models.md § Build
# decisions: job notices). The Job detail panel shows them.
MODEL_NOTICES_KEY = "_model_notices"
# The authored layers that set ``llm.extra_body``, kept on a snapshot rendered
# before its work's network is decided (a Job manifest renders ahead of the
# INSERT) until ``capture_execution`` checks them. Never frozen.
CALLER_EXTRA_BODY_KEY = "_caller_extra_body"
# The ``status`` key a session delivery leaves the snapshot row it delivered
# under (``resolve_session_config``, ``capture_session_delivery``), so the
# attach's run record diffs against the stored blob without reading it again.
RUN_RECORD_EXECUTION_STATUS_KEY = "_run_record_execution"


def frozen_network(tier: str, settings: Any) -> dict[str, Any]:
    """The ``network`` record a job's or session's agent runs with:
    ``{"tier": <name>, "public_internet": <bool>}``. ``settings`` is the
    installation's ``shared.network_tiers.NetworkSettings``."""
    return {"tier": tier, "public_internet": settings.public_internet(tier)}


async def delivered_network(store: Any, work_id: str, kind: str) -> dict[str, Any]:
    """The ``network`` record for work about to be handed to an agent, read
    from its row now (``kind`` is ``job`` or ``thread``).

    The row's own network, else, for work admitted before jobs and sessions
    had one, its project's and then the installation's. Every delivery writes
    it, so the agent runs with the network its workspace is held to even when
    the config it gets has none: a historical row, a fallback that delivers the
    flat override, a session whose settings were patched. Raises rather than
    deliver without it: ``LookupError`` for a row that is gone,
    ``InvalidNetworkSettings`` for broken chart values, and any database error.
    """
    from shared.network_tiers import is_network_tier, network_settings

    settings = network_settings()
    tier = await store.get_workspace_network_tier(str(work_id), kind)
    if not is_network_tier(tier):
        raise LookupError(f"No network for {kind} {work_id}")
    return frozen_network(tier, settings)


def with_delivered_network(
    resolved_config: dict | None,
    config_override: dict | None,
    network: dict[str, Any],
) -> tuple[dict | None, dict | None]:
    """Write ``network`` into what an agent is handed: the resolved blob's
    ``agent`` block, and the top level of the flat override that a fallback
    delivers instead. Returns copies; whatever either carried under
    ``network`` is replaced."""
    if resolved_config is not None:
        resolved_config = dict(resolved_config)
        resolved_config["agent"] = {
            **(resolved_config.get("agent") or {}),
            NETWORK_KEY: deepcopy(network),
        }
    if config_override is not None or resolved_config is None:
        config_override = {**(config_override or {}), NETWORK_KEY: deepcopy(network)}
    return resolved_config, config_override


def _snapshot_agent(prepared: dict) -> dict | None:
    """The frozen ``agent`` block of a rendered SRW execution, or None."""
    try:
        runtime = prepared["resolved"]["spec"]["execution"]["expert"]["inline"][
            "runtime"
        ]
        agent = runtime["config"]["resolved"]["agent"]
    except (KeyError, TypeError):
        return None
    return agent if isinstance(agent, dict) else None


def stamp_rendered_by(prepared: dict, identity: dict | None = None) -> dict:
    """Name the orchestrator that rendered an SRW snapshot, in place.

    The annotation ``srw.io/rendered-by`` holds ``identity`` (default: this
    process's ``current_orchestrator_identity()``: release, revision and its
    own pod's image) as compact JSON with sorted keys, since annotations are
    strings. It sits in ``metadata``, outside ``spec``, so the snapshot's
    ``revision`` (``content_revision(spec)``) does not move, and the store
    compares configurations without it (``manifest_store.without_rendered_by``).

    ``resolved`` always carries it. When ``document`` is a copy of
    ``resolved`` (every snapshot SRW renders itself) it carries it too, so the
    copy stays a copy; a Job manifest's ``document`` is what its author wrote
    and is left as written.
    """
    from orchestrator.services.orchestrator_identity import (
        current_orchestrator_identity,
    )

    value = json.dumps(
        current_orchestrator_identity() if identity is None else identity,
        sort_keys=True,
        separators=(",", ":"),
    )
    keys = ["resolved"]
    if without_rendered_by(prepared.get("document")) == without_rendered_by(
        prepared.get("resolved")
    ):
        keys.append("document")
    for key in keys:
        metadata = prepared[key].setdefault("metadata", {})
        metadata.setdefault("annotations", {})[RENDERED_BY_ANNOTATION] = value
    return prepared


def _stamp_rendered_network(prepared: dict, network_tier: str) -> dict:
    """Check and stamp an SRW execution rendered before its network was known.

    A Job manifest's snapshot is rendered ahead of the INSERT that decides the
    job's network; this runs in that INSERT's transaction, so a refusal
    leaves no row.
    """
    from orchestrator.services.config_overrides import refuse_caller_extra_body
    from shared.network_tiers import network_settings

    prepared = deepcopy(prepared)
    agent = _snapshot_agent(prepared)
    if agent is None:
        raise HTTPException(409, "The SRW execution snapshot is incomplete.")
    settings = network_settings()
    refuse_caller_extra_body(
        network_tier, agent.pop(CALLER_EXTRA_BODY_KEY, None), settings
    )
    agent[NETWORK_KEY] = frozen_network(network_tier, settings)
    prepared["revision"] = content_revision(prepared["resolved"]["spec"])
    return prepared


class ExecutionGrantDenied(HTTPException):
    """The rendered policy exceeds the runner's grants.

    Wire-identical to the plain 422 every caller already handles; the
    violations stay structured for callers that must name the missing grants
    (job admission's default-expert preview).
    """

    def __init__(self, violations: list[str]):
        from orchestrator.services.grant_enforcement import grant_violations_detail

        super().__init__(422, grant_violations_detail(violations))
        self.violations = list(violations)


def object_value(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ValueError("Execution configuration must be an object")
    return deepcopy(value)


async def read_execution(store: Any, work_kind: str, work_id: str) -> dict | None:
    """Historical rows have no snapshot; malformed current rows fail closed."""
    row = await store.fetchrow(
        "SELECT * FROM srw_execution_specs WHERE work_kind=$1 AND work_id=$2",
        work_kind,
        UUID(str(work_id)),
    )
    if row is None:
        return None
    result = decoded(row)
    if not result:
        return None
    return result


def srw_snapshot_config(snapshot: dict) -> tuple[dict, dict]:
    """Read an immutable rendered SRW payload without resolving live experts."""
    if snapshot.get("harness_adapter") != SRW_ADAPTER:
        raise HTTPException(
            409, "This execution requires its selected harness runtime."
        )
    resolved = object_value(snapshot["resolved"])
    runtime = resolved["spec"]["execution"]["expert"]["inline"]["runtime"]
    private = object_value(runtime.get("config"))
    if private.get("format") != SNAPSHOT_FORMAT:
        raise HTTPException(409, "The SRW execution snapshot format is unsupported.")
    blob = object_value(private.get("resolved"))
    policy = object_value(private.get("policy"))
    if not isinstance(blob.get("agent"), dict) or not policy:
        raise HTTPException(409, "The SRW execution snapshot is incomplete.")
    if snapshot.get("work_kind") == "Session":
        blob = {**blob, "agent": _with_session_task_list(blob["agent"])}
        policy = _with_session_task_list(policy)
    return blob, policy


def _with_session_task_list(fragment: dict) -> dict:
    """A Session's stored config, with the task list it was created with.

    Until ``tools.tasks`` became an ordinary group of the config, code gave
    the three tools to every Session, whatever its config said. A generation
    stored before that has no ``tasks`` key (at most an empty
    ``session_task``, the group's old name), so the missing key means "had the
    list", never "switched off". Decided here, on every read: the stored
    generation stays as it is, and one stored since always has the key.
    """
    from shared.runtime.core.tool_policy import RENAMED_CATEGORIES
    from shared.tool_catalog.definitions import TASK_LIST_TOOL_NAMES

    tools = fragment.get("tools")
    tools = tools if isinstance(tools, dict) else {}
    if "tasks" in tools:
        return fragment
    kept = {key: value for key, value in tools.items() if key not in RENAMED_CATEGORIES}
    return {**fragment, "tools": {**kept, "tasks": list(TASK_LIST_TOOL_NAMES)}}


def job_delivery_override(blob: dict, policy: dict) -> dict:
    """Prepare a fresh override for the connector tool builder.

    A snapshot includes the base's disconnected email default. Only an
    authored limit may keep the attached mailbox's tools out of the bundle.
    """
    override = dict(policy)
    tools = policy.get("tools")
    if isinstance(tools, dict) and tools.get("email") == []:
        if "_expert_email_tools" not in blob.get("agent", {}):
            override["tools"] = {
                key: value for key, value in tools.items() if key != "email"
            }
    return override


def apply_srw_delivery_bindings(
    blob: dict,
    policy: dict,
    override: dict | None,
    *,
    grant_strip: Any = None,
    network: dict[str, Any] | None = None,
) -> tuple[dict, dict]:
    """Add current workspace/tool bindings to the reference harness copy only.

    The incoming fragment is produced by the existing authorized workspace and
    datasource builders. Model, prompt and other private settings remain those
    admitted in the snapshot. Credential injection happens after the policy check.

    ``network`` is the work's network read from its row now
    (:func:`delivered_network`); it replaces whatever the snapshot carries
    under ``network``, which a snapshot frozen before the key existed lacks.
    """
    from shared.runtime.core.loader import deep_merge

    transient = {}
    for key in ("workspace", "tools"):
        if isinstance((override or {}).get(key), dict):
            transient[key] = deepcopy(override[key])
    # Workspace delivery selects the sudo gate too: VM commands reach the
    # guest's gate, while a denied sandbox upgrade must remain blocked. Other
    # private shell settings still come exclusively from the admitted snapshot.
    shell = (override or {}).get("shell")
    if isinstance(shell, dict):
        sudo = {
            key: deepcopy(shell[key])
            for key in ("sudo_action", "sudo_block_message")
            if key in shell
        }
        if sudo:
            transient["shell"] = sudo
    result = deepcopy(blob)
    result["agent"] = deep_merge(result["agent"], transient)
    checked = deep_merge(deepcopy(policy), transient)
    if grant_strip is not None:
        checked = grant_strip(checked)
        result["agent"] = grant_strip(result["agent"])
    if network is not None:
        result["agent"][NETWORK_KEY] = deepcopy(network)
    return result, checked


def validate_srw_authored_fragment(value: Any) -> dict:
    """Apply the reference harness's write gates before private resolution."""
    from orchestrator.services.session_tool_policy import with_validated_tool_overrides
    from shared.runtime.core.expert_resolution import canonical_key, hard_deny_scan
    from shared.runtime.core.subagent_roster import (
        RosterResolutionError,
        validate_roster_fragment,
    )

    try:
        fragment = object_value(value)
    except (ValueError, TypeError) as exc:
        raise HTTPException(
            422, "SRW private configuration must be an object."
        ) from exc
    offending = set(hard_deny_scan(fragment))
    reserved = {
        "connections",
        "runtimeactor",
        "recipient",
        "workspaceruntime",
        "workspacebinding",
        "workspacegeneration",
        "workspaceruntimeincarnation",
        "workspaceownerid",
        "workspaceownerkind",
        "workspacesshhostkeyfingerprint",
    }

    def scan(item: Any, path: tuple[str, ...] = ()) -> None:
        if isinstance(item, dict):
            for key, child in item.items():
                current = (*path, str(key))
                normalized = canonical_key(str(key))
                if normalized in reserved or (
                    path
                    and canonical_key(path[-1]) == "workspace"
                    and normalized in {"remote", "mounts"}
                ):
                    offending.add(".".join(current))
                scan(child, current)
        elif isinstance(item, list):
            for index, child in enumerate(item):
                scan(child, (*path, str(index)))

    scan(fragment)
    if offending:
        raise HTTPException(
            422,
            "SRW private config may not set credential or runtime authority sections: "
            + ", ".join(sorted(offending)),
        )
    validated = with_validated_tool_overrides(fragment) or {}
    subagents = validated.get("subagents")
    if subagents is not None:
        try:
            validate_roster_fragment(subagents)
        except RosterResolutionError as exc:
            raise HTTPException(422, str(exc)) from exc
        if isinstance(subagents, dict) and "roster" in subagents:
            validated["subagents"] = {
                **subagents,
                "roster": {
                    name: validate_srw_authored_fragment(entry)
                    for name, entry in (subagents["roster"] or {}).items()
                },
            }
    return validated


def _has_config_file(config_name: str) -> bool:
    from shared.runtime.core.loader import resolve_config_path

    return Path(resolve_config_path(config_name)[0]).is_file()


async def prepare_srw_snapshot(
    db: Any,
    *,
    work_kind: str,
    work_id: str,
    owner_id: str | None,
    project_ids: list[str],
    config_name: str,
    expert_id: str | None,
    config_override: dict | None,
    description: str,
    datasource_ids: list[str],
    policy_revisions: dict[str, int],
    runner_kind: str = "user",
    expert_row: dict | None = None,
    workspace_selection: dict | None = None,
    harness_image: str | None = None,
    network_tier: str | None = None,
    voice: Any = None,
    voice_prompt: str = "",
) -> dict:
    """Render the complete SRW configuration while the insertion is locked.

    The caller binds ``db`` to its active transaction before entering. Account
    defaults, the selected Expert and roster references are captured once. Live
    connector credentials and workspace endpoints are deliberately absent.

    ``harness_image`` is the approved image job admission selected for the
    Expert (``None``: the installed harness). Every job creation path reaches
    this funnel, so an Expert's custom image is recorded only when admission
    chose it; a path that bypassed admission is refused, never run on the
    installed image instead.

    ``network_tier`` is the network ``create_job`` / ``create_thread``
    decided for the work in this transaction. It is frozen as the agent's
    ``network`` record, and an authored ``llm.extra_body`` on a tier whose
    operator does not allow it refuses the work (``NetworkTierRefused``).
    ``None`` renders ahead of that decision (a Job manifest, a dry run):
    ``capture_execution`` then checks and stamps the rendered snapshot.

    ``voice`` (``services.live.voices.NamedVoice``, already found and checked
    for the job's user) and ``voice_prompt`` are a live job's own fields; the
    resolver puts them into the live entry of the Expert's roster. A stored
    voice that speaks is recorded among the dependencies, as a roster reference is.
    """
    from orchestrator.services import session_config_resolution as session_config
    from orchestrator.services.config_resolver import resolve_config
    from orchestrator.services.dispatch_credentials import (
        DispatchCredentialDependencies,
        catalog_model_limits,
        seed_registry_model_overrides,
    )
    from orchestrator.services.grant_enforcement import (
        resolve_runner_grants,
        user_experts_enabled,
    )
    from orchestrator.services.manifest_experts import (
        approved_srw_images,
        trusted_srw_image,
    )
    from orchestrator.services.manifest_projects import project_expert_for_execution
    from orchestrator.services.config_overrides import validated_config_name
    from shared.runtime.core.capability_grants import evaluate
    from shared.runtime.core.expert_resolution import (
        validate_expert_persona_placeholders,
    )
    from shared.runtime.core.model_registry import resolve_model
    from shared.runtime.core.expert_skills import SkillsResolutionError
    from shared.runtime.core.skill_resolution import filter_bound_skills
    from shared.runtime.core.subagent_roster import RosterResolutionError

    if workspace_selection is not None:
        from orchestrator.services.manifest_workspace_selection import (
            verify_workspace_selection,
        )

        await ManifestStore(db).lock_catalog()
        await verify_workspace_selection(db, workspace_selection, owner_id)

    if expert_row is not None and expert_id is not None:
        raise ValueError(
            "Supply an authorized Expert definition or its identity, not both"
        )
    role = "session" if work_kind == "Session" else "worker"
    expert = deepcopy(expert_row) if expert_row is not None else None
    if expert_row is None and len(project_ids) == 1:
        expert = await project_expert_for_execution(
            db, project_ids[0], expert_id=expert_id, role=role, config_name=config_name
        )
    if expert is None and expert_id:
        expert = await db.get_expert_by_id(str(expert_id))
    if expert is None and expert_row is None and not expert_id:
        from orchestrator.services.manifest_experts import bundled_expert_for_execution

        expert = await bundled_expert_for_execution(db, config_name)
    if expert_id and expert is None:
        raise ExpertUnavailable(409, "The selected Expert is no longer available.")
    from orchestrator.services.live.voices import refuse_voice_as_expert

    # Every way to make a job or a session ends here, so a voice is refused
    # even where no form or default check asked before.
    refuse_voice_as_expert(expert)
    from orchestrator.services.manifest_runtime_ownership import (
        custom_srw_image,
        require_srw_expert_configuration,
    )

    trusted_image = trusted_srw_image(db)
    require_srw_expert_configuration(
        expert,
        interactive=role == "session",
        trusted_image=trusted_image,
        approved_images=approved_srw_images(db),
    )
    custom_image = (
        custom_srw_image(
            expert["manifest"]["spec"]["runtime"], trusted_image=trusted_image
        )
        if expert is not None and expert.get("manifest")
        else None
    )
    if harness_image != custom_image:
        raise HTTPException(
            422,
            "This Expert's harness image runs only through job admission."
            if custom_image is not None
            else "The selected Expert does not name this harness image.",
        )
    if expert is not None:
        expert = deepcopy(expert)
        expert["config"] = validate_srw_authored_fragment(expert.get("config"))
        private_layers = expert.get("harness_config_layers", [])
        if not isinstance(private_layers, list) or any(
            not isinstance(layer, dict) for layer in private_layers
        ):
            raise HTTPException(422, "SRW private layers must be an array of objects.")
        expert["harness_config_layers"] = [
            validate_srw_authored_fragment(layer) for layer in private_layers
        ]
        try:
            validate_expert_persona_placeholders(object_value(expert.get("prompts")))
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
    config_name = (expert or {}).get("harness_config_name") or config_name
    config_name = validated_config_name(config_name) or (
        "session_base" if role == "session" else "worker_base"
    )
    if not _has_config_file(config_name):
        # In a project any name comes back as an expert, so only this can tell.
        raise unknown_expert(config_name)
    from orchestrator.services.model_grants import resolve_model_grants

    async def _model_grants(user_id, scope_ids):
        return await resolve_model_grants(db, user_id=user_id, project_ids=scope_ids)

    # The default order skips a default the owner may not use (restricted
    # models, Layer 2), resolved whatever the user_experts switch says (D9).
    deps = SimpleNamespace(store=db, resolve_model_grants=_model_grants)
    admission_notices: list[dict[str, Any]] = []
    defaults = await (
        session_config.resolve_session_account_defaults(
            owner_id,
            dependencies=deps,
            notices=admission_notices,
            project_ids=list(project_ids),
        )
        if role == "session"
        else session_config.resolve_default_models(
            owner_id,
            dependencies=deps,
            notices=admission_notices,
            project_ids=list(project_ids),
        )
    )
    project_override = None
    if (
        role == "session"
        and expert_id
        and len(project_ids) == 1
        and not (expert or {}).get("project_composed")
    ):
        link = await db.get_project_expert_link(
            project_id=project_ids[0], expert_id=str(expert_id)
        )
        if link:
            project_override = object_value(link.get("config_override"))
    requested = await seed_registry_model_overrides(
        deepcopy(config_override),
        user_id=owner_id,
        dependencies=DispatchCredentialDependencies(
            store=db, logger=None, resolve_model=resolve_model
        ),
    )
    private_layers = (expert or {}).get("harness_config_layers") or []
    # A resource can have been written through native apply, outside the old
    # expert-save visibility gate. Every private roster reference is authorized
    # against the runner before it becomes part of an execution snapshot.
    roster_overrides = [*private_layers, project_override, requested]
    if expert is not None:
        roster_overrides.insert(0, object_value(expert.get("config")))
    refs = await session_config.prefetch_roster_refs(
        expert_row=None,
        overrides=roster_overrides,
        user_id=owner_id,
        project_ids=project_ids,
        dependencies=deps,
    )
    for key, source in list(refs.items()):
        # Native child resources have not passed the compatibility save gate.
        # Never normalize a generic child's private configuration as SRW.
        if not source or source.get("harness_adapter", SRW_ADAPTER) != SRW_ADAPTER:
            continue
        require_srw_expert_configuration(source, trusted_image=trusted_image)
        source = deepcopy(source)
        source["config"] = validate_srw_authored_fragment(source.get("config"))
        layers = source.get("harness_config_layers", [])
        if not isinstance(layers, list) or any(
            not isinstance(layer, dict) for layer in layers
        ):
            raise HTTPException(422, "SRW private layers must be an array of objects.")
        source["harness_config_layers"] = [
            validate_srw_authored_fragment(layer) for layer in layers
        ]
        try:
            validate_expert_persona_placeholders(object_value(source.get("prompts")))
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        refs[key] = source
    skills_provider = getattr(db, "manifest_skills_provider", None)
    skills = (
        await skills_provider(owner_id, project_ids)
        if callable(skills_provider)
        else None
    )
    # DB skills a `skills:` declaration names by id, seen as the runner sees
    # them (expert_skills.md D3/D5). The same layers the roster prefetch reads.
    skill_refs_provider = getattr(db, "manifest_skill_refs_provider", None)
    skill_refs = (
        await skill_refs_provider(roster_overrides, user_id=owner_id)
        if callable(skill_refs_provider)
        else {}
    )
    capture: dict[str, Any] = {}
    try:
        blob = resolve_config(
            base_config_name=config_name,
            base_defaults=defaults,
            expert_row=expert,
            project_overrides=project_override,
            request_override=requested,
            expert_type=role,
            capture=capture,
            skills=skills,
            db_refs=refs,
            skill_refs=skill_refs,
            model_limits=await catalog_model_limits(
                defaults, project_override, expert_row=expert
            ),
            voice=voice.voice if voice is not None else None,
            voice_prompt=voice_prompt,
        )
    except RosterResolutionError as exc:
        # The fragments above passed one layer at a time; a merged roster
        # entry that breaks the live voice contract is refused here (a
        # `live` block on an entry that is not `driver: live`).
        raise HTTPException(422, str(exc)) from exc
    except SkillsResolutionError as exc:
        # A declared skill the runner cannot get (one they cannot see, or a
        # missing `file:` folder) refuses the work at creation, never later.
        raise HTTPException(422, str(exc)) from exc
    filter_bound_skills(blob)
    policy = capture["merged_fragment"]
    if work_kind == "Job":
        from orchestrator.services.live.own_voices import freeze_own_voice

        await freeze_own_voice(db, blob["agent"])
        # Save even an explicitly empty request list. The resolved list
        # already includes any narrower Expert limit.
        if "email" in ((requested or {}).get("tools") or {}):
            blob["agent"]["_expert_email_tools"] = list(
                (policy.get("tools") or {}).get("email") or []
            )
        # A job's configuration never changes after admission, so where its
        # model came from is recorded once, for the job's readers. A session's
        # model can change with its settings; it gets no such record.
        model_source = await job_model_source(
            db, capture.get("model_layer"), defaults, owner_id
        )
        if model_source:
            blob["agent"][MODEL_SOURCE_KEY] = model_source
        if admission_notices:
            blob["agent"][MODEL_NOTICES_KEY] = admission_notices
    else:
        blob["agent"][AUXILIARY_SOURCE_KEY] = (
            "chosen" if capture.get("auxiliary_model_chosen") else "default"
        )
    # Written after the resolver's last pruning point, so neither an authored
    # `network` nor an Expert's own `$ignore_keys` decides what the agent is
    # told about its network: the row's tier does.
    from orchestrator.services.config_resolver import CALLER_EXTRA_BODY_CAPTURE

    caller_extra_body = list(capture.get(CALLER_EXTRA_BODY_CAPTURE) or [])
    blob["agent"].pop(CALLER_EXTRA_BODY_KEY, None)
    if network_tier is not None:
        from orchestrator.services.config_overrides import refuse_caller_extra_body
        from shared.network_tiers import network_settings

        settings = network_settings()
        refuse_caller_extra_body(network_tier, caller_extra_body, settings)
        blob["agent"][NETWORK_KEY] = frozen_network(network_tier, settings)
    elif caller_extra_body:
        blob["agent"][CALLER_EXTRA_BODY_KEY] = caller_extra_body
    if await user_experts_enabled(dependencies=deps):
        grants = await resolve_runner_grants(
            runner_user_id=owner_id,
            project_ids=project_ids,
            runner_kind=runner_kind,
            dependencies=deps,
        )
        if grants is not None:
            violations = evaluate(policy, grants)
            if violations:
                raise ExecutionGrantDenied(violations)
    dependencies = []
    if (expert or {}).get("project_dependency"):
        dependencies.append(deepcopy(expert["project_dependency"]))
    for referenced in [expert, *refs.values()]:
        if referenced and referenced.get("manifest_uid"):
            dependency = {
                "uid": referenced["manifest_uid"],
                "revision": referenced["manifest_revision"],
            }
            if dependency not in dependencies:
                dependencies.append(dependency)
    if voice is not None and voice.dependency is not None:
        if voice.dependency not in dependencies and voice.speaks_in(blob["agent"]):
            dependencies.append(deepcopy(voice.dependency))
    prepared = rendered_srw_snapshot(
        blob,
        policy,
        work_kind=work_kind,
        work_id=work_id,
        owner_id=owner_id,
        project_ids=project_ids,
        config_name=config_name,
        description=description,
        datasource_ids=datasource_ids,
        policy_revisions=policy_revisions,
        image=custom_image or trusted_image,
        dependencies=dependencies,
        asset_name=(expert or {}).get("harness_asset_name"),
    )
    if workspace_selection is not None:
        from orchestrator.services.manifest_workspace_selection import (
            srw_workspace_config,
        )

        expected = srw_workspace_config(
            workspace_selection["resolved"],
            instance_recipe=workspace_selection.get("instance_recipe"),
        )
        actual = policy.get("workspace") or {}
        if any(actual.get(key) != value for key, value in expected.items()):
            raise HTTPException(409, "Workspace assignment changed during admission.")
        for key in ("document", "resolved"):
            prepared[key]["spec"]["execution"]["workspace"] = deepcopy(
                workspace_selection[key]
            )
        for dependency in workspace_selection["dependencies"]:
            if dependency not in prepared["dependencies"]:
                prepared["dependencies"].append(deepcopy(dependency))
        prepared["revision"] = content_revision(prepared["resolved"]["spec"])
    return prepared


async def job_model_source(
    db: Any, model_layer: str | None, defaults: dict, owner_id: str | None
) -> str | None:
    """Where a job's model came from, from the layer the resolver names.

    ``job``: the job's own settings (a project's defaults for its jobs are
    merged into those at admission); ``expert``: its Expert;
    ``account_default``: the model its owner chose as their default;
    ``system_default``: the installation's default model. ``None`` when no
    layer a job is resolved from states a model.
    """
    if model_layer == "request":
        return "job"
    if model_layer == "expert":
        return "expert"
    if model_layer != "defaults":
        return None
    chosen = (defaults.get("llm") or {}).get("model")
    pinned = None
    if owner_id:
        pinned = (await db.get_user_settings(str(owner_id)) or {}).get("default_model")
    # A default the owner chose that can no longer run gives way to the
    # installation's (resolve_default_models), so compare, do not assume.
    return "account_default" if pinned and pinned == chosen else "system_default"


def rendered_srw_snapshot(
    blob: dict,
    policy: dict,
    *,
    work_kind: str,
    work_id: str,
    owner_id: str | None,
    project_ids: list[str],
    config_name: str,
    description: str,
    datasource_ids: list[str],
    policy_revisions: dict[str, int],
    image: str,
    dependencies: list[dict],
    asset_name: str | None = None,
) -> dict:
    """Wrap rendered private configuration, including exact historical imports."""
    from orchestrator.security.access import redact_config_override

    blob = redact_config_override(blob)
    policy = redact_config_override(policy)
    for value in (blob["agent"], policy):
        workspace = value.get("workspace")
        if isinstance(workspace, dict):
            workspace.pop("remote", None)
            workspace.pop("mounts", None)
    backend = (blob["agent"].get("workspace") or {}).get("backend", "sandbox")
    backend = {"remote": "sandbox", "container": "sandbox"}.get(backend, backend)
    workspace = (
        None
        if backend == "none"
        else {
            "template": {"inline": {"backend": backend}},
        }
    )
    runtime = {
        "image": image,
        "adapter": SRW_ADAPTER,
        "pullPolicy": "IfNotPresent",
        "config": {
            "format": SNAPSHOT_FORMAT,
            "config_name": config_name,
            "resolved": blob,
            "policy": policy,
        },
    }
    if asset_name is not None:
        runtime["config"]["asset_name"] = asset_name
    scope = (
        {"kind": "Account", "name": owner_id}
        if owner_id
        else {"kind": "Catalog", "name": "shared"}
    )
    if len(project_ids) == 1:
        scope = {"kind": "Project", "name": project_ids[0]}
    connectors = {
        f"source-{source_id}": {
            "inline": {
                "driver": "srw.datasource/v1",
                "config": {
                    "datasourceId": source_id,
                    "policyRevision": int(policy_revisions.get(source_id, 0)),
                },
            }
        }
        for source_id in datasource_ids
    }
    document = {
        "apiVersion": "srw/v1alpha1",
        "kind": "Job",
        "metadata": {
            "name": f"{work_kind.lower()}-{work_id}",
            "scope": scope,
            "annotations": {
                "srw.io/work-kind": work_kind,
                "srw.io/configuration-state": "Resolved",
            },
        },
        "spec": {
            "task": {"text": description or "Interactive session"},
            "execution": {
                "expert": {"inline": {"runtime": runtime}},
                "workspace": workspace,
                "connectors": connectors,
            },
        },
    }
    return {
        "document": document,
        "resolved": deepcopy(document),
        "revision": content_revision(document["spec"]),
        "dependencies": dependencies,
        "harness_adapter": SRW_ADAPTER,
    }


# Settings-matrix keys `_apply_settings_matrix` routes outside `llm` (or never
# applies there); it re-derives or removes those itself on every pass.
_MATRIX_KEYS_OUTSIDE_LLM = frozenset(
    {
        "limits",
        "image_tokens",
        "pdf_render_dpi",
        "shell_mode",
        "session_max_concurrent",
        "summarization_sampling",
    }
)


def previous_family_llm_resets(
    frozen_llm: dict,
    override_llm: dict,
    *,
    pinned: set[str],
    deployment_dir: str | None = None,
) -> dict[str, None]:
    """``llm`` keys a model swap must clear so the old family's values go.

    The frozen ``llm`` block already carries the previous family's matrix
    values. A swap merges onto it and the new family's matrix then overwrites
    only the keys that family defines, so a key only the old family defines
    (MiniMax's ``extra_body.reasoning_split``, a ``top_p`` Claude refuses next
    to ``temperature``) survived into every later turn.

    A key is cleared when the old family's matrix defines it, the new
    family's does not, and its frozen value is still the matrix value. A
    value that differs was authored by the Expert or the user and stays, as
    do keys this request sets and keys the thread's persisted override pins.
    Clearing is an explicit ``None``: the merge drops the key and the loader
    default applies, as on a fresh resolve for the new model.
    """
    from shared.runtime.core.loader import resolve_model_settings

    old_model = frozen_llm.get("model")
    new_model = override_llm.get("model")
    if not old_model or not new_model or new_model == old_model:
        return {}
    old_settings = resolve_model_settings(old_model, deployment_dir)
    new_settings = resolve_model_settings(new_model, deployment_dir)
    return {
        key: None
        for key, value in old_settings.items()
        if key not in _MATRIX_KEYS_OUTSIDE_LLM
        and key not in new_settings
        and key not in override_llm
        and key not in pinned
        and value is not None
        and frozen_llm.get(key) == value
    }


def _persisted_llm_pins(metadata: dict) -> set[str]:
    """``llm`` keys the thread's own persisted override sets to a value."""
    persisted = metadata.get("config_override") if isinstance(metadata, dict) else None
    llm = persisted.get("llm") if isinstance(persisted, dict) else None
    if not isinstance(llm, dict):
        return set()
    return {key for key, value in llm.items() if value is not None}


async def prepare_srw_session_patch(
    db: Any,
    current: dict,
    thread: dict,
    metadata: dict,
    project_ids: list[str],
    config_override: dict,
) -> tuple[dict, dict]:
    """Patch admitted settings without consulting changed configuration sources."""
    from orchestrator.services.grant_enforcement import (
        grant_violations_detail,
        resolve_runner_grants,
        user_experts_enabled,
    )
    from shared.runtime.core.capability_grants import evaluate
    from shared.runtime.core.loader import resolve_config_path
    from shared.runtime.core.session_config_patch import patch_frozen_session

    blob, policy = srw_snapshot_config(current)
    runtime = current["resolved"]["spec"]["execution"]["expert"]["inline"]["runtime"]
    private = runtime["config"]
    _, deployment_dir = resolve_config_path(
        private.get("asset_name") or private["config_name"]
    )
    override_llm = config_override.get("llm")
    if isinstance(override_llm, dict):
        resets = previous_family_llm_resets(
            blob["agent"].get("llm") or {},
            override_llm,
            pinned=_persisted_llm_pins(metadata),
            deployment_dir=deployment_dir,
        )
        if resets:
            config_override = {
                **config_override,
                "llm": {**override_llm, **resets},
            }
    updated, policy, delivery_override = patch_frozen_session(
        blob, policy, config_override, deployment_dir=deployment_dir
    )
    # Ordered controls are an independent authority; the saved policy must
    # check the same current values that the next attach will deliver.
    interactive = {
        "permission_mode": thread.get("permission_mode") or DEFAULT_PERMISSION_MODE
    }
    if thread.get("narration_mode") is not None:
        interactive["narration_mode"] = thread["narration_mode"]
    for fragment in (updated["agent"], policy):
        fragment["interactive"] = {**(fragment.get("interactive") or {}), **interactive}
    owner_id = str(thread["user_id"]) if thread.get("user_id") else None
    deps = SimpleNamespace(store=db)
    if await user_experts_enabled(dependencies=deps):
        grants = await resolve_runner_grants(
            runner_user_id=owner_id, project_ids=project_ids, dependencies=deps
        )
        if grants is not None and (violations := evaluate(policy, grants)):
            raise HTTPException(422, grant_violations_detail(violations))
    selection = object_value(metadata.get("datasource_selection"))
    prepared = rendered_srw_snapshot(
        updated,
        policy,
        work_kind="Session",
        work_id=str(thread["id"]),
        owner_id=owner_id,
        project_ids=project_ids,
        config_name=private["config_name"],
        asset_name=private.get("asset_name"),
        description=current["resolved"]["spec"]["task"]["text"],
        datasource_ids=metadata.get("datasource_ids") or [],
        policy_revisions=selection.get("policy_revisions") or {},
        image=runtime["image"],
        dependencies=deepcopy(current["dependencies"]),
    )
    old_workspace = current["resolved"]["spec"]["execution"]["workspace"]
    new_workspace = prepared["resolved"]["spec"]["execution"]["workspace"]

    def backend_of(selection):
        return (
            (selection or {})
            .get("template", {})
            .get("inline", {})
            .get("backend", "none")
        )

    # Checked on every patch, whatever the backend transition: only admission
    # validates these blocks, so a tier change may bind a bare backend only.
    _, old_policy = srw_snapshot_config(current)
    captured_messages = {
        "vm": "Session settings cannot change the captured VM image or "
        "resources; create a new session with the selected workspace.",
        "sandbox": "Session settings cannot change the captured container "
        "image or resources; create a new session with the selected workspace.",
    }
    for captured, message in captured_messages.items():
        if (policy.get("workspace") or {}).get(captured) != (
            old_policy.get("workspace") or {}
        ).get(captured):
            raise HTTPException(422, message)
    if backend_of(old_workspace) == backend_of(new_workspace):
        for key in ("document", "resolved"):
            prepared[key]["spec"]["execution"]["workspace"] = deepcopy(
                current[key]["spec"]["execution"]["workspace"]
            )
        prepared["revision"] = content_revision(prepared["resolved"]["spec"])
    prepared["expected_generation"] = current["generation"]
    return prepared, delivery_override


async def capture_execution(
    db: Any,
    conn: Any,
    *,
    work_kind: str,
    work_id: str,
    owner_id: str | None,
    project_ids: list[str],
    execution_manifest: dict | None = None,
    replace_session: bool = False,
    network_tier: str | None = None,
    **srw_inputs: Any,
) -> dict:
    """Capture one new execution on the exact admission transaction.

    ``network_tier`` is the network the same transaction decided for the new
    job or session. An SRW execution rendered here freezes it; one rendered
    before (``execution_manifest``) is checked and stamped with it here.
    """
    async with db.using_connection(conn):
        store = ManifestStore(db)
        await store.lock_catalog()
        if execution_manifest is None:
            prepared = await prepare_srw_snapshot(
                db,
                work_kind=work_kind,
                work_id=work_id,
                owner_id=owner_id,
                project_ids=project_ids,
                network_tier=network_tier,
                **srw_inputs,
            )
        elif (
            network_tier is not None
            and execution_manifest.get("harness_adapter") == SRW_ADAPTER
        ):
            prepared = _stamp_rendered_network(execution_manifest, network_tier)
        else:
            prepared = deepcopy(execution_manifest)
        if prepared.get("harness_adapter") == SRW_ADAPTER:
            # SRW renders this configuration from this process's own
            # ``config/`` (a Job manifest's in the same request, ahead of the
            # INSERT; a session update's just before), so this process names
            # itself. ``prepared`` is a copy owned here.
            stamp_rendered_by(prepared)
        if replace_session:
            if work_kind != "Session":
                raise ValueError("Only session specifications may be updated")
            return await store.update_session_execution(
                work_id=work_id,
                owner_id=owner_id,
                project_ids=project_ids,
                conn=conn,
                **prepared,
            )
        snapshot = await store.freeze_execution(
            work_kind=work_kind,
            work_id=work_id,
            owner_id=owner_id,
            project_ids=project_ids,
            conn=conn,
            **prepared,
        )

        from orchestrator.services.retained_vm_workspaces import reserve

        await reserve(db, snapshot)
        return snapshot
