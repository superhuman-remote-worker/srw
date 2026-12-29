"""Job creation command and its public HTTP documentation projection.

JobCreate preserves the dual public/internal ingress contract. The public body
annotation changes only the documented schema, not parsing or admission: legacy
ignored fields remain accepted, and authenticated internal callers retain their
command fields. Never use this projection to authorize submitted identity.
"""

from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    Field,
    field_validator,
    model_validator,
    StrictBool,
    WithJsonSchema,
)

from orchestrator.schemas.execution_selection import ExecutionSelection
from orchestrator.schemas.inline_expert import (
    EXPERT_BASED_ON_DESCRIPTION,
    InlineExpertSelection,
)
from orchestrator.services.job_create_ingress import (
    _SERVER_OWNED_RAW_CREATE_CONTEXT_KEYS,
    _strip_raw_repository_authority,
)
from shared.network_tiers import NetworkTier


class JobCreate(BaseModel):
    """Request body for creating a new job."""

    description: str = Field(
        ..., description="Job description - what the agent should accomplish"
    )
    upload_id: str | None = Field(
        None, description="Upload ID for document files (from /api/uploads)"
    )
    config_upload_id: str | None = Field(
        None, description="Upload ID for config YAML override"
    )
    instructions_upload_id: str | None = Field(
        None, description="Upload ID for instructions markdown"
    )
    document_path: str | None = Field(
        None,
        description=(
            "Refused. Upload the file with POST /api/uploads and pass upload_id."
        ),
    )
    document_dir: str | None = Field(
        None,
        description=(
            "Refused. Upload the files with POST /api/uploads and pass upload_id."
        ),
    )
    expert: str | InlineExpertSelection | None = Field(
        None,
        description=(
            "Which expert runs this job. One selector for the whole catalogue: "
            "either a bundled expert id ('developer') or a DB expert UUID, "
            "exactly as GET /api/experts lists them. Or a complete inline "
            'definition, {"inline": ExpertSpec} with an srw/v1 runtime, which '
            "is frozen with the job and has no catalogue identity. Omit to "
            "accept the deployment's configured default worker. Supersedes "
            "config_name and expert_id, which remain as deprecated single-store "
            "aliases and cannot be combined with an inline expert."
        ),
    )
    expert_based_on: str | None = Field(
        None, description=EXPERT_BASED_ON_DESCRIPTION, max_length=200
    )
    config_name: str = Field(
        "worker_base",
        description=(
            "DEPRECATED alias for `expert` (bundled experts only). Also still "
            "the way to name a non-catalogue deployment config."
        ),
    )
    expert_id: str | None = Field(
        None,
        description=(
            "DEPRECATED alias for `expert` (DB-backed expert UUID only). The "
            "orchestrator resolves it over the worker_base profile."
        ),
    )
    workspace: dict[str, Any] | None = Field(
        None,
        description="Execution workspace: a manifest template binding or null for none. Omit to use Project/default selection.",
    )

    @field_validator("workspace")
    @classmethod
    def _validate_workspace(cls, value):
        from orchestrator.services.manifest_workspace_binding import (
            validate_workspace_selection,
        )

        return validate_workspace_selection(value)

    config_override: dict[str, Any] | None = Field(
        None, description="Per-job configuration overrides"
    )
    context: dict[str, Any] | None = Field(
        None, description="Optional context dictionary"
    )
    instructions: str | None = Field(
        None, description="Additional inline instructions for the agent"
    )
    kickoff_message: str | None = Field(
        None, description="Opening message to the agent (task brief)"
    )
    required_deliverables: list[str] | None = Field(
        None,
        description=(
            "Immutable deliverable contract: workspace-relative artifact "
            "paths, 'kb:<slug>' knowledge notes, or exactly one "
            "'pr:<owner>/<repository>' pull request bound to a writable "
            "attached repository. Files inside repos/<name>/ are refused and "
            "the response names the compatible PR contract. Select that "
            "contract rather than replacing publication with a note."
        ),
    )

    @field_validator("required_deliverables")
    @classmethod
    def _normalize_deliverables(cls, value: list[str] | None) -> list[str] | None:
        """Reject malformed entries while deferring repository authority.

        ``repos/<alias>`` cannot be interpreted until project/ticket scope and
        the exact selected datasource set have been server-resolved. Refusing
        it in Pydantic used to lose the ticket-generation provenance needed to
        prevent a subsequent ``kb:`` downgrade.
        """
        if not value:
            return value
        from shared.deliverable_contract import parse_required_deliverables

        return parse_required_deliverables(value, strict=True)

    ticket: str | None = Field(
        None,
        description=(
            "Backlog ticket (knowledge-note slug) this job claims. Officer "
            "dispatches only. The server resolves its current ready generation "
            "and atomically writes the durable claim plus job; the provenance "
            "is also stamped into context.ticket_note_id. Pass it when working "
            "a ticket by hand so the tick cannot dispatch duplicate work."
        ),
    )
    work_category: str | None = Field(
        None,
        description=(
            "The kind of work this is: researcher (the deliverable is an "
            "ANSWER), tester (the deliverable is issue tickets), or executor "
            "(the deliverable is shipped files). Officer dispatches into a "
            "categorized slot only. The slot's own category always supplies "
            "the contract the worker is held to; naming a different one here "
            "is allowed and is stated in the kickoff rather than refused."
        ),
    )
    datasource_ids: list[str] | None = Field(
        None,
        description=(
            "Connector IDs to attach to the job; [] attaches none. Omit for "
            "the project's own connectors (its knowledge base), plus the "
            "other defaults when enabled."
        ),
    )
    use_datasource_defaults: bool = Field(
        False,
        description=(
            "Resolve the owner's currently available automatic connector "
            "defaults. Mutually exclusive with datasource_ids."
        ),
    )
    execution: ExecutionSelection | None = Field(
        None,
        description=(
            "Execution selections by manifest ref. execution.connectors "
            "attaches Connectors by name in a scope or by uid, and is "
            "authorized exactly like datasource_ids; combining it with "
            "datasource_ids or use_datasource_defaults is refused with 400."
        ),
    )
    user_id: str | None = Field(None, description="User UUID who created this job")
    project_id: str | None = Field(
        None, description="Project UUID to associate this job with"
    )
    thread_id: str | None = Field(
        None,
        description=(
            "Persistent-session thread UUID. When provided and user_id "
            "is unset, the owning user (and project) are inherited from "
            "the thread row so dispatch can apply user preferences. Also "
            "persisted as jobs.created_by_thread_id, which is what the "
            "completion wake routes on. INTERNAL PATH ONLY — the public path "
            "strips it (_strip_public_job_reserved_markers); a caller cannot "
            "name someone else's session."
        ),
    )
    wake_on_complete: StrictBool | None = Field(
        None,
        description=(
            "Whether the session that starts this job (thread_id) gets a message "
            "when it ends. Left out: yes. Of no effect without a session."
        ),
    )
    parent_job_id: str | None = Field(
        None, description="Parent job UUID for verification/follow-up jobs"
    )
    priority: int = Field(
        5, ge=0, le=10, description="Job priority (0=low, 5=normal, 10=high)"
    )
    creation_order: int | None = Field(
        None, description="0-based index for delegation subagent merge ordering"
    )
    worktree_path: str | None = Field(
        None, description="Git worktree path for delegation subagents"
    )
    delegation_context: str | None = Field(
        None, description="Shared context string from parent delegation"
    )
    execution_lane: Literal["pinned", "stateless"] | None = Field(
        None,
        description=(
            "Execution plane opt-in. Omitted root jobs remain pinned; omitted "
            "child jobs inherit their authoritative parent lane. Stateless "
            "worker admission is deployment-gated and Kubernetes-sandbox only."
        ),
    )
    live_session: bool = Field(
        False,
        description=(
            "Start this job inside a live session (a phone call): it starts in "
            "its tactical phase with the session's voice as a subagent, and "
            "turns strategic when the session ends. Requires "
            "execution.session; refused without one."
        ),
    )
    voice: str | InlineExpertSelection | None = Field(
        None,
        description=(
            "The voice a live job speaks with: the id or the name of a stored "
            "voice (an expert with driver: live), or one written out here as "
            '{"inline": ExpertSpec}. It takes the place of the engine and '
            "the prompt in the live entry of the job's expert, both together; the "
            "expert keeps its persona, facts and greeting. Omit it for the "
            "expert's own voice, then the model of the line. Refused without "
            "live_session, and by name when the caller may not use it, its "
            "model is off or not open to them, or it does not fit the line."
        ),
    )
    voice_prompt: str | None = Field(
        None,
        description=(
            "What the voice should know for this live job, added after the persona "
            "and the facts of the expert. The agent behind the voice reads it too. "
            "Plain text. Refused without live_session."
        ),
    )

    @field_validator("voice", "voice_prompt")
    @classmethod
    def _spoken_fields(cls, value: Any) -> Any:
        """A form's empty field is no choice; the text is plain, like a persona."""
        if not isinstance(value, str):
            return value
        # Not at the top: this module is imported without the runtime.
        from shared.runtime.live.live_block import validate_voice_text

        validate_voice_text(value, "voice_prompt")
        return value.strip() or None

    phases: StrictBool | None = Field(
        None,
        description=(
            "Whether the job plans in phases. Omit to use what the "
            "configuration says: the project's default, else the expert's "
            "setting, else false. false: the job gets a kickoff prompt, works "
            "with its tools and ends with job_complete. true: the planned "
            "procedure for long work: it plans, works through to-dos in "
            "phases and reviews its work. Stored as config_override.phases; a "
            "different value there is refused. A live-session job always "
            "plans in phases, so false cannot be combined with live_session."
        ),
    )
    network_tier: NetworkTier | None = Field(
        None,
        description=(
            "The network of the job's workspace: no-internet (the cluster's "
            "own services only), internet-only (and the public internet) or "
            "home-allowed (and private and LAN addresses). Omit for the "
            "project's default, then the installation's; a job started by a "
            "job or session gets no more than the narrower of its creator's "
            "and its project's network. Anyone may choose a narrower network "
            "than the default; only an administrator may choose a wider one. "
            "A network the installation has no policy for is refused."
        ),
    )
    memory: str | None = Field(
        None,
        min_length=1,
        max_length=200,
        description=(
            "The memory to start with, by name or ID (GET "
            "/api/projects/{id}/memories): the agent goes on as whoever that "
            "memory belongs to, reads it and writes it down there. It "
            "attaches the project's memory connector on top of the other "
            "connectors, and stays the same for the life of the job. Omit it "
            "for nobody in particular. Only a person can name one: a job that "
            "an agent starts has none. An agent can plan its own next run "
            "(`as_me` of POST /api/scheduled-jobs)."
        ),
    )

    idempotency_key: str | None = Field(
        None,
        min_length=1,
        max_length=128,
        description=(
            "Makes the request safe to repeat. The first request with a key "
            "creates the job; the same caller sending the same body with the "
            "same key again gets that job instead of a second one, also while "
            "the first request still runs or after its answer was lost. The "
            "same key with another body is refused with 409 "
            "(idempotency_key_reused)."
        ),
    )

    @model_validator(mode="after")
    def reject_null_datasource_selection(self) -> "JobCreate":
        # Earliest ingress fence for both public and internally authenticated
        # HTTP bodies. Completion/provisioning code may mint these namespaces
        # only after resolving server authority. The route helper and Postgres
        # funnel repeat the strip as independent defenses.
        if isinstance(self.context, dict):
            self.context = _strip_raw_repository_authority(
                {
                    key: value
                    for key, value in self.context.items()
                    if key not in _SERVER_OWNED_RAW_CREATE_CONTEXT_KEYS
                }
            )
        if isinstance(self.config_override, dict):
            self.config_override = _strip_raw_repository_authority(self.config_override)
        if self.document_path is not None or self.document_dir is not None:
            # These named a path on the agent's own filesystem, which the
            # agent copied into the workspace; it reads none any more.
            raise ValueError(
                "document_path and document_dir are no longer supported; upload "
                "the files with POST /api/uploads and pass upload_id"
            )
        if "datasource_ids" in self.model_fields_set and self.datasource_ids is None:
            raise ValueError("datasource_ids may be omitted or an array, not null")
        if self.use_datasource_defaults and "datasource_ids" in self.model_fields_set:
            raise ValueError(
                "use_datasource_defaults and datasource_ids are mutually exclusive"
            )
        return self


# Explicit allowlist: adding a future internal command field must not publish
# it to public clients. user_id remains an ignored compatibility input used by
# older Cockpit versions; admission always replaces it with the current caller.
PUBLIC_JOB_CREATE_FIELDS = (
    "description",
    "upload_id",
    "config_upload_id",
    "instructions_upload_id",
    "expert",
    "expert_based_on",
    "config_name",
    "expert_id",
    "config_override",
    "context",
    "instructions",
    "kickoff_message",
    "required_deliverables",
    "datasource_ids",
    "use_datasource_defaults",
    "execution",
    "user_id",
    "project_id",
    "priority",
    "workspace",
    "execution_lane",
    "live_session",
    "voice",
    "voice_prompt",
    "phases",
    "network_tier",
    "memory",
    "idempotency_key",
)


def _inline_local_definitions(schema: dict[str, Any]) -> dict[str, Any]:
    """Expand ``#/$defs/...`` references so the projection is self-contained.

    The projection is embedded verbatim in the OpenAPI document, where a
    ``#/$defs`` pointer would resolve against the document root and dangle.
    The nested models (the inline expert) are small and acyclic.
    """
    definitions = schema.pop("$defs", {})

    def expand(node: Any) -> Any:
        if isinstance(node, dict):
            ref = node.get("$ref")
            if isinstance(ref, str) and ref.startswith("#/$defs/"):
                target = expand(definitions[ref.removeprefix("#/$defs/")])
                rest = {key: expand(value) for key, value in node.items()}
                rest.pop("$ref")
                return {**target, **rest}
            return {key: expand(value) for key, value in node.items()}
        if isinstance(node, list):
            return [expand(value) for value in node]
        return node

    return expand(schema)


def public_job_create_schema() -> dict[str, Any]:
    """Describe accepted public inputs while keeping internal parsing intact."""
    schema = _inline_local_definitions(JobCreate.model_json_schema())
    schema["title"] = "PublicJobCreate"
    schema["description"] = (
        "Public job creation. Expert resolution, connector selection, capability "
        "and execution-lane admission remain server/deployment controlled. "
        "Caller identity and internal delegation scope are server-derived."
    )
    fields = schema["properties"]
    schema["properties"] = {key: fields[key] for key in PUBLIC_JOB_CREATE_FIELDS}
    schema["required"] = [
        key for key in schema["required"] if key in PUBLIC_JOB_CREATE_FIELDS
    ]
    for key in ("config_name", "expert_id", "user_id"):
        schema["properties"][key]["deprecated"] = True
    schema["properties"]["user_id"]["description"] = (
        "Ignored compatibility input. The authenticated caller always owns the job."
    )
    # The command uses None internally to represent absence, but its validator
    # rejects an explicitly supplied null. Do not publish a nullable wire type
    # or a null default that a client generator would send back to the server.
    datasource = schema["properties"]["datasource_ids"]
    array = next(
        branch for branch in datasource.pop("anyOf") if branch["type"] == "array"
    )
    datasource.update(array)
    datasource.pop("default", None)
    schema["not"] = {
        "required": ["datasource_ids", "use_datasource_defaults"],
        "properties": {"use_datasource_defaults": {"const": True}},
    }
    return schema


PublicJobCreateBody = Annotated[JobCreate, WithJsonSchema(public_job_create_schema())]
