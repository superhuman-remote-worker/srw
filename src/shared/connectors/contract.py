"""What a connector driver declares about itself: ``DriverSpec``.

A *driver* is the pluggable unit (``srw.postgresql/v1``,
``community.neo4j-mcp/v2``); a *connector* is one configured instance of it.
The spec depends only on the driver, never on a connector's config, so SRW can
cache it per image digest and build the capability matrix from it.

The vocabularies are plain strings so a spec round-trips through JSON as an
image label does. :func:`validate_spec` is the one place that checks them.

Design: knowledge-base/knowledge/features/connector_drivers.md, "The driver
contract".
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from typing import Any, Iterable, Literal, Mapping, get_args

#: The driver protocol SRW speaks: the envelope, not a driver's config
#: contract (``/vN`` in its name) and not its image tag.
PROTOCOL_VERSION = "1.0"
SUPPORTED_PROTOCOL_MAJORS: frozenset[int] = frozenset({1})

#: Where the driver's work runs.  ``harness`` is SRW's own process: the
#: orchestrator answers the control plane and the agent process delivers.
Plane = Literal["harness", "bind_time", "service", "in_pod"]
#: How a binding reaches its recipient.  The agent keys its materializers by
#: form, never by driver, so an image driver can only return these.
DeliveryForm = Literal[
    "env_file",
    "credential_file",
    "checkout",
    "managed_connection",
    "mcp_client",
    "knowledge_index",
    "pod_env",
    "pod_file",
    "ssh_identity",
    "lease_token",
    # A folder mounted into the workspace by SRW (the in-pod mount sidecar
    # or an rclone mount): never the agent's to materialize.
    "cloud_mount",
    # A folder SRW copies into the job's repository before it starts (the
    # project folder's checkout): the workspace clones it like any file.
    "cloud_checkout",
    # A folder the agent process reaches through explicit operations against
    # a remote descriptor SRW hands it (a Virtual Session's cloud folder,
    # features/cloud_folders_on_virtual_sessions.md): the workspace
    # configuration is the delivery, never a connector entry.
    "cloud_remote",
    # The memory a session or job was started with: SRW reads and writes it
    # for the agent (services.run_memories), never a connector entry.
    "memory",
]
CredentialKind = Literal[
    "secret_string", "file", "ssh_private_key", "oauth2", "kubeconfig"
]
CredentialDelivery = Literal["env", "file", "ssh_agent"]
CredentialUpdate = Literal["keep_if_blank", "merge", "replace"]
#: How a connector's upstream credential is handed out.  ``inline``: the
#: credential itself travels in the binding (every built-in driver today).
#: ``lease``: SRW issues a short-lived lease token instead, delivered in the
#: ``lease_token`` form, and the driver exchanges it for the credential
#: (slice C2, "The lease service").
CredentialDeliveryMode = Literal["inline", "lease"]
LiveDetach = Literal["immediate", "next_attach", "refused"]
#: What an access level lets through to the upstream: no write at all
#: (``none``), writes that land only once their owner reviewed them
#: (``reviewed``), or writes straight through (``direct``).
Writes = Literal["none", "reviewed", "direct"]
#: The executions a connector can be attached to (the envelope's
#: ``ExecutionKind``).
ExecutionKind = Literal["job", "session"]
Operation = Literal[
    "spec", "check", "bind", "revoke", "renew", "discover", "gc", "status", "reindex"
]

PLANES: tuple[str, ...] = get_args(Plane)
DELIVERY_FORMS: tuple[str, ...] = get_args(DeliveryForm)
CREDENTIAL_KINDS: tuple[str, ...] = get_args(CredentialKind)
CREDENTIAL_DELIVERIES: tuple[str, ...] = get_args(CredentialDelivery)
CREDENTIAL_UPDATES: tuple[str, ...] = get_args(CredentialUpdate)
CREDENTIAL_DELIVERY_MODES: tuple[str, ...] = get_args(CredentialDeliveryMode)
LIVE_DETACH: tuple[str, ...] = get_args(LiveDetach)
WRITES: tuple[str, ...] = get_args(Writes)
EXECUTION_KINDS: tuple[str, ...] = get_args(ExecutionKind)
OPERATIONS: tuple[str, ...] = get_args(Operation)
REQUIRED_OPERATIONS: frozenset[str] = frozenset({"spec", "check", "bind", "revoke"})
OPTIONAL_OPERATIONS: frozenset[str] = frozenset(OPERATIONS) - REQUIRED_OPERATIONS
#: Workspace backends, as ``shared.workspace_contract`` names them.
WORKSPACE_BACKENDS: frozenset[str] = frozenset({"sandbox", "vm", "virtual", "none"})

#: ``<namespace>.<driver>/v<major>``; the namespace has at least one label.
#: Plain enough to mean the same in Python and ECMA-262 (JSON Schema).
DRIVER_NAME_PATTERN = r"^[a-z][a-z0-9-]*(?:\.[a-z][a-z0-9-]*)+/v[1-9][0-9]*$"
_DRIVER_NAME = re.compile(DRIVER_NAME_PATTERN)
_PROTOCOL = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
_EGRESS_PROTOCOLS = frozenset({"tcp", "udp"})
_FIELD_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
#: Fields a connector read already carries: the datasource row's columns and
#: what the API adds to it. A slot's ``names_field`` may not shadow one.
RESERVED_READ_FIELDS: frozenset[str] = frozenset(
    {
        "id",
        "name",
        "description",
        "type",
        "connection_url",
        "connection_url_redacted",
        "credentials",
        "cli_hint",
        "default_branch",
        "config",
        "job_id",
        "project_id",
        "created_by",
        "created_at",
        "updated_at",
        "is_global",
        "read_only",
        "scope_mode",
        "auto_attach",
        "policy_revision",
        "project_ids",
        "project_count",
        "project_read_only",
        "project_access",
        "access",
        "default_selected",
        "unavailable",
    }
)


@dataclass(frozen=True, slots=True)
class AccessLevel:
    """One access level a connector of this driver can be bound at.

    ``enforced_by`` names the mechanism that makes the level true, in one
    line; ``advisory`` marks a level that is only told to the agent.
    ``tools`` lists the built-in tools the level binds, or ``"*"`` for tools
    discovered at runtime.  Across connectors of one category the highest
    ``rank`` wins.

    ``writes``, when set, says what the level lets through to the upstream
    (:data:`Writes`).  A driver whose levels all set it is *strict*
    (:func:`strict_access`): a read-only binding takes a level that writes
    nothing or none at all, and a level it does not offer is refused
    rather than floored. Unset (every driver before the main cloud's
    folders) keeps the older rule.
    """

    id: str
    rank: int
    enforced_by: str
    tools: tuple[str, ...] | Literal["*"] = ()
    advisory: bool = False
    writes: Writes | None = None


@dataclass(frozen=True, slots=True)
class CredentialSlot:
    """A named part of a connector's credentials object.

    ``schema`` is a JSON Schema for the keys the slot owns; secret values carry
    ``"writeOnly": true``.  ``access_levels`` lists the levels that need it
    (empty: every level).  ``delivery`` is how the credential reaches the
    workspace (an environment file, a file, or a key in its ssh-agent), or
    ``None`` when it never does (SRW or the agent process holds it).  ``update`` is
    how an edit treats the stored value: a blank edit keeps it, a merge adds
    keys, a replace swaps the whole object.  ``names_field``, when set, is the
    field a connector read shows the slot's key names under (never their
    values), so an editor can tell what a merge adds to.  It needs the slot's
    value to be an object, and may not shadow a field the read already has.
    """

    name: str
    kind: CredentialKind
    schema: Mapping[str, Any]
    required: bool = False
    rotatable: bool = False
    access_levels: tuple[str, ...] = ()
    delivery: CredentialDelivery | None = None
    update: CredentialUpdate = "keep_if_blank"
    names_field: str | None = None


@dataclass(frozen=True, slots=True)
class EgressRule:
    """A destination the driver's own pod connects to.

    ``host`` is a literal host, a CIDR, or ``${config.<key>}``; ports may be
    ``${config.<key>}`` too.
    """

    host: str
    ports: tuple[int | str, ...]
    protocol: Literal["tcp", "udp"] = "tcp"


#: Who calls a service driver's pod: the agent process (``harness``: managed
#: MCP) or the bound workspace (``workspace``: the git and HTTP swaps).
ServiceCaller = Literal["harness", "workspace"]
SERVICE_CALLERS: tuple[str, ...] = get_args(ServiceCaller)
#: The one named port every service driver pod listens on; static rules in
#: the chart open exactly this name into the driver namespace.
SERVICE_PORT_NAME = "srw-driver"


@dataclass(frozen=True, slots=True)
class ServiceSpec:
    """How a service-plane driver's pod is run (connector drivers D5).

    ``instancing`` is ``per_execution`` when the driver keeps per-caller state
    or hands out handles only one caller understands.  ``port`` is the
    container port served under the fixed name ``srw-driver``; ``callers``
    say who reaches it (agent pods, or each binding's own workspace).
    ``resources`` are Kubernetes ``requests``/``limits``, capped by the
    installation.  ``mcp`` carries the managed-MCP block (transport, port,
    path, protocol, stdio mode, limits, tool pinning) for MCP server images.
    ``tls``: the pod serves its port over TLS with a certificate SRW's
    driver certificate authority signs for its Service names (the git swap
    driver, C3); its callers trust that authority for the driver's URL only.
    ``idle_seconds``: how long a pod without bindings keeps running at
    least, where the installation's idle time is shorter (a driver whose
    first use waits for a cold pod).
    ``standing``: the pod runs for as long as its connector exists, bindings
    or not (a phone line's pod must be up before any call arrives); it never
    idles and counts against the installation's cap like any other pod.
    """

    instancing: Literal["shared", "per_execution"] = "shared"
    resources: Mapping[str, Any] = field(default_factory=dict)
    start_seconds: int = 30
    mcp: Mapping[str, Any] | None = None
    port: int = 8080
    callers: tuple[ServiceCaller, ...] = ("workspace",)
    tls: bool = False
    idle_seconds: int | None = None
    standing: bool = False


@dataclass(frozen=True, slots=True)
class DriverSpec:
    """Everything SRW knows about a driver without running a connector.

    ``legacy_type`` is the ``datasources.type`` a built-in driver serves
    (``None`` for drivers with no datasource row).  ``config_schema`` is JSON
    Schema 2020-12: choices are a ``oneOf`` whose branches carry one ``const``
    discriminator, and UI hints use ``x-srw-*`` keys.

    ``legacy_connection_url`` is for built-in drivers only: whether their
    datasource row's ``connection_url`` column is required, optional or
    unused.  It is storage, not contract: an image driver keeps everything in
    ``config`` (D3 maps the column to a driver-owned config key), and the
    request envelope has no slot for it.

    The behaviour flags replace type checks outside the driver:
    ``publishable`` (may be made public), ``forced_read_only``,
    ``live_attach``, ``live_detach``, ``delete_while_attached``,
    ``max_per_execution``, ``needs_knowledge_profile``, ``deployment_gate``
    (an installation switch that must be on) and
    ``holds_upstream_credentials``.  ``service`` is set for service-plane
    drivers only.

    ``executions`` names what a connector of the driver can be attached to:
    jobs, sessions or both (a cloud folder mounts into sessions only).
    ``user_creatable`` is ``False`` for a driver whose connectors only SRW
    creates, for what it provisions itself (a project's cloud folder): the
    API refuses to create one and no catalogue offers it.

    ``credential_delivery`` is ``lease`` for a driver whose upstream
    credential never reaches the workspace: SRW issues one lease per
    workspace-owning execution and delivers its token in the
    ``lease_token`` form (which such a driver must list, and no other may).
    ``harness_credentials`` names the credential slots such a binding still
    carries to the agent process, never the workspace: the git swap
    driver's forge token, which the pull-request tools call the forge API
    with (owner, 2026-10-07: what the harness holds is not a target). Empty
    for every other lease driver, whose binding carries the lease only.
    """

    name: str
    title: str
    plane: Plane
    delivery_forms: tuple[DeliveryForm, ...]
    config_schema: Mapping[str, Any]
    access_levels: tuple[AccessLevel, ...]
    supported_backends: frozenset[str]
    workspace_requirements: str
    protocol_version: str = PROTOCOL_VERSION
    #: The plane per delivery form where a driver's forms run in different
    #: ones (a cloud folder: mounted by the in-pod sidecar for a Container,
    #: reached from the agent process for a Virtual Session). A form it does
    #: not name runs on ``plane``; :meth:`plane_for` answers for every form.
    form_planes: Mapping[str, Plane] = field(default_factory=dict)
    legacy_type: str | None = None
    guide_topic: str | None = None
    credential_slots: tuple[CredentialSlot, ...] = ()
    legacy_connection_url: Literal["required", "optional", "forbidden"] = "forbidden"
    default_access: str | None = None
    tool_category: str | None = None
    operations: tuple[Operation, ...] = ()
    egress: tuple[EgressRule, ...] = ()
    needs_dns: str | None = None
    publishable: bool = True
    forced_read_only: bool = False
    live_attach: bool = True
    live_detach: LiveDetach = "immediate"
    delete_while_attached: bool = True
    max_per_execution: int | None = None
    needs_knowledge_profile: bool = False
    deployment_gate: str | None = None
    holds_upstream_credentials: bool = False
    service: ServiceSpec | None = None
    credential_delivery: CredentialDeliveryMode = "inline"
    harness_credentials: tuple[str, ...] = ()
    executions: tuple[ExecutionKind, ...] = EXECUTION_KINDS
    user_creatable: bool = True
    #: A live driver: its connector receives live sessions (a phone line).
    #: A live job's session names a connector of such a driver
    #: (live_session_jobs §2); the cockpit offers its connectors to live
    #: automations. Its pod is standing and called by the agent process.
    live: bool = False

    def plane_for(self, form: str) -> Plane:
        """Where the driver's work for ``form`` runs (``plane`` unless
        ``form_planes`` names the form)."""
        return self.form_planes.get(form, self.plane)

    def access_level(self, level_id: str) -> AccessLevel | None:
        return next(
            (level for level in self.access_levels if level.id == level_id), None
        )

    def ranked_access_ids(self) -> tuple[str, ...]:
        """Access level ids from the lowest rank to the highest."""
        return tuple(
            level.id for level in sorted(self.access_levels, key=lambda lv: lv.rank)
        )


def connector_read_only(row: Mapping[str, Any]) -> bool:
    """The read-only tag the connector's creator set on it (decisions 31, 32).

    Its ``read_only`` when set; a public connector whose creator never chose
    a mode is read-only. The tag only decides which tools SRW gives the
    agent: what the credential allows is still the credential's business.
    """
    read_only = row.get("read_only")
    if read_only is None:
        return bool(row.get("is_global"))
    return read_only is True


#: :func:`connector_read_only` in SQL, on ``d`` (a ``datasources`` row).
CONNECTOR_READ_ONLY_SQL = (
    "(d.read_only IS TRUE OR (d.is_global AND d.read_only IS NULL))"
)


def bound_read_only(row: Mapping[str, Any]) -> bool:
    """Whether an execution binds a resolved connector row read-only.

    The stricter of the row's project link (``project_read_only``) and its
    creator's tag (:func:`connector_read_only`): neither lifts the other,
    for the owner and every other user of the connector alike. The agent
    then gets the read-only tools only; no per-run choice widens it.
    """
    return bool(row.get("project_read_only")) or connector_read_only(row)


def strict_access(spec: DriverSpec) -> bool:
    """Whether every level of ``spec`` says what it lets through (``writes``).

    Such a driver binds read-only only at a level that writes nothing, and
    never maps a level it does not offer onto another one
    (:func:`strict_access_resolution`).
    """
    return bool(spec.access_levels) and all(
        level.writes is not None for level in spec.access_levels
    )


#: Why :func:`access_resolution` (or :func:`resolve_access`) binds no level,
#: as closed codes. ``read_only_unavailable``: the binding is read-only and
#: no offered level writes nothing; ``level_not_offered``: the level asked
#: for (or the driver's default) is not offered; ``no_level_offered``: the
#: driver offers this connector no level at all here; ``above_ceiling``: the
#: level is offered, but above the most this binding may have (a
#: :func:`resolve_access` ceiling, or a read-only binding).
ACCESS_REFUSALS: tuple[str, ...] = (
    "read_only_unavailable",
    "level_not_offered",
    "no_level_offered",
    "above_ceiling",
)

#: Where :func:`resolve_access` took a strict driver's level from
#: (``AccessResolution.origin``): ``explicit``, the level the execution asked
#: for; ``materialized``, the level an execution stored when it was created,
#: asked for again; ``link_default``, the project link's default
#: (``project_datasources.access``); ``config``, the connector config's
#: ``access``; ``driver_default``, the driver's default, else its highest
#: offered level; ``clamped``, a default lowered to the highest level allowed
#: below it. A default is only ever lowered, and a level asked for is never
#: changed: it binds as asked or is refused.
ACCESS_ORIGINS: tuple[str, ...] = (
    "explicit",
    "materialized",
    "link_default",
    "config",
    "driver_default",
    "clamped",
)


@dataclass(frozen=True, slots=True)
class AccessResolution:
    """The level a binding gets, or, refused, why it gets none.

    ``level`` is ``None`` both for a driver with no access levels at all
    (env and file delivery: nothing to refuse, ``code`` unset) and for a
    refusal, whose ``code`` is one of :data:`ACCESS_REFUSALS` and whose
    ``reason`` is a line a person can read.

    ``origin`` is set by :func:`resolve_access` for a strict driver's level
    (one of :data:`ACCESS_ORIGINS`); a ``clamped`` level's ``reason`` says
    what it was lowered from. :func:`access_resolution` leaves it unset.
    """

    level: str | None
    code: str | None = None
    reason: str | None = None
    origin: str | None = None

    @property
    def refused(self) -> bool:
        return self.code is not None


@dataclass(frozen=True, slots=True)
class AccessContext:
    """What a binding is made for, as far as a driver's offered levels
    depend on it (``SupportsOfferedAccess`` in the orchestrator).

    ``workspace_backend`` is the execution's workspace tier (``None``: any
    tier). ``officer`` marks a project officer's session, and
    ``protected_mode_enabled`` the installation's protected-cloud switch: a
    driver whose reviewed level needs the protected review lane offers it
    only where both allow it.

    ``execution`` is what the connector is attached to (``job`` or
    ``session``; ``None``: either), for a driver that delivers differently
    to each. ``main_cloud_backend`` is the main-cloud provider the
    execution's folders live on (``None``: any), for a connector whose
    folder SRW creates per execution and so names no provider itself.
    """

    workspace_backend: str | None = None
    officer: bool = False
    protected_mode_enabled: bool = True
    execution: ExecutionKind | None = None
    main_cloud_backend: str | None = None


def access_resolution(
    entry: Mapping[str, Any],
    spec: DriverSpec,
    *,
    offered: Iterable[str] | None = None,
    requested: str | None = None,
) -> AccessResolution:
    """The access level a delivered entry binds at, from the driver's levels.

    The one rule for the agent (a binding's ``access``) and SRW (the level a
    credential lease is issued at, the level a cloud folder mounts at).
    ``offered`` narrows the spec's levels to the ones a driver offers this
    connector here (``SupportsOfferedAccess`` in the orchestrator); ``None``
    offers them all, and narrowing to none is refused. ``requested`` is a
    level the caller asks for, in place of the one the config names.

    A read-only entry is one whose ``project_read_only`` is set, which the
    orchestrator's payload sets to :func:`bound_read_only` of its row.
    Otherwise the level asked for, else the one the connector's config names
    (a driver whose config has an ``access`` property, such as email), else
    the driver's default, else its highest. A :func:`strict_access` driver
    takes :func:`strict_access_resolution`; any other keeps the older rule,
    which clamps a read-only entry to the lowest level and fails closed to
    the lowest for a name it does not offer.
    """
    levels = _offered_levels(spec, offered)
    if isinstance(levels, AccessResolution):
        return levels
    if strict_access(spec):
        return strict_access_resolution(entry, spec, levels, requested=requested)
    if entry.get("project_read_only", False):
        return AccessResolution(levels[0])
    wanted = _wanted_level(entry, spec, levels, requested)
    return AccessResolution(wanted if wanted in levels else levels[0])


def strict_access_resolution(
    entry: Mapping[str, Any],
    spec: DriverSpec,
    levels: tuple[str, ...],
    *,
    requested: str | None = None,
) -> AccessResolution:
    """The strict rule, over ``levels`` (the offered level ids, lowest rank
    first; not empty).

    A read-only entry binds at the lowest offered level that writes nothing,
    and is refused where none is offered. Any other binds at the level
    asked for, else its config's, else the driver's default, else its
    highest offered, and is refused when that level is not offered: never
    mapped onto another one.
    """
    if entry.get("project_read_only", False):
        floor = next(
            (
                level
                for level in levels
                if (declared := spec.access_level(level)) is not None
                and declared.writes == "none"
            ),
            None,
        )
        if floor is None:
            return AccessResolution(
                None,
                "read_only_unavailable",
                f"{spec.title} cannot bind this connector read-only here: "
                f"every level it offers ({', '.join(levels)}) lets writes through",
            )
        return AccessResolution(floor)
    wanted = _wanted_level(entry, spec, levels, requested)
    if wanted in levels:
        return AccessResolution(wanted)
    return AccessResolution(
        None,
        "level_not_offered",
        f"{spec.title} does not offer the access level {wanted!r} here "
        f"(offered: {', '.join(levels)})",
    )


def _offered_levels(
    spec: DriverSpec, offered: Iterable[str] | None
) -> tuple[str, ...] | AccessResolution:
    """The spec's level ids ``offered`` keeps, lowest rank first, or the
    resolution when none is left (a refusal, or no level for a driver that
    has none)."""
    levels = spec.ranked_access_ids()
    if offered is not None:
        narrowed = frozenset(offered)
        levels = tuple(level for level in levels if level in narrowed)
        if not levels and spec.access_levels:
            return AccessResolution(
                None,
                "no_level_offered",
                f"{spec.title} offers this connector no access level here",
            )
    if not levels:
        return AccessResolution(None)
    return levels


def _config_level(entry: Mapping[str, Any], spec: DriverSpec) -> Any:
    """The level the connector's config names, where its schema has an
    ``access`` property (email), else ``None``."""
    properties = spec.config_schema.get("properties")
    if not (isinstance(properties, Mapping) and "access" in properties):
        return None
    config = entry.get("config")
    return config.get("access") if isinstance(config, Mapping) else None


def _wanted_level(
    entry: Mapping[str, Any],
    spec: DriverSpec,
    levels: tuple[str, ...],
    requested: str | None,
) -> Any:
    """The level asked for, else the config's, else the default or the
    highest offered (the config's only where its schema has ``access``)."""
    wanted: Any = requested
    if wanted is None:
        wanted = _config_level(entry, spec)
    if wanted is None:
        wanted = spec.default_access or levels[-1]
    return wanted


def read_only_ceiling(spec: DriverSpec) -> str | None:
    """The highest level of a :func:`strict_access` spec that writes
    nothing: the ceiling of a binding that may only read (a viewer's
    folder), or ``None`` when the spec has none or is not strict."""
    if not strict_access(spec):
        return None
    floor = [
        level.id
        for level in sorted(spec.access_levels, key=lambda lv: lv.rank)
        if level.writes == "none"
    ]
    return floor[-1] if floor else None


def resolve_access(
    entry: Mapping[str, Any],
    spec: DriverSpec,
    *,
    offered: Iterable[str] | None = None,
    requested: str | None = None,
    requested_origin: Literal["explicit", "materialized"] = "explicit",
    link_default: str | None = None,
    ceiling: str | None = None,
) -> AccessResolution:
    """The level an execution binds a connector at: what it asked for, else
    its defaults, within what is offered and allowed here.

    The strict rule (:func:`strict_access_resolution`) with the inputs an
    execution's choice brings: ``requested`` is the level the execution asks
    for (``requested_origin`` says whether it was chosen now or stored at
    creation), ``link_default`` the project link's default level, and
    ``ceiling`` the highest level this binding may have (a project viewer's
    folder: :func:`read_only_ceiling`); ``offered`` is the driver's narrowed
    set, as for :func:`access_resolution`.

    * A level asked for binds as asked when it is allowed, and is refused
      otherwise (``above_ceiling`` when offered but above the ceiling or a
      read-only binding, ``level_not_offered`` when not offered): it is
      never changed.
    * Otherwise the link's default, else the config's, else the driver's
      default, else the highest offered level. One that is not allowed is
      lowered to the highest allowed level below it (``origin`` ``clamped``)
      and refused when there is none; a default is never raised. A
      read-only binding takes the strict rule's level, the lowest that
      writes nothing.

    A driver that is not :func:`strict_access` has no per-link level or
    ceiling: it keeps :func:`access_resolution`'s rule exactly, ``origin``
    unset.
    """
    if not strict_access(spec):
        return access_resolution(entry, spec, offered=offered, requested=requested)
    levels = _offered_levels(spec, offered)
    if isinstance(levels, AccessResolution):
        return levels
    rank = {level.id: level.rank for level in spec.access_levels}
    cap = rank.get(ceiling, -1) if ceiling is not None else None
    capped = tuple(level for level in levels if cap is None or rank[level] <= cap)
    read_only = bool(entry.get("project_read_only", False))
    allowed = tuple(
        level
        for level in capped
        if not read_only
        or (
            (declared := spec.access_level(level)) is not None
            and declared.writes == "none"
        )
    )
    most = allowed[-1] if allowed else None
    if requested is not None:
        if requested in allowed:
            return AccessResolution(requested, origin=requested_origin)
        if requested in levels:
            return AccessResolution(
                None,
                "above_ceiling",
                f"{spec.title} binds this connector at most at "
                f"{most or 'no level'} here; {requested!r} is above it",
            )
        return strict_access_resolution({}, spec, levels, requested=requested)
    if link_default is not None:
        wanted, origin = link_default, "link_default"
    elif (configured := _config_level(entry, spec)) is not None:
        wanted, origin = configured, "config"
    else:
        wanted, origin = spec.default_access or levels[-1], "driver_default"
    if read_only and capped:
        resolved = strict_access_resolution(entry, spec, capped)
        if resolved.refused or resolved.level == wanted:
            return replace(resolved, origin=None if resolved.refused else origin)
        return _clamped(resolved.level, wanted)
    if wanted in allowed:
        return AccessResolution(wanted, origin=origin)
    if wanted not in rank:
        return strict_access_resolution({}, spec, levels, requested=wanted)
    below = [level for level in allowed if rank[level] < rank[wanted]]
    if below:
        return _clamped(below[-1], wanted)
    if any(rank[level] <= rank[wanted] for level in levels):
        # Offered at or below the default, but every such level is above
        # what this binding may have.
        return AccessResolution(
            None,
            "read_only_unavailable" if read_only else "above_ceiling",
            f"{spec.title} offers this connector no level here at or below "
            f"{most or 'its ceiling'}"
            if not read_only
            else f"{spec.title} cannot bind this connector read-only here",
        )
    return AccessResolution(
        None,
        "level_not_offered",
        f"{spec.title} does not offer the access level {wanted!r} or any "
        f"level below it here (offered: {', '.join(levels)})",
    )


def _clamped(level: str | None, wanted: Any) -> AccessResolution:
    return AccessResolution(
        level,
        reason=f"the default {wanted!r} is not allowed here; lowered to {level!r}",
        origin="clamped",
    )


def effective_access(
    entry: Mapping[str, Any],
    spec: DriverSpec,
    *,
    offered: Iterable[str] | None = None,
    requested: str | None = None,
) -> str | None:
    """The level :func:`access_resolution` binds, or ``None``: no level, or
    a refusal (whose reason :func:`access_resolution` carries). A caller
    that gets ``None`` delivers nothing at a level."""
    return access_resolution(entry, spec, offered=offered, requested=requested).level


def protocol_major(version: str) -> int | None:
    """The major of a ``MAJOR.MINOR`` protocol version, or ``None`` if malformed."""
    match = _PROTOCOL.fullmatch(version or "")
    return int(match.group(1)) if match else None


def protocol_supported(version: str) -> bool:
    return protocol_major(version) in SUPPORTED_PROTOCOL_MAJORS


def validate_driver_name(name: str) -> list[str]:
    if not isinstance(name, str) or not _DRIVER_NAME.fullmatch(name):
        return [f"driver name {name!r} is not '<namespace>.<driver>/v<major>'"]
    return []


def validate_spec(spec: DriverSpec) -> list[str]:
    """Every problem with ``spec``, as human-readable lines (empty when valid)."""
    problems = validate_driver_name(spec.name)
    if not spec.title:
        problems.append("title is required")
    if not protocol_supported(spec.protocol_version):
        problems.append(f"protocol_version {spec.protocol_version!r} is not supported")
    if spec.plane not in PLANES:
        problems.append(f"plane {spec.plane!r} is not one of {PLANES}")
    if not spec.delivery_forms:
        problems.append("delivery_forms is empty")
    problems += [
        f"delivery form {form!r} is not one of {DELIVERY_FORMS}"
        for form in spec.delivery_forms
        if form not in DELIVERY_FORMS
    ]
    if not isinstance(spec.form_planes, Mapping):
        problems.append("form_planes is a mapping of delivery form to plane")
    else:
        problems += [
            f"form_planes names {form!r}, which is not one of the driver's forms"
            for form in spec.form_planes
            if form not in spec.delivery_forms
        ]
        problems += [
            f"form_planes[{form!r}] = {plane!r} is not one of {PLANES}"
            for form, plane in spec.form_planes.items()
            if plane not in PLANES
        ]
    if not isinstance(spec.config_schema, Mapping) or (
        spec.config_schema.get("type") != "object"
    ):
        problems.append("config_schema must be an object schema")
    problems += [
        f"operation {op!r} is not an optional operation"
        for op in spec.operations
        if op not in OPTIONAL_OPERATIONS
    ]
    unknown_backends = sorted(set(spec.supported_backends) - WORKSPACE_BACKENDS)
    if unknown_backends:
        problems.append(f"unknown workspace backends {unknown_backends}")
    if spec.legacy_connection_url not in ("required", "optional", "forbidden"):
        problems.append(
            f"legacy_connection_url {spec.legacy_connection_url!r} is invalid"
        )
    elif spec.legacy_type is None and spec.legacy_connection_url != "forbidden":
        problems.append("only a built-in datasource driver has a connection_url column")
    if spec.live_detach not in LIVE_DETACH:
        problems.append(f"live_detach {spec.live_detach!r} is not one of {LIVE_DETACH}")
    if spec.max_per_execution is not None and spec.max_per_execution < 1:
        problems.append("max_per_execution must be positive")
    if (
        not spec.executions
        or len(set(spec.executions)) != len(spec.executions)
        or set(spec.executions) - set(EXECUTION_KINDS)
    ):
        problems.append(
            f"executions {spec.executions!r} must name each of {EXECUTION_KINDS} "
            "at most once, and at least one"
        )
    if not isinstance(spec.user_creatable, bool):
        problems.append("user_creatable is a boolean")
    elif not spec.user_creatable and spec.legacy_type is None:
        problems.append("only a driver with a datasource row is created by SRW alone")
    if spec.credential_delivery not in CREDENTIAL_DELIVERY_MODES:
        problems.append(
            f"credential_delivery {spec.credential_delivery!r} is not one of "
            f"{CREDENTIAL_DELIVERY_MODES}"
        )
    elif (spec.credential_delivery == "lease") != (
        "lease_token" in spec.delivery_forms or managed_mcp_driver(spec)
    ):
        problems.append(
            "a driver delivers in the lease_token form exactly when its "
            "credential_delivery is 'lease' (a managed MCP driver's lease is "
            "its client's bearer token instead)"
        )
    if spec.harness_credentials:
        slots = {slot.name for slot in spec.credential_slots}
        if spec.credential_delivery != "lease":
            problems.append("only a lease driver names harness_credentials")
        problems += [
            f"harness credential {name!r} is not a credential slot"
            for name in spec.harness_credentials
            if name not in slots
        ]
    problems += _access_problems(spec)
    problems += _slot_problems(spec)
    if (spec.service is not None) != (spec.plane == "service"):
        problems.append("service is set exactly when plane is 'service'")
    elif spec.service is not None:
        service = spec.service
        if service.instancing not in ("shared", "per_execution"):
            problems.append(f"instancing {service.instancing!r} is invalid")
        if (
            isinstance(service.port, bool)
            or not isinstance(service.port, int)
            or not 1 <= service.port <= 65535
        ):
            problems.append(f"service port {service.port!r} is not a port")
        if not service.callers or set(service.callers) - set(SERVICE_CALLERS):
            problems.append(
                f"service callers {service.callers!r} must be a non-empty subset "
                f"of {SERVICE_CALLERS}"
            )
        if not isinstance(service.tls, bool):
            problems.append("service tls is a boolean")
        if service.idle_seconds is not None and (
            isinstance(service.idle_seconds, bool)
            or not isinstance(service.idle_seconds, int)
            or service.idle_seconds < 1
        ):
            problems.append("service idle_seconds is a positive number of seconds")
        if not isinstance(service.standing, bool):
            problems.append("service standing is a boolean")
        elif service.standing and service.idle_seconds is not None:
            problems.append("a standing service pod never idles: no idle_seconds")
        if service.mcp is not None:
            problems += _managed_mcp_problems(spec)
    if not isinstance(spec.live, bool):
        problems.append("live is a boolean")
    elif spec.live:
        problems += _live_problems(spec)
    for rule in spec.egress:
        if not rule.host or not rule.ports:
            problems.append("an egress rule needs a host and at least one port")
        if rule.protocol not in _EGRESS_PROTOCOLS:
            problems.append(f"egress protocol {rule.protocol!r} is invalid")
    return problems


def managed_mcp_driver(spec: DriverSpec) -> bool:
    """Whether ``spec`` is a managed MCP driver: a service driver with an
    ``mcp`` block whose client is the agent process (D5a)."""
    return bool(
        spec.service is not None
        and spec.service.mcp is not None
        and "mcp_client" in spec.delivery_forms
    )


def _live_problems(spec: DriverSpec) -> list[str]:
    """A live driver's pod holds sessions that arrive at any time, and only
    the job's agent process (its voice subagent) reaches it, by lease."""
    problems: list[str] = []
    service = spec.service
    if service is None or not service.standing:
        problems.append("a live driver runs a standing service pod")
    elif tuple(service.callers) != ("harness",):
        problems.append("a live driver's pod is called by the agent process only")
    if spec.credential_delivery != "lease":
        problems.append("a live driver delivers by lease")
    return problems


def _managed_mcp_problems(spec: DriverSpec) -> list[str]:
    """A managed MCP driver: the agent process is the client, through the
    front, with a lease token as its bearer; never the workspace."""
    from .mcp import mcp_problems

    service = spec.service
    problems = mcp_problems(
        service.mcp,
        access_levels=[level.id for level in spec.access_levels],
        front_port=service.port,
    )
    if tuple(service.callers) != ("harness",):
        problems.append("a managed MCP server is called by the agent process only")
    if spec.delivery_forms != ("mcp_client",):
        problems.append("a managed MCP driver delivers in the mcp_client form only")
    if spec.credential_delivery != "lease":
        problems.append(
            "a managed MCP driver delivers by lease: the front authenticates "
            "each call with the caller's lease token"
        )
    return problems


def _access_problems(spec: DriverSpec) -> list[str]:
    problems: list[str] = []
    ids = [level.id for level in spec.access_levels]
    if len(ids) != len(set(ids)):
        problems.append("access level ids are not unique")
    ranks = [level.rank for level in spec.access_levels]
    if len(ranks) != len(set(ranks)):
        problems.append("access level ranks are not unique")
    for level in spec.access_levels:
        if not level.enforced_by:
            problems.append(f"access level {level.id!r} has no enforced_by line")
        if level.tools != "*" and not isinstance(level.tools, tuple):
            problems.append(f"access level {level.id!r} tools must be a tuple or '*'")
        if level.writes is not None and level.writes not in WRITES:
            problems.append(
                f"access level {level.id!r} writes {level.writes!r} is not one of "
                f"{WRITES}"
            )
    declared = [level.id for level in spec.access_levels if level.writes is not None]
    if declared and len(declared) != len(ids):
        # Half a strict driver would bind its undeclared levels by the older
        # rule and its declared ones by the strict one.
        problems.append(
            "access level writes is declared on some levels but not all: "
            f"{sorted(set(ids) - set(declared))} lack it"
        )
    if spec.default_access is not None and spec.default_access not in ids:
        problems.append(f"default_access {spec.default_access!r} is not a level")
    if spec.tool_category and not spec.access_levels:
        problems.append("a tool category needs access levels that bind tools")
    return problems


def _slot_problems(spec: DriverSpec) -> list[str]:
    problems: list[str] = []
    names = [slot.name for slot in spec.credential_slots]
    if len(names) != len(set(names)):
        problems.append("credential slot names are not unique")
    level_ids = {level.id for level in spec.access_levels}
    for slot in spec.credential_slots:
        if slot.kind not in CREDENTIAL_KINDS:
            problems.append(f"slot {slot.name!r} kind {slot.kind!r} is invalid")
        if slot.delivery is not None and slot.delivery not in CREDENTIAL_DELIVERIES:
            problems.append(f"slot {slot.name!r} delivery {slot.delivery!r} is invalid")
        if slot.update not in CREDENTIAL_UPDATES:
            problems.append(f"slot {slot.name!r} update {slot.update!r} is invalid")
        if not isinstance(slot.schema, Mapping):
            problems.append(f"slot {slot.name!r} schema must be an object")
        if slot.names_field is not None:
            problems += _names_field_problems(slot)
        unknown = sorted(set(slot.access_levels) - level_ids)
        if unknown:
            problems.append(f"slot {slot.name!r} names unknown access levels {unknown}")
    fields = [slot.names_field for slot in spec.credential_slots if slot.names_field]
    if len(fields) != len(set(fields)):
        problems.append("credential slot names_field values are not unique")
    return problems


def _names_field_problems(slot: CredentialSlot) -> list[str]:
    """A names field shows the keys of an object-valued slot, nowhere else."""
    problems: list[str] = []
    field_name = slot.names_field or ""
    if not _FIELD_NAME.fullmatch(field_name):
        problems.append(f"slot {slot.name!r} names_field is not a field name")
    elif field_name in RESERVED_READ_FIELDS:
        problems.append(
            f"slot {slot.name!r} names_field {field_name!r} is a connector read field"
        )
    schema = slot.schema if isinstance(slot.schema, Mapping) else {}
    properties = schema.get("properties")
    value = properties.get(slot.name) if isinstance(properties, Mapping) else None
    if (
        schema.get("type") != "object"
        or not isinstance(value, Mapping)
        or value.get("type") != "object"
    ):
        problems.append(
            f"slot {slot.name!r} names_field needs an object-typed "
            f"{slot.name!r} in the slot schema"
        )
    return problems
