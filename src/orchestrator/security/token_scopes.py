"""Personal access token (PAT) action scopes: the route policy and its check.

A PAT (``Authorization: Bearer ak_…``) carries a list of action scopes from the
closed vocabulary in ``orchestrator.schemas.tokens.VALID_PAT_SCOPES``. This
module decides which scope each route needs and refuses a PAT that lacks it.
Every other credential — the ``srw_session`` cookie, a Keycloak Bearer, a
legacy ``srw_…`` MCP token (``''``/``user``/``all``/``project:<uuid>``) and the
MCP server's forwarded headers — is governed by role and row visibility alone
and is never checked here.

Why a table instead of a per-route decorator: handlers resolve their caller
inline (``await require_approved_user(request, db)``), not through dependency
injection, so a per-route check could only ever be opt-in — and an opt-in check
leaves every route nobody annotated at the owner's full reach, which is the
defect this module closes. Instead the PAT resolver
(``security.auth._resolve_pat``) looks the matched route's template up here on
every PAT request. A route no rule covers refuses PATs, and
``tests/test_pat_scope_policy.py`` fails until it is classified; the endpoint
inventory records each route's decision in its ``pat=`` column.

The mapping follows the vocabulary the Cockpit advertises
(knowledge-base/knowledge/features/auth_bff_and_api_tokens.md §3.3): a family
of routes has a ``:read`` scope for GET/HEAD/OPTIONS and a ``:write`` scope for
everything else — unless the route's effect says otherwise: a GET that mints
a credential or writes is gated as that write (:data:`READS_THAT_WRITE`).
One route has a scope of its own, ``live:start``: the page that starts a talk
needs no right to change jobs, and ``jobs:write`` does not open it.
Surfaces outside jobs/chat/knowledge need ``admin``, which is also a superset
of every other scope. Internal agent routes, credential management (SRW API
keys, MCP tokens, SSH keys — the short-lived SSH attach exchange aside),
browser-only surfaces and WebSockets refuse PATs outright.

A token can also be limited to chosen knowledge bases: ``knowledge:read:<id>``
or ``knowledge:write:<id>`` (which includes reading) instead of the general
scope. It opens the ``/api/knowledge`` routes, and of those with an id in the
path only its own; the two that reach several bases (:data:`KNOWLEDGE_MANY`)
ask :func:`knowledge_limits`. No other route knows these scopes, so the token
opens nothing else, and a server from before them refuses it everywhere.

Manifests are the one catalog surface a token without ``admin`` may write.
Validating, previewing and exporting a manifest are POST-shaped reads
(``jobs:read``). Applying one and deleting a stored resource need
``resources:write``; what the caller may write is then decided by role
(``services.manifest_authority``), as for a Cockpit session. Two effects of an
apply are larger than "change configuration" and need a second scope, which
the service checks because only the request's content shows them
(:data:`CONTENT_SCOPES`, ``services.manifest_resources``): a ``kind: Job``
document starts work (``jobs:write``), and a ``kind: Project`` document or the
delete of a Project resource creates, changes or removes a project
(``projects:write``).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from fastapi import HTTPException

from orchestrator.schemas.tokens import VALID_PAT_SCOPES, knowledge_limit

PAT_AUTH_METHOD = "pat"
ADMIN_SCOPE = "admin"
INSUFFICIENT_SCOPE = "Insufficient token scope"

#: Route decisions that are not a scope. ``ANY`` admits a PAT holding at least
#: one scope (identity introspection); ``REFUSED`` admits no PAT; ``UNMAPPED``
#: is the deny-by-default answer for a route no rule covers.
ANY = "any"
REFUSED = "refused"
UNMAPPED = "unmapped"

_READ_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


@dataclass(frozen=True)
class _Family:
    """A read scope for safe methods and a write scope for the rest."""

    read: str
    write: str


_JOBS = _Family("jobs:read", "jobs:write")
_CHAT = _Family("chat:read", "chat:write")
_KNOWLEDGE = _Family("knowledge:read", "knowledge:write")
_MEMORY = _Family("memory:read", "memory:write")
# A search uses POST and needs only read access.
_KNOWLEDGE_READ = _Family("knowledge:read", "knowledge:read")
_CHAT_READ = _Family("chat:read", "chat:read")
# What a job is created against (projects, experts, skills, models,
# datasources, manifests): readable by a job reader, changed only as the
# design's "user/project admin, datasource admin". The manifest rules below
# carve the desired-state operations out of it.
_CATALOG = _Family("jobs:read", ADMIN_SCOPE)
# POST-shaped reads on manifests: validate and export compute from the request
# alone, and a preview resolves against stored resources the caller may read.
_MANIFEST_READ = _Family("jobs:read", "jobs:read")
# A page's talk on a live automation: one route with a scope of its own, for a
# server that may do nothing else.
_LIVE_START = _Family("live:start", "live:start")
# Apply a manifest, delete a stored resource.
_RESOURCES_WRITE = _Family("resources:write", "resources:write")
_ADMIN = _Family(ADMIN_SCOPE, ADMIN_SCOPE)
_ANY = _Family(ANY, ANY)
_REFUSED = _Family(REFUSED, REFUSED)


@dataclass(frozen=True)
class _Rule:
    path: str
    policy: _Family
    exact: bool = False
    methods: frozenset[str] | None = None

    def matches(self, method: str, path: str) -> bool:
        if self.methods is not None and method not in self.methods:
            return False
        if self.exact:
            return path == self.path
        return path == self.path or path.startswith(self.path + "/")


def _methods(methods: tuple[str, ...]) -> frozenset[str] | None:
    # A route that declares HEAD beside GET (``api_route``, the canvas content
    # and IDE proxy routes) serves both from one handler, so a rule that names
    # GET must gate HEAD too — otherwise HEAD falls through to a laxer rule.
    named = frozenset(methods)
    return (named | {"HEAD"} if "GET" in named else named) or None


def _exact(path: str, policy: _Family, *methods: str) -> _Rule:
    return _Rule(path, policy, exact=True, methods=_methods(methods))


def _prefix(path: str, policy: _Family, *methods: str) -> _Rule:
    return _Rule(path, policy, methods=_methods(methods))


_JOB = "/api/jobs/{job_id}"
_PROJECT = "/api/projects/{project_id}"
_THREAD = "/api/agents/threads/{thread_id}"

# Agent/runtime callbacks that share a user-facing prefix. They are gated on
# the internal key before any user is resolved, so a PAT never reaches them;
# listing them keeps the table honest should one ever grow a user fallback.
_INTERNAL_ROUTES = (
    f"{_JOB}/agent-release",
    f"{_JOB}/brief",
    f"{_JOB}/complete",
    f"{_JOB}/completion-decision",
    f"{_JOB}/guidance/ack",
    f"{_JOB}/loop-plan",
    f"{_JOB}/messages/send",
    f"{_JOB}/messages/{{thread_id}}/officer-ack",
    f"{_JOB}/messages/{{thread_id}}/officer-escalate",
    f"{_JOB}/messages/{{thread_id}}/officer-reply",
    f"{_JOB}/provision-workspace",
    f"{_JOB}/subjob-merge",
    f"{_JOB}/workspace-status",
    "/api/jobs/{target_job_id}/verification/rounds",
    f"{_PROJECT}/knowledge/delete",
    f"{_PROJECT}/knowledge/materialize",
    "/api/citations/snapshot",
    "/api/contacts/internal/list",
)

#: Safe-method routes that nonetheless write or hand out a credential, mapped
#: to the scope their effect needs. A read method is not proof of a read: a
#: `:read` token reaching one of these could write, so each is gated as the
#: write it performs. ``tests/test_pat_scope_policy.py`` pins every entry and
#: fails on a new GET handler that visibly mints or mutates until it is either
#: listed here or acknowledged there as bookkeeping.
READS_THAT_WRITE: dict[str, str] = {
    # Creates the session's Service/Ingress and mints a session JWT into the
    # returned ws_url (that websocket accepts messages and approvals), and may
    # start a protected-cloud reader grant before answering 425.
    "/api/sessions/{thread_id}/connection": "chat:write",
    # ?live=true persists the controller's report into jobs.context.vm —
    # bumping the provisioning CAS revision the readiness poller relies on —
    # and binds the workspace PVC row.
    "/api/vms/{job_id}": "jobs:write",
    # The IDE status poll of a job whose own workspace is being started, or
    # asleep while someone has its IDE open, takes the workspace's "wake"
    # access lease (which keeps the workspace from being released) and starts
    # or continues its restore (services.ide_session).
    "/api/jobs/{job_id}/ide": "jobs:write",
}

#: Scopes no route decides. A service checks them, because only the content of
#: the request shows that they are needed. ``projects:write``: a manifest apply
#: with a ``kind: Project`` document, and the delete of a Project resource
#: (``services.manifest_resources``). The route needs ``resources:write``
#: either way. ``jobs:write`` is checked the same way for a ``kind: Job``
#: document; it is not listed because routes decide it too.
CONTENT_SCOPES: frozenset[str] = frozenset({"projects:write"})

#: The knowledge base API (features/knowledge_base_api.md §5).
KNOWLEDGE_BASES = "/api/knowledge/bases"
KNOWLEDGE_BASE = f"{KNOWLEDGE_BASES}/{{kb_id}}"
KNOWLEDGE_SEARCH = "/api/knowledge/search"
#: Its routes without an id in the path: they answer for every knowledge base
#: the caller reaches, and leave out those a limited token does not open.
KNOWLEDGE_MANY = frozenset({KNOWLEDGE_BASES, KNOWLEDGE_SEARCH})

# First match wins: exact and narrow rules precede the prefix they refine.
_RULES: tuple[_Rule, ...] = (
    # -- PATs never ---------------------------------------------------------
    *(_prefix(path, _REFUSED) for path in _INTERNAL_ROUTES),
    _prefix("/api/internal", _REFUSED),
    _prefix("/api/runtime-actors", _REFUSED),
    # A session's agent, with its runtime-actor credential (personal memory).
    _prefix("/api/session-runtime", _REFUSED),
    _prefix("/api/mail-runtime", _REFUSED),
    # What a voice can be made of: names of models, as GET /api/models.
    _exact("/api/live/voice-models", _CATALOG, "GET"),
    # A live connector's public webhook: the provider signs it; no token.
    _prefix("/api/live", _REFUSED),
    # -- Reads that write -----------------------------------------------------
    *(
        _exact(path, _Family(scope, scope), "GET")
        for path, scope in READS_THAT_WRITE.items()
    ),
    # Credentials that authenticate to SRW: a PAT must not mint its successor.
    _prefix("/api/api-keys", _REFUSED),
    _prefix("/api/mcp-tokens", _REFUSED),
    _prefix("/api/ssh-keys", _REFUSED),
    _exact("/api/ssh/host-keys", _ANY),  # public host-key pinning
    # srw-ssh-proxy exchanges a PAT here on every connection for a 300 s,
    # single-purpose attach token. Interactive shell access into the owner's
    # workspaces is at least chat:write; everything else under /api/ssh stays
    # refused.
    _exact("/api/ssh/attach-token", _Family("chat:write", "chat:write"), "POST"),
    _prefix("/api/ssh", _REFUSED),
    # Browser-only: code-server proxy, BFF cookie flow, WOPI office tokens.
    _prefix("/api/ide", _REFUSED),
    _exact("/auth/me", _ANY),
    _prefix("/auth", _REFUSED),
    _prefix("/wopi", _REFUSED),
    # -- Identity and health ----------------------------------------------
    _exact("/api/auth/me", _ANY),
    _exact("/api/health", _ANY),
    _exact("/api/version", _ANY, "GET"),
    _exact("/api/system/readiness", _ANY),
    # -- Admin-only routes outside /api/admin ------------------------------
    # The fleet view (``/api/admin/agents…``, routers/agent_registration.py)
    # is admin through this prefix.
    _prefix("/api/admin", _ADMIN),
    _exact(f"{_JOB}/assign/{{agent_id}}", _ADMIN),
    # Its deprecated ``/api/agents`` aliases (one release), which must decide
    # exactly as the moved routes do. ``DELETE /api/agents/{agent_id}`` is
    # also the agent's internal-key deregistration; it stays after the
    # aliases go.
    _exact("/api/agents", _ADMIN),
    _exact("/api/agents/{agent_id}", _ADMIN),
    _exact("/api/agents/{agent_id}/system-info", _ADMIN),
    _exact("/api/vms", _ADMIN, "GET"),
    _exact("/api/stats/agents", _ADMIN),
    _exact("/api/stats/session-wakes", _ADMIN),
    _exact("/api/experts/reload", _ADMIN),
    _exact("/api/models/reload", _ADMIN),
    _exact("/api/skills/reload", _ADMIN),
    _prefix("/api/sudo/rules", _ADMIN),
    # Sudo decisions are the design's first `admin` grant.
    _prefix("/api/sudo/requests/{request_id}", _ADMIN, "POST"),
    # Attaching the project's vault takes an inline repo URL + GitHub token
    # (or adopts a connector) and reconfigures the project's repositories —
    # admin, like POST /api/datasources and .../repositories beside it.
    _exact(f"{_PROJECT}/knowledge/repository", _ADMIN),
    # -- Personal memory (features/personal_memory.md §4.11) ----------------
    _prefix("/api/me/memory", _MEMORY),
    _exact(f"{_PROJECT}/personal-memory", _MEMORY),
    _prefix(f"{_PROJECT}/officers/{{name}}/memory", _MEMORY),
    # A project's memories (features/memory_connector.md §4.7).
    _prefix(f"{_PROJECT}/memories", _MEMORY),
    # -- Knowledge ----------------------------------------------------------
    _exact(KNOWLEDGE_SEARCH, _KNOWLEDGE_READ),
    _exact(f"{KNOWLEDGE_BASE}/files/{{path:path}}", _KNOWLEDGE),
    _prefix(KNOWLEDGE_BASES, _KNOWLEDGE),
    _exact(f"{_PROJECT}/knowledge/search", _KNOWLEDGE_READ),
    _prefix(f"{_PROJECT}/knowledge", _KNOWLEDGE),
    _prefix(f"{_PROJECT}/memory", _KNOWLEDGE),
    _prefix(f"{_JOB}/citations", _KNOWLEDGE),
    _prefix(f"{_JOB}/sources", _KNOWLEDGE),
    _prefix(f"{_JOB}/memories", _KNOWLEDGE),
    _prefix(f"{_JOB}/memory", _KNOWLEDGE),
    _prefix("/api/citations", _KNOWLEDGE),
    _prefix("/api/sources", _KNOWLEDGE),
    _prefix("/api/graph", _KNOWLEDGE),
    # -- Chat (persistent threads) -----------------------------------------
    # Includes the protected-cloud review, ``/api/persistent/threads/
    # {thread_id}/cloud-diff…`` (routers/thread_cloud_diff.py).
    # The memory review of a session (personal_memory.md §4.11) changes the
    # user's note, so it needs the memory scopes, not the chat ones.
    _prefix("/api/persistent/threads/{thread_id}/memory-review", _MEMORY),
    _exact(f"{_PROJECT}/officers/{{name}}/talk", _CHAT),
    _prefix("/api/persistent", _CHAT),
    _exact("/api/sessions/search", _CHAT_READ, "POST"),
    _prefix("/api/sessions", _CHAT),
    # That review's deprecated alias under the agent prefix (one release):
    # the same decision as the moved routes.
    _prefix(f"{_THREAD}/cloud-diff", _CHAT),
    _exact(f"{_THREAD}/rewind", _CHAT),
    _prefix("/api/voice", _CHAT),
    # Everything else under /api/agents is the agent runtime's.
    _prefix("/api/agents", _REFUSED),
    # -- Jobs ---------------------------------------------------------------
    _exact("/api/jobs/search", _Family("jobs:read", "jobs:read"), "POST"),
    _prefix("/api/jobs", _JOBS),
    _prefix(f"{_PROJECT}/jobs", _JOBS),
    _prefix(f"{_PROJECT}/job-records", _JOBS),
    # A project's run record export reads its jobs' records; its session
    # records also need chat:read, which the route checks.
    _prefix(f"{_PROJECT}/run-records", _JOBS),
    _prefix(f"{_PROJECT}/backlog", _JOBS),
    _prefix(f"{_PROJECT}/loop", _JOBS),
    _exact("/api/automations/{automation_id}/live-sessions", _LIVE_START, "POST"),
    _prefix("/api/automations", _JOBS),
    _prefix("/api/scheduled-jobs", _JOBS),
    _prefix("/api/bench", _JOBS),
    _prefix("/api/uploads", _JOBS),
    _prefix("/api/sudo", _JOBS),
    _prefix("/api/vms", _JOBS),
    _prefix("/api/me/active-jobs", _JOBS),
    # The legion read (features/legion_view_on_the_new_chat_landing.md): its
    # session units also need chat:read, which the read checks.
    _prefix("/api/me/legion", _JOBS),
    _prefix("/api/actions", _JOBS),
    _prefix("/api/stats", _JOBS),
    _prefix("/api/usage", _JOBS),
    _prefix("/api/requests", _JOBS),
    _prefix("/api/officers", _JOBS),
    # -- Manifests: desired state as files ----------------------------------
    # Exact and method-restricted. Anything else under these two prefixes
    # (another method, a resource's outcome report) falls through to the
    # catalog rule below and needs `admin`; a mismatch here fails closed.
    _exact("/api/manifests/validate", _MANIFEST_READ, "POST"),
    _exact("/api/manifests/preview", _MANIFEST_READ, "POST"),
    _exact("/api/manifests/export", _MANIFEST_READ, "POST"),
    _exact("/api/manifests/apply", _RESOURCES_WRITE, "POST"),
    _exact("/api/resources/{resource_id}", _RESOURCES_WRITE, "DELETE"),
    # -- Catalog: read as a job reader, change as admin ---------------------
    _prefix(f"{_PROJECT}/contacts", _ADMIN),
    _prefix("/api/projects", _CATALOG),
    _prefix("/api/datasources", _CATALOG),
    _prefix("/api/connector-drivers", _CATALOG),
    _prefix("/api/experts", _CATALOG),
    _prefix("/api/expert-defaults", _CATALOG),
    _prefix("/api/skills", _CATALOG),
    _prefix("/api/models", _CATALOG),
    _prefix("/api/manifests", _CATALOG),
    _prefix("/api/resources", _CATALOG),
    _prefix("/api/resource-secrets", _CATALOG),
    _prefix("/api/workspace-cache", _CATALOG),
    _prefix("/api/workspace-instances", _CATALOG),
    # -- Account and operator surfaces the vocabulary does not name ---------
    # The caller's own grants and default models, which decide its jobs.
    _exact("/api/users/me/capabilities", _ANY, "GET"),
    _exact("/api/settings/preferences", _JOBS, "GET"),
    _prefix("/api/users", _ADMIN),
    _prefix("/api/settings", _ADMIN),
    # A user's own cloud root: connecting it grants SRW their whole account.
    _prefix("/api/me/cloud-root", _ADMIN),
    _prefix("/api/contacts", _ADMIN),
    _prefix("/api/notifications", _ADMIN),
    _prefix("/api/media", _ADMIN),
    _prefix("/api/codex", _ADMIN),
    _prefix("/api/subscriptions", _ADMIN),
    _prefix("/api/tables", _ADMIN),
    _prefix("/api/snapshots", _ADMIN),
    _prefix("/api/workspace", _ADMIN),
)


def classify_route(method: str, path: str) -> str:
    """The scope a PAT needs for ``method path`` (a route *template*).

    Returns one scope from ``VALID_PAT_SCOPES``, or :data:`ANY`,
    :data:`REFUSED`, or :data:`UNMAPPED` (deny-by-default). ``method`` is an
    HTTP method, or ``WS`` for a WebSocket handshake — those authenticate by
    cookie only, so a PAT never has business there.
    """
    method = method.upper()
    if method == "WS":
        return REFUSED
    for rule in _RULES:
        if rule.matches(method, path):
            family = rule.policy
            return family.read if method in _READ_METHODS else family.write
    return UNMAPPED


def require_scopes(user: dict[str, Any], *needed: str) -> None:
    """Raise 403 unless a PAT caller holds every scope in ``needed``.

    A no-op for every credential other than a PAT: cookie/OIDC sessions and
    legacy MCP tokens are governed by role and row visibility, not by action
    scopes. ``admin`` satisfies any requirement. A PAT with no scopes is
    refused even when nothing is needed — an empty list must not read as
    "unrestricted".
    """
    if user.get("auth_method") != PAT_AUTH_METHOD:
        return
    held = _held_scopes(user)
    if not held:
        raise HTTPException(status_code=403, detail=f"{INSUFFICIENT_SCOPE}: none")
    if ADMIN_SCOPE in held:
        return
    missing = sorted(set(needed) - held)
    if missing:
        raise HTTPException(
            status_code=403,
            detail=f"{INSUFFICIENT_SCOPE}: requires {', '.join(missing)}",
        )


def _held_scopes(user: dict[str, Any]) -> set[str]:
    return {scope for scope in user.get("scopes") or [] if isinstance(scope, str)}


def knowledge_limits(user: dict[str, Any]) -> dict[UUID, str] | None:
    """The knowledge bases a token is limited to, with ``read`` or ``write``.

    None for every caller without such a limit; then role and membership
    decide alone.
    """
    if user.get("auth_method") != PAT_AUTH_METHOD:
        return None
    held = _held_scopes(user)
    if held & {ADMIN_SCOPE, "knowledge:read", "knowledge:write"}:
        return None
    limits: dict[UUID, str] = {}
    for scope in held:
        limit = knowledge_limit(scope)
        if limit is not None and limits.get(limit[1]) != "write":
            limits[limit[1]] = limit[0]
    return limits or None


def _limit_admits(request: Any, user: dict[str, Any], path: str, needed: str) -> bool:
    """Whether a token's limit opens this ``/api/knowledge`` route."""
    limits = knowledge_limits(user)
    if limits is None:
        return False
    if path in KNOWLEDGE_MANY:
        return needed == "knowledge:read"
    if path != KNOWLEDGE_BASE and not path.startswith(KNOWLEDGE_BASE + "/"):
        return False
    try:
        level = limits.get(UUID(str(request.path_params["kb_id"])))
    except (KeyError, ValueError):
        return False
    return level == "write" or (level == "read" and needed == "knowledge:read")


def holds_scopes(user: dict[str, Any], *needed: str) -> bool:
    """Whether :func:`require_scopes` would admit ``user`` for ``needed``."""
    if user.get("auth_method") != PAT_AUTH_METHOD:
        return True
    held = _held_scopes(user)
    return bool(held) and (ADMIN_SCOPE in held or set(needed) <= held)


def tethers_session(user: dict[str, Any]) -> bool:
    """Whether this caller's attached stream may count as a present user.

    Presence on a stateless session is a claim that someone attached can
    answer: it keeps a pending permission prompt open (and the blocked turn's
    run-queue lease, with its executor slot), blocks the natural pause, and
    turns an ``awaiting_user`` thread back to ``active``. A read-only token can
    watch the stream but not answer, so only a caller who could — any non-PAT
    credential, or a PAT holding ``chat:write`` — tethers.
    """
    return holds_scopes(user, "chat:write")


def route_identity(request: Any) -> tuple[str, str] | None:
    """``(method, template)`` of the route FastAPI matched for ``request``.

    FastAPI releases that keep included routers intact (the orchestrator lock
    pins one) point ``scope["route"]`` at the router-local route and carry
    the include-prefixed template on the effective route context; older ones
    copy the route with its full path. Either way the full template wins, and
    a context that does not belong to the matched route is ignored.
    """
    scope = getattr(request, "scope", None)
    if not isinstance(scope, dict):
        return None
    route = scope.get("route")
    fastapi_scope = scope.get("fastapi")
    context = (
        fastapi_scope.get("effective_route_context")
        if isinstance(fastapi_scope, dict)
        else None
    )
    if context is not None and getattr(context, "original_route", None) is route:
        path = getattr(context, "path", None)
    else:
        path = getattr(route, "path", None)
    if not isinstance(path, str):
        return None
    if scope.get("type") == "websocket":
        return "WS", path
    method = scope.get("method")
    return (method, path) if isinstance(method, str) else None


def enforce_route_scopes(request: Any, user: dict[str, Any]) -> str:
    """Refuse a PAT the matched route's policy does not admit.

    Returns the route's decision for audit. Raises 403 for an unmatched or
    refused route and for missing scopes. Callers only reach this for PATs.
    """
    identity = route_identity(request)
    decision = classify_route(*identity) if identity else UNMAPPED
    if decision == ANY:
        require_scopes(user)
    elif decision in VALID_PAT_SCOPES:
        path = identity[1]
        if not _limit_admits(request, user, path, decision):
            if path.startswith("/api/knowledge/") and knowledge_limits(user):
                raise HTTPException(
                    status_code=403,
                    detail=f"{INSUFFICIENT_SCOPE}: this token is limited to other "
                    "knowledge bases, or to reading this one",
                )
            require_scopes(user, decision)
    else:
        raise HTTPException(
            status_code=403,
            detail=f"{INSUFFICIENT_SCOPE}: personal access tokens cannot use "
            "this endpoint",
        )
    return decision


__all__ = [
    "ADMIN_SCOPE",
    "ANY",
    "CONTENT_SCOPES",
    "INSUFFICIENT_SCOPE",
    "KNOWLEDGE_MANY",
    "PAT_AUTH_METHOD",
    "READS_THAT_WRITE",
    "REFUSED",
    "UNMAPPED",
    "classify_route",
    "enforce_route_scopes",
    "holds_scopes",
    "knowledge_limits",
    "require_scopes",
    "route_identity",
    "tethers_session",
]
