"""PAT action scopes are enforced per route, end to end through FastAPI routing.

A personal access token (``Bearer ak_…``) used to carry its owner's full reach
whatever scopes it was minted with: the list was validated and stored, and no
route read it. These tests drive real ASGI requests through the real resolvers
(``security.auth``, ``security.access.require_admin``) on route templates the
orchestrator actually serves, so the route policy is exercised exactly as the
resolver sees it — including an include-prefixed router, whose template FastAPI
reports differently across releases.

Only the store is faked. The policy table itself is covered for every mounted
route by ``tests/test_pat_scope_policy.py``.
"""

from __future__ import annotations

import hashlib
from typing import Any
from uuid import uuid4

import httpx
import pytest
from fastapi import APIRouter, FastAPI, Request

from orchestrator.security import auth
from orchestrator.security.access import require_admin
from orchestrator.security.auth import get_current_user, require_approved_user

OWNER_ID = str(uuid4())
OWNER_SUB = "kc-owner"
INTERNAL_KEY = "test-internal-key"


def _owner_row() -> dict[str, Any]:
    # An admin owner: the admin flag must not leak into a token that was not
    # granted the ``admin`` scope.
    return {
        "id": OWNER_ID,
        "display_name": "owner",
        "preferred_username": "owner",
        "email": "owner@example.test",
        "keycloak_sub": OWNER_SUB,
        "is_admin": True,
        "is_approved": True,
    }


class _Store:
    """The handful of store methods the auth resolvers reach."""

    def __init__(self) -> None:
        self.tokens: dict[str, dict[str, Any]] = {}
        self.security_events: list[dict[str, Any]] = []

    def mint(self, kind: str, *, scopes=None, scope: str | None = None) -> str:
        token = ("ak_" if kind == "api" else "srw_") + uuid4().hex
        digest = hashlib.sha256(token.encode("ascii")).hexdigest()
        self.tokens[digest] = {
            "id": uuid4(),
            "user_id": OWNER_ID,
            "kind": kind,
            "scopes": scopes,
            "scope": scope,
        }
        return token

    async def get_auth_token_by_hash(self, digest: str):
        return self.tokens.get(digest)

    async def get_user(self, user_id: str):
        return _owner_row() if user_id == OWNER_ID else None

    async def get_user_by_keycloak_sub(self, sub: str):
        return _owner_row() if sub == OWNER_SUB else None

    async def touch_auth_token(self, token_id: str, ip) -> None:
        return None

    async def record_security_event(self, **event: Any) -> None:
        self.security_events.append(event)


def _build_app(store: _Store) -> FastAPI:
    app = FastAPI()

    async def _as_user(request: Request) -> dict[str, Any]:
        user = await require_approved_user(request, store)
        return {"is_admin": user["is_admin"], "real_is_admin": user["real_is_admin"]}

    @app.get("/api/jobs")
    async def list_jobs(request: Request):
        return await _as_user(request)

    @app.post("/api/jobs")
    async def create_job(request: Request):
        return await _as_user(request)

    @app.get("/api/persistent/threads")
    async def list_threads(request: Request):
        return await _as_user(request)

    @app.post("/api/persistent/threads")
    async def create_thread(request: Request):
        return await _as_user(request)

    @app.get("/api/projects/{project_id}/knowledge")
    async def list_notes(request: Request, project_id: str):
        return await _as_user(request)

    @app.patch("/api/projects/{project_id}/knowledge/{note_id}")
    async def update_note(request: Request, project_id: str, note_id: str):
        return await _as_user(request)

    @app.get("/api/admin/capacity")
    async def admin_capacity(request: Request):
        await require_admin(request, store)
        return {"ok": True}

    @app.post("/api/api-keys")
    async def mint_key(request: Request):
        return await _as_user(request)

    @app.get("/api/auth/me")
    async def whoami(request: Request):
        user = await get_current_user(request, store)
        return {"is_admin": user["is_admin"]}

    # Declared nowhere in the policy: stands in for a route added tomorrow.
    @app.get("/api/brand-new-surface")
    async def unclassified(request: Request):
        return await _as_user(request)

    # A GET that mints a write-capable session websocket credential.
    @app.get("/api/sessions/{thread_id}/connection")
    async def session_connection(request: Request, thread_id: str):
        return await _as_user(request)

    # The srw-ssh-proxy exchange: a PAT buys a 300 s attach token.
    @app.post("/api/ssh/attach-token")
    async def ssh_attach_token(request: Request):
        return await _as_user(request)

    @app.post("/api/ssh-keys")
    async def register_ssh_key(request: Request):
        return await _as_user(request)

    # Accepts an inline repo URL + GitHub token and creates a connector.
    @app.post("/api/projects/{project_id}/knowledge/repository")
    async def attach_vault(request: Request, project_id: str):
        return await _as_user(request)

    # Admin-only list. FastAPI answers HEAD only where a route declares it
    # (as /api/ide and the canvas content routes do); when one does, a rule
    # that names GET must hold for HEAD too.
    @app.api_route("/api/vms", methods=["GET", "HEAD"])
    async def list_vms(request: Request):
        return await _as_user(request)

    # Manifests as desired state, and what sits beside them.
    @app.post("/api/manifests/validate")
    async def validate_manifests(request: Request):
        return await _as_user(request)

    @app.post("/api/manifests/preview")
    async def preview_manifests(request: Request):
        return await _as_user(request)

    @app.post("/api/manifests/export")
    async def export_manifests(request: Request):
        return await _as_user(request)

    @app.post("/api/manifests/apply")
    async def apply_manifests(request: Request):
        return await _as_user(request)

    @app.get("/api/resources/{resource_id}")
    async def get_resource(request: Request, resource_id: str):
        return await _as_user(request)

    @app.delete("/api/resources/{resource_id}")
    async def delete_resource(request: Request, resource_id: str):
        return await _as_user(request)

    @app.post("/api/resources/{resource_id}/outcome")
    async def report_outcome(request: Request, resource_id: str):
        return await _as_user(request)

    @app.put("/api/resource-secrets/{name}")
    async def put_resource_secret(request: Request, name: str):
        return await _as_user(request)

    @app.delete("/api/workspace-cache/{artifact_id}")
    async def delete_workspace_cache(request: Request, artifact_id: str):
        return await _as_user(request)

    # The caller's own grants and preferences, beside other users' records.
    @app.get("/api/users/me/capabilities")
    async def own_capabilities(request: Request):
        return await _as_user(request)

    @app.get("/api/users/{user_id}")
    async def get_user(request: Request, user_id: str):
        return await _as_user(request)

    @app.get("/api/settings/preferences")
    async def get_preferences(request: Request):
        return await _as_user(request)

    @app.patch("/api/settings/preferences")
    async def update_preferences(request: Request):
        return await _as_user(request)

    # Include-prefixed: newer FastAPI hands the resolver the router-local
    # route ("/{job_id}") and keeps the prefixed template elsewhere.
    jobs = APIRouter()

    @jobs.get("/{job_id}")
    async def get_job(request: Request, job_id: str):
        return await _as_user(request)

    @jobs.post("/{job_id}/resume")
    async def resume_job(request: Request, job_id: str):
        return await _as_user(request)

    app.include_router(jobs, prefix="/api/jobs")
    return app


@pytest.fixture
def store() -> _Store:
    return _Store()


@pytest.fixture
def client(store):
    transport = httpx.ASGITransport(app=_build_app(store))
    return httpx.AsyncClient(transport=transport, base_url="http://test")


def _bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


JOBS = "/api/jobs"
JOB = "/api/jobs/job-1"
RESUME = "/api/jobs/job-1/resume"
THREADS = "/api/persistent/threads"
NOTES = "/api/projects/p-1/knowledge"
NOTE = "/api/projects/p-1/knowledge/n-1"
ADMIN = "/api/admin/capacity"


class TestEachScopeReachesItsRoutesOnly:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("scope", "allowed", "neighbour"),
        [
            ("jobs:read", ("GET", JOBS), ("POST", JOBS)),
            ("jobs:read", ("GET", JOB), ("POST", RESUME)),
            ("jobs:write", ("POST", JOBS), ("POST", THREADS)),
            ("jobs:write", ("POST", RESUME), ("GET", JOB)),
            ("chat:read", ("GET", THREADS), ("POST", THREADS)),
            ("chat:write", ("POST", THREADS), ("GET", JOBS)),
            ("knowledge:read", ("GET", NOTES), ("PATCH", NOTE)),
            ("knowledge:write", ("PATCH", NOTE), ("GET", JOBS)),
            ("jobs:write", ("POST", JOBS), ("GET", ADMIN)),
        ],
    )
    async def test_allowed_route_passes_and_neighbour_is_refused(
        self, store, client, scope, allowed, neighbour
    ):
        token = store.mint("api", scopes=[scope])
        async with client:
            ok = await client.request(*allowed, headers=_bearer(token))
            refused = await client.request(*neighbour, headers=_bearer(token))
        assert ok.status_code == 200, ok.text
        assert refused.status_code == 403
        assert refused.json()["detail"].startswith("Insufficient token scope")

    @pytest.mark.asyncio
    async def test_admin_scope_is_a_superset(self, store, client):
        token = store.mint("api", scopes=["admin"])
        async with client:
            for method, path in [
                ("GET", ADMIN),
                ("POST", JOBS),
                ("GET", THREADS),
                ("PATCH", NOTE),
            ]:
                response = await client.request(method, path, headers=_bearer(token))
                assert response.status_code == 200, (method, path, response.text)

    @pytest.mark.asyncio
    async def test_scope_without_admin_drops_the_owners_admin_reach(
        self, store, client
    ):
        # The owner is an admin; a jobs:read token must not carry admin
        # visibility onto the routes it is allowed to call.
        token = store.mint("api", scopes=["jobs:read"])
        async with client:
            response = await client.get(JOBS, headers=_bearer(token))
            whoami = await client.get("/api/auth/me", headers=_bearer(token))
        assert response.json() == {"is_admin": False, "real_is_admin": False}
        assert whoami.json() == {"is_admin": False}

    @pytest.mark.asyncio
    async def test_denial_is_recorded_as_a_security_event(self, store, client):
        token = store.mint("api", scopes=["jobs:read"])
        async with client:
            await client.post(JOBS, headers=_bearer(token))
        assert [e["event_type"] for e in store.security_events] == [
            "token_scope_denied"
        ]
        assert store.security_events[0]["path"] == JOBS
        assert store.security_events[0]["auth_method"] == "pat"
        # The owner is an admin whose token lacks the scope: the row names the
        # owner's real role, and this is not the "view as user" toggle.
        assert store.security_events[0]["real_is_admin"] is True
        assert store.security_events[0]["view_as"] is False


class TestFailClosed:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("scopes", [[], None])
    async def test_empty_scope_pat_is_refused_everywhere(self, store, client, scopes):
        token = store.mint("api", scopes=scopes)
        async with client:
            for method, path in [("GET", JOBS), ("GET", "/api/auth/me")]:
                response = await client.request(method, path, headers=_bearer(token))
                assert response.status_code == 403, (method, path, response.text)

    @pytest.mark.asyncio
    async def test_a_malformed_scope_row_is_refused_not_a_500(self, store, client):
        # TEXT[] can hold NULLs; the denial (and its audit line) must survive.
        token = store.mint("api", scopes=[None, "chat:read"])
        async with client:
            response = await client.get(JOBS, headers=_bearer(token))
        assert response.status_code == 403

    @pytest.mark.asyncio
    async def test_unclassified_route_refuses_even_an_admin_pat(self, store, client):
        token = store.mint("api", scopes=["admin"])
        async with client:
            response = await client.get(
                "/api/brand-new-surface", headers=_bearer(token)
            )
        assert response.status_code == 403

    @pytest.mark.asyncio
    async def test_a_pat_cannot_mint_credentials(self, store, client):
        token = store.mint("api", scopes=sorted(["admin", "jobs:write"]))
        async with client:
            response = await client.post("/api/api-keys", headers=_bearer(token))
        assert response.status_code == 403

    @pytest.mark.asyncio
    async def test_any_scoped_pat_may_read_its_identity(self, store, client):
        token = store.mint("api", scopes=["chat:read"])
        async with client:
            response = await client.get("/api/auth/me", headers=_bearer(token))
        assert response.status_code == 200


CONNECTION = "/api/sessions/t-1/connection"
ATTACH = "/api/ssh/attach-token"
VAULT = "/api/projects/p-1/knowledge/repository"


class TestRoutesWhoseMethodUndersellsThem:
    """A read method is not proof of a read: these routes mint a credential
    or reconfigure a project, so their scope follows what they do."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("scopes", "method", "path", "status"),
        [
            # The session connection GET creates the route and mints a session
            # JWT whose websocket accepts messages and approvals. chat:read is
            # in every new token's default set.
            (["chat:read"], "GET", CONNECTION, 403),
            (["chat:read", "jobs:read", "knowledge:read"], "GET", CONNECTION, 403),
            (["chat:write"], "GET", CONNECTION, 200),
            # srw-ssh-proxy's exchange: interactive shell is at least chat:write.
            (["chat:write"], "POST", ATTACH, 200),
            (["chat:read"], "POST", ATTACH, 403),
            (["jobs:write"], "POST", ATTACH, 403),
            (["admin"], "POST", ATTACH, 200),
            # Key management stays out of every token's reach.
            (["admin"], "POST", "/api/ssh-keys", 403),
            # An inline repo URL + GitHub token creates a connector: admin,
            # like the datasource and repository routes beside it.
            (["knowledge:write"], "POST", VAULT, 403),
            (["admin"], "POST", VAULT, 200),
            # HEAD is served by the GET route and must be gated like it.
            (["jobs:read"], "HEAD", "/api/vms", 403),
            (["jobs:read"], "GET", "/api/vms", 403),
            (["admin"], "HEAD", "/api/vms", 200),
        ],
    )
    async def test_scope(self, store, client, scopes, method, path, status):
        token = store.mint("api", scopes=scopes)
        async with client:
            response = await client.request(method, path, headers=_bearer(token))
        assert response.status_code == status, response.text


CAPABILITIES = "/api/users/me/capabilities"
PREFERENCES = "/api/settings/preferences"


class TestATokenReadsItsOwnersGrantsAndPreferences:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("scopes", "method", "path", "status"),
        [
            (["jobs:read"], "GET", CAPABILITIES, 200),
            (["chat:write"], "GET", CAPABILITIES, 200),
            (["jobs:read"], "GET", PREFERENCES, 200),
            (["chat:write"], "GET", PREFERENCES, 403),
            (["jobs:read", "jobs:write"], "PATCH", PREFERENCES, 403),
            (["jobs:read"], "GET", "/api/users/someone-else", 403),
            (["admin"], "PATCH", PREFERENCES, 200),
        ],
    )
    async def test_scope(self, store, client, scopes, method, path, status):
        token = store.mint("api", scopes=scopes)
        async with client:
            response = await client.request(method, path, headers=_bearer(token))
        assert response.status_code == status, response.text


VALIDATE = "/api/manifests/validate"
PREVIEW = "/api/manifests/preview"
EXPORT = "/api/manifests/export"
APPLY = "/api/manifests/apply"
RESOURCE = "/api/resources/r-1"
OUTCOME = "/api/resources/r-1/outcome"
SECRET = "/api/resource-secrets/github"
CACHE = "/api/workspace-cache/a-1"


class TestManifestsWithoutTheAdminScope:
    """A token without ``admin`` may read manifests with ``jobs:read`` and
    write them with ``resources:write``. What it may write is then decided by
    role, as for a Cockpit session; the scopes a Job or a Project document
    needs on top are checked in the service
    (``tests/test_manifest_token_scopes.py``)."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("scopes", "method", "path", "status"),
        [
            # Validate, preview and export change nothing: a job reader's.
            (["jobs:read"], "POST", VALIDATE, 200),
            (["jobs:read"], "POST", PREVIEW, 200),
            (["jobs:read"], "POST", EXPORT, 200),
            (["jobs:read"], "GET", RESOURCE, 200),
            (["jobs:read"], "POST", APPLY, 403),
            (["jobs:read"], "DELETE", RESOURCE, 403),
            (["jobs:write"], "POST", APPLY, 403),
            # The write scope reaches the two writes and nothing beside them.
            (["resources:write"], "POST", APPLY, 200),
            (["resources:write"], "DELETE", RESOURCE, 200),
            (["resources:write"], "POST", VALIDATE, 403),
            (["resources:write"], "GET", RESOURCE, 403),
            (["resources:write"], "POST", OUTCOME, 403),
            (["resources:write"], "PUT", SECRET, 403),
            (["resources:write"], "DELETE", CACHE, 403),
            (["resources:write"], "POST", JOBS, 403),
            # The project scope opens no route by itself.
            (["projects:write"], "POST", APPLY, 403),
            (["projects:write"], "DELETE", RESOURCE, 403),
            (["projects:write"], "GET", JOBS, 403),
            (["admin"], "POST", APPLY, 200),
            (["admin"], "DELETE", RESOURCE, 200),
            (["admin"], "POST", OUTCOME, 200),
            (["admin"], "PUT", SECRET, 200),
            (["admin"], "DELETE", CACHE, 200),
        ],
    )
    async def test_scope(self, store, client, scopes, method, path, status):
        token = store.mint("api", scopes=scopes)
        async with client:
            response = await client.request(method, path, headers=_bearer(token))
        assert response.status_code == status, response.text

    @pytest.mark.asyncio
    async def test_a_write_token_does_not_carry_the_owners_admin_reach(
        self, store, client
    ):
        # The owner is an admin. Catalog writes are decided from this flag
        # (manifest_authority), so a resources:write token must arrive without it.
        token = store.mint("api", scopes=["resources:write", "projects:write"])
        async with client:
            response = await client.post(APPLY, headers=_bearer(token))
        assert response.json() == {"is_admin": False, "real_is_admin": False}


ALL_ROUTES = [
    ("GET", JOBS),
    ("POST", JOBS),
    ("GET", JOB),
    ("POST", RESUME),
    ("POST", THREADS),
    ("PATCH", NOTE),
    ("GET", ADMIN),
    ("POST", "/api/api-keys"),
    ("GET", "/api/brand-new-surface"),
    ("GET", CONNECTION),
    ("POST", ATTACH),
    ("POST", VAULT),
    ("POST", VALIDATE),
    ("POST", APPLY),
    ("DELETE", RESOURCE),
    ("PUT", SECRET),
]


class TestOtherCredentialsAreUnaffected:
    @pytest.mark.asyncio
    async def test_oidc_bearer_reaches_every_route(self, store, client, monkeypatch):
        monkeypatch.setattr(
            auth.oidc_validator,
            "validate_token",
            lambda token: {
                "sub": OWNER_SUB,
                "email": "owner@example.test",
                "preferred_username": "owner",
                "realm_access": {"roles": ["user", "admin"]},
            },
        )
        async with client:
            for method, path in ALL_ROUTES:
                response = await client.request(
                    method, path, headers=_bearer("header.payload.signature")
                )
                assert response.status_code == 200, (method, path, response.text)

    @pytest.mark.asyncio
    async def test_cookie_session_reaches_every_route(self, store, client, monkeypatch):
        async def _session_user(session_id, db):
            return _owner_row()

        monkeypatch.setattr(auth, "_resolve_from_cookie", _session_user)
        async with client:
            client.cookies.set(auth.SESSION_COOKIE, "session-1")
            for method, path in ALL_ROUTES:
                response = await client.request(method, path)
                assert response.status_code == 200, (method, path, response.text)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "scope", ["user", "all", "project:6d4c1f7e-2b8a-4d3e-9f10-5a6b7c8d9e0f"]
    )
    async def test_legacy_mcp_token_reaches_every_route(self, store, client, scope):
        token = store.mint("mcp", scope=scope)
        async with client:
            for method, path in ALL_ROUTES:
                response = await client.request(method, path, headers=_bearer(token))
                assert response.status_code == 200, (method, path, response.text)

    @pytest.mark.asyncio
    async def test_mcp_server_forwarded_headers_reach_every_route(
        self, store, client, monkeypatch
    ):
        monkeypatch.setenv("MCP_INTERNAL_KEY", INTERNAL_KEY)
        headers = {
            "X-MCP-User-Id": OWNER_ID,
            "X-Internal-Key": INTERNAL_KEY,
            "X-MCP-Scope": "user",
        }
        async with client:
            for method, path in ALL_ROUTES:
                response = await client.request(method, path, headers=headers)
                assert response.status_code == 200, (method, path, response.text)


# --------------------------------------------------------------------------- #
# Routes moved out of /api/agents, through the real routers
# --------------------------------------------------------------------------- #

THREAD_ID = "thread-1"
AGENT_ID = "agent-1"
# The protected-cloud review and the fleet view each answer on their moved
# path and on a deprecated /api/agents alias (one handler, two route
# templates). The resolver reads the matched template, so both are driven.
DIFF_PREFIXES = (
    f"/api/persistent/threads/{THREAD_ID}/cloud-diff",
    f"/api/agents/threads/{THREAD_ID}/cloud-diff",
)
FLEET_PREFIXES = ("/api/admin/agents", "/api/agents")


class _ThreadStore(_Store):
    async def get_thread(self, thread_id: str):
        return {"id": thread_id, "user_id": OWNER_ID}


def _moved_routes_app(store: _ThreadStore, monkeypatch) -> FastAPI:
    from types import SimpleNamespace

    from orchestrator.routers import agent_registration as fleet_routes
    from orchestrator.routers import thread_cloud_diff as diff_routes
    from orchestrator.security.access import require_thread_owner
    from orchestrator.services import agent_registration as fleet_ops
    from orchestrator.services import thread_cloud_diff as diff_ops

    def _served(name: str):
        async def _operation(*_args, **_kwargs):
            # The fleet list's handler is annotated as a list.
            return [{"served": name}] if name == "list_agents" else {"served": name}

        return _operation

    for name in (
        "get_thread_cloud_diff_summary",
        "get_thread_cloud_diff_file",
        "restage_thread_cloud_diff",
        "apply_thread_cloud_diff",
        "reject_thread_cloud_diff",
    ):
        monkeypatch.setattr(diff_ops, name, _served(name))
    for name in ("list_agents", "get_agent", "get_agent_system_info", "delete_agent"):
        monkeypatch.setattr(fleet_ops, name, _served(name))

    async def _require_admin(request):
        return await require_admin(request, store)

    app = FastAPI()
    app.state.thread_cloud_diff_dependencies_factory = lambda: (
        diff_routes.ThreadCloudDiffRouteDependencies(
            store=store, operations=None, require_thread_owner=require_thread_owner
        )
    )
    app.state.agent_registration_dependencies_factory = lambda: SimpleNamespace(
        require_admin=_require_admin, is_internal_service_call=lambda _request: False
    )
    app.include_router(diff_routes.router)
    app.include_router(fleet_routes.router)
    return app


@pytest.fixture
def moved(monkeypatch):
    store = _ThreadStore()
    transport = httpx.ASGITransport(app=_moved_routes_app(store, monkeypatch))
    return store, httpx.AsyncClient(transport=transport, base_url="http://test")


def _diff_calls(prefix: str) -> list[tuple[str, str, dict | None]]:
    return [
        ("GET", prefix, None),
        ("GET", f"{prefix}/a/b.txt", None),
        ("POST", f"{prefix}/restage", None),
        ("POST", f"{prefix}/apply", {"epoch": 1}),
        ("POST", f"{prefix}/reject", {"epoch": 1}),
    ]


def _fleet_calls(prefix: str) -> list[tuple[str, str, dict | None]]:
    return [
        ("GET", prefix, None),
        ("GET", f"{prefix}/{AGENT_ID}", None),
        ("GET", f"{prefix}/{AGENT_ID}/system-info", None),
        ("DELETE", f"{prefix}/{AGENT_ID}", None),
    ]


class TestRoutesMovedOutOfTheAgentPrefix:
    """Same reach on the moved path and its deprecated alias, for every token."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("prefix", DIFF_PREFIXES)
    @pytest.mark.parametrize(
        ("scopes", "allowed"),
        [
            # Read the review, never act on it.
            (["chat:read"], {"GET"}),
            # Act on it; a write scope does not imply the read.
            (["chat:write"], {"POST"}),
            (["chat:read", "chat:write"], {"GET", "POST"}),
            (["jobs:write", "knowledge:write"], set()),
            (["admin"], {"GET", "POST"}),
        ],
    )
    async def test_the_cloud_review_needs_chat_scopes(
        self, moved, prefix, scopes, allowed
    ):
        store, client = moved
        token = store.mint("api", scopes=scopes)
        async with client:
            for method, path, body in _diff_calls(prefix):
                response = await client.request(
                    method, path, json=body, headers=_bearer(token)
                )
                if method in allowed:
                    assert response.status_code == 200, (method, path, response.text)
                    assert '"served"' in response.text
                else:
                    assert response.status_code == 403, (method, path, response.text)
                    assert response.json()["detail"].startswith(
                        "Insufficient token scope"
                    )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("prefix", FLEET_PREFIXES)
    @pytest.mark.parametrize(
        ("scopes", "allowed"),
        [
            (["admin"], True),
            (["chat:read", "chat:write", "jobs:read", "jobs:write"], False),
        ],
    )
    async def test_the_fleet_view_needs_the_admin_scope(
        self, moved, prefix, scopes, allowed
    ):
        store, client = moved
        token = store.mint("api", scopes=scopes)
        async with client:
            for method, path, body in _fleet_calls(prefix):
                response = await client.request(
                    method, path, json=body, headers=_bearer(token)
                )
                if allowed:
                    assert response.status_code == 200, (method, path, response.text)
                    assert '"served"' in response.text
                else:
                    assert response.status_code == 403, (method, path, response.text)
                    assert response.json()["detail"].startswith(
                        "Insufficient token scope"
                    )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("prefix", (*DIFF_PREFIXES, *FLEET_PREFIXES))
    async def test_a_legacy_mcp_token_is_not_scope_checked_on_either_path(
        self, moved, prefix
    ):
        store, client = moved
        token = store.mint("mcp", scope="user")
        calls = _diff_calls(prefix) if "cloud-diff" in prefix else _fleet_calls(prefix)
        async with client:
            for method, path, body in calls:
                response = await client.request(
                    method, path, json=body, headers=_bearer(token)
                )
                assert response.status_code == 200, (method, path, response.text)
