"""The user's own personal memory routes (``/api/me/memory``).

personal_memory.md §4.11 and WP1: each user reads only their own note; the
MCP path and a project-scoped token are refused; a stale page edit gets 409
with the current note; the token scopes are ``memory:read`` and
``memory:write``.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from orchestrator.routers import me_memory
from orchestrator.security import token_scopes
from orchestrator.services import personal_memory as pm
from tests._forge_fake import ForgeFake

ANN = "11111111-1111-1111-1111-111111111111"
BOB = "44444444-4444-4444-4444-444444444444"


class Store:
    """Two users, each with a personal project and vault of their own."""

    def __init__(self) -> None:
        self.memories: dict[str, dict] = {}
        self.denied: list[dict] = []

    async def personal_memory_eligibility(self, user_id):
        return {
            "project_id": f"p-{user_id}",
            "is_default": True,
            "members": 1,
            "owner": True,
            "sharers": 0,
            "user": {
                "id": user_id,
                "default_project_id": f"p-{user_id}",
                "is_approved": True,
            },
        }

    async def get_project_repositories(self, project_id, role=None):
        if role != "knowledge":
            return []
        user = project_id[2:]
        return [
            {
                "id": f"r-{user}",
                "name": f"vault-{user[:4]}",
                "repo_url": "",
                "branch": "main",
                "is_managed": True,
            }
        ]

    async def get_user_memory(self, user_id):
        row = self.memories.get(user_id)
        return dict(row) if row else None

    async def write_user_memory(self, user_id, *, expected_blob, **fields):
        row = self.memories.get(user_id)
        if (row or {}).get("blob_sha") != expected_blob:
            return False
        writer = fields.pop("last_writer")
        merged = {"paused": False, **(row or {}), **fields}
        if writer:
            merged["last_writer"] = writer
        self.memories[user_id] = merged
        return True

    async def set_user_memory_paused(self, user_id, paused):
        self.memories.setdefault(user_id, {"content": "", "blob_sha": None})[
            "paused"
        ] = paused
        return paused

    async def record_security_event(self, **event):
        self.denied.append(event)


def _client(caller: dict, *, enabled: bool = True, forge: ForgeFake | None = None):
    store = Store()
    forge = forge or ForgeFake()
    for user in (ANN, BOB):
        forge.add_repo(f"vault-{user[:4]}")
    deps = me_memory.MeMemoryDependencies(
        store=store,
        memory=pm.PersonalMemoryDependencies(
            store=store,
            forge=forge,
            enabled=lambda: enabled,
            today=lambda: date(2026, 11, 23),
            sleep=AsyncMock(),
        ),
        require_approved_user=AsyncMock(return_value=caller),
    )
    app = FastAPI()
    app.include_router(me_memory.router)
    app.state.me_memory_dependencies_factory = lambda: deps
    return TestClient(app), store, forge


def _user(uid: str, **extra) -> dict:
    return {
        "id": uid,
        "is_admin": False,
        "auth_method": "cookie",
        "scopes": [],
        **extra,
    }


ADD = {"operations": [{"op": "add", "text": "Uses pnpm"}]}


class TestOwnNoteOnly:
    def test_each_user_reads_and_writes_only_their_own_note(self):
        client, store, forge = _client(_user(ANN))
        saved = client.post("/api/me/memory/edits", json=ADD)
        assert saved.status_code == 200, saved.text
        assert saved.json()["result"].startswith(
            "Saved. Your notes have 1 of 200 lines."
        )
        assert "Uses pnpm" in forge.text(f"vault-{ANN[:4]}", pm.MEMORY_PATH)
        assert forge.text(f"vault-{BOB[:4]}", pm.MEMORY_PATH) is None

        deps = client.app.state.me_memory_dependencies_factory()
        deps.require_approved_user.return_value = _user(BOB)
        assert client.get("/api/me/memory").json()["content"] == ""

    def test_an_admin_reads_their_own_note_too(self):
        client, _store, _forge = _client(_user(ANN, is_admin=True))
        client.post("/api/me/memory/edits", json=ADD)
        deps = client.app.state.me_memory_dependencies_factory()
        deps.require_approved_user.return_value = _user(BOB, is_admin=True)
        assert "Uses pnpm" not in client.get("/api/me/memory").json()["content"]


class TestRefusedCallers:
    def test_the_mcp_path_is_refused(self):
        client, _store, forge = _client(_user(ANN, auth_method="mcp"))
        for method, path, body in (
            ("GET", "/api/me/memory", None),
            ("POST", "/api/me/memory/edits", ADD),
            ("DELETE", "/api/me/memory", None),
        ):
            response = client.request(method, path, json=body)
            assert response.status_code == 403
            assert response.json()["detail"] == me_memory.MCP_REFUSED
        assert forge.commit_calls == []

    def test_a_project_scoped_token_is_refused(self, monkeypatch):
        async def denied(request, db, user, **kwargs):
            if any(str(s).startswith("project:") for s in user.get("scopes") or []):
                raise HTTPException(
                    status_code=403, detail="Access denied by token scope"
                )

        monkeypatch.setattr(me_memory, "require_personal_scope", denied)
        client, _store, _forge = _client(_user(ANN, scopes=["project:abc"]))
        assert client.get("/api/me/memory").status_code == 403

    def test_the_real_scope_gate_refuses_a_project_token(self, monkeypatch):
        from orchestrator.security import access

        monkeypatch.setattr(
            access, "_denied", AsyncMock(return_value=HTTPException(403))
        )
        client, _store, _forge = _client(
            _user(
                ANN,
                auth_method="pat",
                scopes=["project:00000000-0000-0000-0000-000000000001"],
            )
        )
        response = client.get("/api/me/memory")
        assert response.status_code == 403


class TestEdits:
    def test_a_stale_base_blob_answers_409_with_the_current_note(self):
        client, _store, _forge = _client(_user(ANN))
        first = client.post("/api/me/memory/edits", json=ADD).json()
        response = client.post(
            "/api/me/memory/edits",
            json={"operations": [{"op": "add", "text": "x"}], "base_blob": "0" * 40},
        )
        assert response.status_code == 409
        detail = response.json()["detail"]
        assert detail["code"] == "stale" and detail["note"]["blob"] == first["blob"]

        ok = client.post(
            "/api/me/memory/edits",
            json={
                "operations": [{"op": "add", "text": "x"}],
                "base_blob": first["blob"],
            },
        )
        assert ok.status_code == 200

    def test_an_edit_that_does_not_apply_answers_422_with_the_reason(self):
        client, _store, _forge = _client(_user(ANN))
        response = client.post(
            "/api/me/memory/edits",
            json={"operations": [{"op": "remove", "line": "coffee"}]},
        )
        assert response.status_code == 422
        assert response.json()["detail"]["code"] == "no_match"
        bad = client.post("/api/me/memory/edits", json={"operations": [{"op": "zap"}]})
        assert bad.status_code == 422 and bad.json()["detail"]["code"] == "invalid"

    def test_a_vault_that_does_not_answer_is_503_not_saved(self):
        forge = ForgeFake()
        client, _store, _ = _client(_user(ANN), forge=forge)
        forge.down = True
        response = client.post("/api/me/memory/edits", json=ADD)
        assert response.status_code == 503
        assert response.json()["detail"]["code"] == "not_saved"


class TestTheRest:
    def test_switched_off_shows_the_reason_and_refuses_edits(self):
        client, _store, _forge = _client(_user(ANN), enabled=False)
        page = client.get("/api/me/memory").json()
        assert page["available"] is False and page["reason"] == "switched_off"
        response = client.post("/api/me/memory/edits", json=ADD)
        assert response.status_code == 409
        assert response.json()["detail"]["reason"] == "switched_off"

    def test_history_version_restore_pause_and_delete(self):
        client, _store, forge = _client(_user(ANN))
        client.post("/api/me/memory/edits", json=ADD)
        client.post(
            "/api/me/memory/edits",
            json={
                "operations": [{"op": "replace", "line": "pnpm", "text": "Uses npm"}]
            },
        )
        entries = client.get("/api/me/memory/history").json()["entries"]
        assert [e["action"] for e in entries] == ["replace", "add"]
        assert all(e["writer"] == "user" for e in entries)

        old = client.get(f"/api/me/memory/history/{entries[1]['commit']}").json()
        assert "Uses pnpm" in old["content"]
        assert client.get(f"/api/me/memory/history/{'f' * 40}").status_code == 404

        restored = client.post(
            "/api/me/memory/restore", json={"commit": entries[1]["commit"]}
        )
        assert restored.status_code == 200 and "Uses pnpm" in restored.json()["content"]

        assert client.post("/api/me/memory/pause", json={"paused": True}).json() == {
            "paused": True
        }
        assert client.get("/api/me/memory").json()["paused"] is True

        cleared = client.delete("/api/me/memory").json()
        assert cleared["content"] == "" and cleared["blob"] is None
        assert forge.text(f"vault-{ANN[:4]}", pm.MEMORY_PATH) is None

    def test_the_page_view_carries_size_and_limits(self):
        client, _store, _forge = _client(_user(ANN))
        page = client.post("/api/me/memory/edits", json=ADD).json()
        assert page["used"]["lines"] == 1
        assert page["limits"] == {
            "lines": 200,
            "characters": 20000,
            "line_characters": 500,
        }
        assert page["last_writer"] == "user" and page["available"] is True


class TestTokenScopes:
    @pytest.mark.parametrize(
        "method,path,scope",
        [
            ("GET", "/api/me/memory", "memory:read"),
            ("GET", "/api/me/memory/history", "memory:read"),
            ("GET", "/api/me/memory/history/{commit}", "memory:read"),
            ("POST", "/api/me/memory/edits", "memory:write"),
            ("POST", "/api/me/memory/restore", "memory:write"),
            ("POST", "/api/me/memory/pause", "memory:write"),
            ("DELETE", "/api/me/memory", "memory:write"),
            ("PUT", "/api/projects/{project_id}/personal-memory", "memory:write"),
            ("GET", "/api/session-runtime/personal-memory", "refused"),
            ("POST", "/api/session-runtime/personal-memory/edits", "refused"),
        ],
    )
    def test_each_route_needs_its_memory_scope(self, method, path, scope):
        assert token_scopes.classify_route(method, path) == scope

    def test_the_scopes_are_in_the_vocabulary(self):
        from orchestrator.schemas.tokens import VALID_PAT_SCOPES

        assert {"memory:read", "memory:write"} <= VALID_PAT_SCOPES
