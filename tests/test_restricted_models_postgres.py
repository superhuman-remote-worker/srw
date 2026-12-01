"""Restricted models against real PostgreSQL (migrations 0581–0583).

The access flag and its CHECK, the ``model_access`` list and its cascades, the
deny set the grant resolver reads, the save scope's project query, the pin scan
the access switch refuses on, and the one-time ``model_selection`` backfill.
Design: knowledge-base/knowledge/features/restricted_models.md (WP1).
"""

from __future__ import annotations

import json
import re
import uuid
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.services.grants_service import resolve_grants_for
from shared.runtime.core.model_access import model_allowed

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = ROOT / "src/orchestrator/database/migrations/app"
BACKFILL = MIGRATIONS / "0583_model_selection_helper_backfill.sql"


@pytest.fixture(scope="module")
def pg_dsn():
    with PostgresContainer("postgres:16-alpine") as postgres:
        yield postgres.get_connection_url().replace("postgresql+psycopg2", "postgresql")


@pytest_asyncio.fixture(scope="module")
async def schema_applied(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(
            (ROOT / "src/orchestrator/database/schema_current.sql").read_text()
        )
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, schema_applied):
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=4)
    await store.connect()
    try:
        await store.execute(
            "TRUNCATE system_settings, models, llm_endpoints, capability_grants, "
            "model_access, project_members, projects, users CASCADE"
        )
        yield store
    finally:
        await store.close()


async def _user(db, name, *, admin=False):
    uid = str(uuid.uuid4())
    await db.execute(
        "INSERT INTO users (id, display_name, email, keycloak_sub, is_approved, "
        "is_admin) VALUES ($1, $2, $3, $4, true, $5)",
        uuid.UUID(uid),
        name,
        f"{name}-{uid[:6]}@example.invalid",
        str(uuid.uuid4()),
        admin,
    )
    return uid


async def _project(db, name, members=(), *, status="active"):
    pid = str(uuid.uuid4())
    await db.execute(
        "INSERT INTO projects (id, name, status) VALUES ($1, $2, $3)",
        uuid.UUID(pid),
        name,
        status,
    )
    for user_id, role in members:
        await db.execute(
            "INSERT INTO project_members (project_id, user_id, role) VALUES ($1, $2, $3)",
            uuid.UUID(pid),
            uuid.UUID(user_id),
            role,
        )
    return pid


async def _model(db, model_id, capabilities=("chat", "auxiliary"), **extra):
    row = await db.create_model(
        provider_kind="system",
        provider_ref="openai",
        model_id=model_id,
        display_label=extra.pop("display_label", model_id),
        capabilities=list(capabilities),
        family="default",
        **extra,
    )
    return row


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_access_defaults_to_everyone_and_the_check_holds(db):
    row = await _model(db, "m-open")
    assert row["access"] == "everyone"
    restricted = await _model(db, "m-closed", access="restricted")
    assert restricted["access"] == "restricted"
    with pytest.raises(asyncpg.CheckViolationError, match="models_access_check"):
        await db.update_model(str(row["id"]), access="somebody")
    # The list's one-principal CHECK.
    with pytest.raises(asyncpg.CheckViolationError, match="model_access_one_principal"):
        await db.execute(
            "INSERT INTO model_access (model_row_id) VALUES ($1)", row["id"]
        )


@pytest.mark.asyncio
async def test_the_three_cascades_and_the_granting_admin(db):
    admin = await _user(db, "admin", admin=True)
    user = await _user(db, "u")
    project = await _project(db, "p", [(user, "owner")])
    m = await _model(db, "m-x", access="restricted")
    await db.set_model_access(
        str(m["id"]),
        access="restricted",
        user_ids=[user],
        project_ids=[project],
        granted_by=admin,
    )
    count = "SELECT COUNT(*) FROM model_access"
    assert await db.fetchval(count) == 2
    # Deleting the granting admin keeps the entries (granted_by SET NULL).
    await db.execute("DELETE FROM users WHERE id = $1", uuid.UUID(admin))
    assert await db.fetchval(count) == 2
    assert await db.fetchval("SELECT COUNT(granted_by) FROM model_access") == 0
    # User and project deletes cascade to their entries.
    await db.execute("DELETE FROM projects WHERE id = $1", uuid.UUID(project))
    assert await db.fetchval(count) == 1
    await db.execute("DELETE FROM users WHERE id = $1", uuid.UUID(user))
    assert await db.fetchval(count) == 0
    # And deleting the model removes its list.
    other = await _user(db, "v")
    await db.set_model_access(
        str(m["id"]),
        access="restricted",
        user_ids=[other],
        project_ids=[],
        granted_by=None,
    )
    assert await db.delete_model(str(m["id"]))
    assert await db.fetchval(count) == 0


# ---------------------------------------------------------------------------
# The deny set and the grant resolver
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_deny_set_user_project_and_union(db):
    u = await _user(db, "u")
    v = await _user(db, "v")
    p = await _project(db, "p", [(v, "editor")])
    q = await _project(db, "q", [(v, "editor")])
    x = await _model(db, "x", access="restricted")
    await _model(db, "open")
    await db.set_model_access(
        str(x["id"]),
        access="restricted",
        user_ids=[u],
        project_ids=[p],
        granted_by=None,
    )
    assert await db.list_denied_model_ids(user_id=u, project_ids=[]) == []
    assert await db.list_denied_model_ids(user_id=v, project_ids=[]) == ["x"]
    assert await db.list_denied_model_ids(user_id=v, project_ids=[p]) == []
    assert await db.list_denied_model_ids(user_id=v, project_ids=[q]) == ["x"]
    # Two projects, one listed: the union opens it.
    assert await db.list_denied_model_ids(user_id=v, project_ids=[q, p]) == []
    # A userless run: only a project entry opens it.
    assert await db.list_denied_model_ids(user_id=None, project_ids=[]) == ["x"]
    assert await db.list_denied_model_ids(user_id=None, project_ids=[p]) == []


@pytest.mark.asyncio
async def test_empty_list_means_admins_only_and_everyone_ignores_stray_rows(db):
    u = await _user(db, "u")
    x = await _model(db, "x", access="restricted")
    assert await db.list_denied_model_ids(user_id=u, project_ids=[]) == ["x"]
    # Switching to everyone keeps the list rows but opens the model.
    await db.set_model_access(
        str(x["id"]),
        access="restricted",
        user_ids=[u],
        project_ids=[],
        granted_by=None,
    )
    await db.set_model_access(
        str(x["id"]),
        access="everyone",
        user_ids=[u],
        project_ids=[],
        granted_by=None,
    )
    stranger = await _user(db, "s")
    assert await db.list_denied_model_ids(user_id=stranger, project_ids=[]) == []


@pytest.mark.asyncio
async def test_resolver_carries_model_denied_and_the_save_scope(db):
    v = await _user(db, "v")
    p = await _project(db, "p", [(v, "editor")])
    viewer_of = await _project(db, "r", [(v, "viewer")])
    archived = await _project(db, "a", [(v, "owner")], status="archived")
    x = await _model(db, "x", access="restricted")
    y = await _model(db, "y", access="restricted")
    z = await _model(db, "z", access="restricted")
    for model, project in ((x, p), (y, viewer_of), (z, archived)):
        await db.set_model_access(
            str(model["id"]),
            access="restricted",
            user_ids=[],
            project_ids=[project],
            granted_by=None,
        )
    # Save scope: active owner/editor projects only.
    assert await db.list_model_access_project_ids(v) == [p]
    grants = await resolve_grants_for(
        db,
        user_id=v,
        project_ids=[p, viewer_of, archived],
        access_project_ids=await db.list_model_access_project_ids(v),
    )
    assert sorted(grants["model_denied"]) == ["y", "z"]
    assert model_allowed("x", grants) and not model_allowed("y", grants)
    # Without access_project_ids the grant scope itself counts.
    grants = await resolve_grants_for(db, user_id=v, project_ids=[viewer_of])
    assert sorted(grants["model_denied"]) == ["x", "z"]


@pytest.mark.asyncio
async def test_model_selection_and_the_deny_set_both_hold(db):
    u = await _user(db, "u")
    x = await _model(db, "x", access="restricted")
    await _model(db, "a")
    await db.set_model_access(
        str(x["id"]),
        access="restricted",
        user_ids=[u],
        project_ids=[],
        granted_by=None,
    )
    await db.set_grant(
        scope_kind="user",
        scope_id=u,
        key="model_selection",
        value_json=["a"],
        actor=None,
    )
    grants = await resolve_grants_for(db, user_id=u, project_ids=[])
    # Listed for x, but x is off u's list: neither setting widens the other.
    assert grants["model_denied"] == []
    assert not model_allowed("x", grants)
    assert model_allowed("a", grants)


# ---------------------------------------------------------------------------
# The access write and the system-default guards
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_set_model_access_replaces_the_list_and_stamps_only_a_flag_change(db):
    admin = await _user(db, "admin", admin=True)
    u = await _user(db, "u")
    v = await _user(db, "v")
    m = await _model(db, "m", source="helm", seeded_from="helm.llm.seed")
    assert m["source"] == "helm"
    out = await db.set_model_access(
        str(m["id"]),
        access="restricted",
        user_ids=[u],
        project_ids=[],
        granted_by=admin,
    )
    assert out["access"] == "restricted"
    assert [entry["id"] for entry in out["users"]] == [u]
    assert out["users"][0]["granted_by"] == admin
    assert (await db.get_model(str(m["id"])))["source"] == "ui"
    # A list-only edit leaves source alone.
    await db.update_model(str(m["id"]), source="helm")
    out = await db.set_model_access(
        str(m["id"]),
        access="restricted",
        user_ids=[v],
        project_ids=[],
        granted_by=None,
    )
    assert [entry["id"] for entry in out["users"]] == [v]
    assert (await db.get_model(str(m["id"])))["source"] == "helm"
    with pytest.raises(ValueError, match="unknown user"):
        await db.set_model_access(
            str(m["id"]),
            access="restricted",
            user_ids=[str(uuid.uuid4())],
            project_ids=[],
            granted_by=None,
        )
    with pytest.raises(ValueError, match="access must be"):
        await db.set_model_access(
            str(m["id"]),
            access="nobody",
            user_ids=[],
            project_ids=[],
            granted_by=None,
        )
    assert (
        await db.set_model_access(
            str(uuid.uuid4()),
            access="everyone",
            user_ids=[],
            project_ids=[],
            granted_by=None,
        )
        is None
    )


@pytest.mark.asyncio
async def test_restricted_rows_are_never_a_system_default(db):
    await _model(db, "a-restricted", access="restricted", display_label="A first")
    await _model(db, "b-open", display_label="B second")
    # The first-by-name tail and the auto-pin list skip the restricted row...
    rows = await db.list_models_by_capability_alphabetical("chat")
    assert [r["model_id"] for r in rows] == ["b-open"]
    everyone = await db.list_models_by_capability_alphabetical(
        "chat", include_restricted=True
    )
    assert [r["model_id"] for r in everyone] == ["a-restricted", "b-open"]
    assert await db.resolve_default_for_capability("chat") == "b-open"
    # ...and a pin naming it is treated as absent.
    await db.set_default_llm_model("chat", "a-restricted")
    assert await db.resolve_default_for_capability("chat") == "b-open"
    # The pin scan sees every kind, builder included.
    await db.set_default_llm_model("builder", "a-restricted")
    assert await db.list_default_pin_kinds_for_model("a-restricted") == [
        "builder",
        "chat",
    ]
    assert await db.list_default_pin_kinds_for_model("b-open") == []


# ---------------------------------------------------------------------------
# The model_selection backfill (0583)
# ---------------------------------------------------------------------------


def _backfill_body() -> str:
    text = BACKFILL.read_text()
    match = re.search(r"WITH helpers AS .*?ON CONFLICT \(key\) DO NOTHING;", text, re.S)
    assert match, "0583 lost its statement"
    return match.group(0)


async def _list(db, scope_kind, scope_id):
    row = await db.fetchrow(
        "SELECT value_json FROM capability_grants WHERE scope_kind = $1 "
        "AND scope_id IS NOT DISTINCT FROM $2 AND key = 'model_selection'",
        scope_kind,
        uuid.UUID(scope_id) if scope_id else None,
    )
    value = row["value_json"]
    return json.loads(value) if isinstance(value, str) else value


@pytest.mark.asyncio
async def test_backfill_appends_helpers_once_and_records_them(db):
    u = await _user(db, "u")
    empty = await _user(db, "empty")
    nulled = await _user(db, "nulled")
    p = await _project(db, "p")
    await _model(db, "chat-a")
    await _model(db, "chat-b")
    await _model(db, "tts-1", capabilities=["tts"])
    await _model(db, "whisper-off", capabilities=["whisper"], enabled=False)
    await _model(db, "search-1", capabilities=["search", "fetch"])
    await _model(db, "voice-1", capabilities=["live_voice"])
    await _model(db, "embed-1", capabilities=["embedding"])
    await _model(db, "rerank-1", capabilities=["rerank"])
    await _model(db, "aux-only", capabilities=["auxiliary"])
    for scope_kind, scope_id, value in (
        ("user", u, ["chat-a", "tts-1"]),
        ("user", empty, []),
        ("user", nulled, None),
        ("project", p, ["chat-b"]),
        ("global", None, ["chat-a", "chat-b"]),
    ):
        await db.set_grant(
            scope_kind=scope_kind,
            scope_id=scope_id,
            key="model_selection",
            value_json=value,
            actor=None,
        )
    helpers = ["aux-only", "search-1", "tts-1", "voice-1", "whisper-off"]
    for _ in range(2):  # the second run changes nothing
        await db.execute(_backfill_body())
        assert await _list(db, "user", u) == ["chat-a", "tts-1"] + [
            h for h in helpers if h != "tts-1"
        ]
        assert await _list(db, "user", empty) == helpers
        assert await _list(db, "user", nulled) is None
        assert await _list(db, "project", p) == ["chat-b"] + helpers
        assert await _list(db, "global", None) == ["chat-a", "chat-b"] + helpers
    marker = await db.get_system_setting("models.selection_backfill")
    value = marker["value"]
    value = json.loads(value) if isinstance(value, str) else value
    assert value["migration"] == "0583_model_selection_helper_backfill.sql"
    appended = value["appended"]
    assert len(appended) == 4  # the null row is never touched
    assert sorted(len(ids) for ids in appended.values()) == [4, 5, 5, 5]
    assert all(
        "embed-1" not in ids and "rerank-1" not in ids for ids in appended.values()
    )
