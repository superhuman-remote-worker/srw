"""``orchestrator.init._seed_operator_network_tier`` on a real PostgreSQL.

``OPERATOR_HOME_ALLOWED_EMAIL`` puts that user's default project on
``home-allowed``. A project without a network of its own (NULL, the
installation's default) or with the old column default ``internet-only`` is
flipped; a network someone chose since is kept, and every other project is
left alone.
"""

from __future__ import annotations

import json

import pytest

from orchestrator import init as init_mod
from tests import test_manifest_native_full_schema as full_schema

postgres_url = full_schema.postgres_url
database = full_schema.database

OPERATOR = "operator@example.test"


@pytest.fixture(autouse=True)
def chart(monkeypatch):
    monkeypatch.setenv(
        "WORKSPACE_NETWORK_TIERS",
        json.dumps(
            {
                "no-internet": {"public": False},
                "internet-only": {"public": True},
                "home-allowed": {"public": True},
            }
        ),
    )
    monkeypatch.delenv("WORKSPACE_NETWORK_DEFAULT", raising=False)
    monkeypatch.setenv("OPERATOR_HOME_ALLOWED_EMAIL", OPERATOR)


async def _user_with_project(db, email: str, tier: str | None):
    project = await db.fetchval(
        "INSERT INTO projects (name, network_tier) VALUES ($1, $2) RETURNING id",
        f"default of {email}",
        tier,
    )
    await db.execute(
        "INSERT INTO users (display_name, email, is_approved, default_project_id) "
        "VALUES ($1, $1, TRUE, $2)",
        email,
        project,
    )
    return project


async def _tier(db, project):
    return await db.fetchval("SELECT network_tier FROM projects WHERE id = $1", project)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("before", "after"),
    [
        (None, "home-allowed"),
        ("internet-only", "home-allowed"),
        ("home-allowed", "home-allowed"),
        # A narrower network chosen since stays.
        ("no-internet", "no-internet"),
    ],
)
async def test_the_operators_default_project_goes_home_allowed(database, before, after):
    project = await _user_with_project(database, OPERATOR, before)
    other = await _user_with_project(database, "someone@example.test", None)
    await init_mod._seed_operator_network_tier(database)
    assert await _tier(database, project) == after
    assert await _tier(database, other) is None
    # Every boot runs it again; the second run changes nothing.
    await init_mod._seed_operator_network_tier(database)
    assert await _tier(database, project) == after


@pytest.mark.asyncio
async def test_without_the_variable_nothing_changes(database, monkeypatch):
    monkeypatch.delenv("OPERATOR_HOME_ALLOWED_EMAIL", raising=False)
    project = await _user_with_project(database, OPERATOR, None)
    await init_mod._seed_operator_network_tier(database)
    assert await _tier(database, project) is None


@pytest.mark.asyncio
async def test_an_installation_without_the_policy_is_left_alone(database, monkeypatch):
    # No home-allowed policy rendered: the project's work would be refused.
    monkeypatch.setenv(
        "WORKSPACE_NETWORK_TIERS", json.dumps({"internet-only": {"public": True}})
    )
    project = await _user_with_project(database, OPERATOR, None)
    await init_mod._seed_operator_network_tier(database)
    assert await _tier(database, project) is None
