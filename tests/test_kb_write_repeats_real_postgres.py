"""What a knowledge write does when the forge does not take it, and when it is
repeated later.

The repair of 2026-12-25 (knowledge-base/knowledge/features/knowledge_base_api.md,
WP0). Two things went wrong before it: every refusal was told as "already
exists" or "changed", although Gitea answers a lost race for the branch with
500 also when the other commit was about another note; and the ledger repeated
a stuck write without the version its caller had read, over whatever had been
written since.

The ledger is the real one on the migrated app schema; the forge is the fake
that answers like Gitea 1.22.6.
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

pytest.importorskip("testcontainers.postgres")

from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.database.postgres import PostgresDB  # noqa: E402
from orchestrator.services import kb_materialize as km  # noqa: E402
from orchestrator.services.kb_note_commands import Actor  # noqa: E402
from orchestrator.services.kb_reindex import KbRepoRef, note_fields  # noqa: E402
from shared.runtime.knowledge.gardener import parse_note_md  # noqa: E402
from shared.runtime.knowledge.note_changes import NoteChange  # noqa: E402
from tests._forge_fake import ForgeFake, blob_id  # noqa: E402

PG_IMAGE = "pgvector/pgvector:pg15"
APP_MIGRATIONS = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/migrations/app"
)
REPO = "project-demo-knowledge"
REF = KbRepoRef(forge="gitea", repo_url="", owner="", repo=REPO, branch="main")
SLUG = "shopping-list"
PATH = f"knowledge/{SLUG}.md"


def note(text: str, *, slug: str = SLUG) -> str:
    return f"---\nid: {slug}\ntype: note\n---\n\n# Shopping list\n\n{text}\n"


V1, V2, V3 = note("Milk"), note("Milk and bread"), note("Only apples")


@pytest.fixture(scope="module")
def pg_dsn():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer(PG_IMAGE)
    try:
        container.start()
    except Exception as exc:  # pragma: no cover - environment without a runtime
        pytest.skip(f"no container runtime for testcontainers: {exc}")
    try:
        yield re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )
    finally:
        container.stop()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def _schema(pg_dsn):
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
    try:
        await run_migrations(pool, APP_MIGRATIONS)
    finally:
        await pool.close()


@pytest_asyncio.fixture
async def ledger(pg_dsn, _schema):
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=4)
    await store.connect()
    try:
        yield store
    finally:
        await store.disconnect()


@pytest_asyncio.fixture
async def project(ledger):
    project_id = uuid.uuid4()
    async with ledger.acquire() as conn:
        await conn.execute(
            "INSERT INTO projects (id, name) VALUES ($1, 'demo')", project_id
        )
        await conn.execute("DELETE FROM knowledge_materialization_intents")
    return str(project_id)


@pytest.fixture
def forge():
    fake = ForgeFake()
    fake.add_repo(REPO)
    with (
        patch.object(km, "resolve_kb_repo", AsyncMock(return_value=REF)),
        patch.object(km, "pause_before_attempt", AsyncMock()),
    ):
        yield fake


class Desk:
    """One project's writes, as the routes and the sweep make them."""

    def __init__(self, ledger, forge, project):
        self.ledger, self.forge, self.project = ledger, forge, project

    async def write(self, content, *, slug=SLUG, **kw):
        return await km.materialize_knowledge_note(
            postgres_db=self.ledger,
            gitea_client=self.forge,
            project_id=self.project,
            slug=slug,
            content=content,
            **kw,
        )

    async def delete(self, **kw):
        return await km.materialize_knowledge_note_delete(
            postgres_db=self.ledger,
            gitea_client=self.forge,
            project_id=self.project,
            slug=SLUG,
            **kw,
        )

    async def sweep(self):
        """What the periodic sweep repeats, a minute later."""
        async with self.ledger.acquire() as conn:
            await conn.execute(
                "UPDATE knowledge_materialization_intents SET next_retry_at = now()"
                " WHERE next_retry_at IS NOT NULL"
            )
        return [
            await km.retry_knowledge_materialization_intent(
                postgres_db=self.ledger, gitea_client=self.forge, intent=intent
            )
            for intent in await self.ledger.claim_due_knowledge_materializations()
        ]

    async def rows(self):
        async with self.ledger.acquire() as conn:
            return [
                dict(row)
                for row in await conn.fetch(
                    "SELECT * FROM knowledge_materialization_intents"
                    " WHERE project_id = $1::uuid ORDER BY created_at",
                    self.project,
                )
            ]

    def text(self, path=PATH):
        return self.forge.text(REPO, path)

    def outside(self, text, path=PATH):
        self.forge.write_outside(REPO, path, text)


@pytest_asyncio.fixture
async def desk(ledger, forge, project):
    return Desk(ledger, forge, project)


# =============================================================================
# The forge did not take the commit: what happened?
# =============================================================================


class TestRefusedIsToldApartFromFailed:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("mode", ["create", None])
    async def test_a_create_that_collided_with_another_note_lands(self, desk, mode):
        """Gitea answers 500. Before, this was told as "already exists"."""
        desk.forge.script("collide", "collide")
        result = await desk.write(V1, mode=mode)
        assert result["status"] == "committed"
        assert result["operation"] == "create"
        assert desk.text() == V1

    @pytest.mark.asyncio
    async def test_an_update_that_collided_with_another_note_lands(self, desk):
        desk.outside(V1)
        desk.forge.script("collide")
        result = await desk.write(V2, mode="update", expected_blob_sha=blob_id(V1))
        assert result["status"] == "committed"
        assert desk.text() == V2

    @pytest.mark.asyncio
    async def test_a_commit_whose_answer_got_lost_is_made_once(self, desk):
        desk.forge.script("lose_answer")
        result = await desk.write(V1, mode="create")
        assert result["status"] == "committed"
        assert desk.forge.log(REPO, PATH) == [f"kb: {SLUG}\n\nSRW-Via: system"]

    @pytest.mark.asyncio
    async def test_a_create_somebody_else_won_is_refused(self, desk):
        desk.forge.before_commit = lambda: desk.outside(V2)
        result = await desk.write(V1, mode="create")
        assert (result["status"], result["reason"]) == ("failed", "already-exists")
        assert result["retry_state"] == "permanent"
        assert desk.text() == V2

    @pytest.mark.asyncio
    async def test_an_update_somebody_else_won_is_refused(self, desk):
        desk.outside(V1)
        desk.forge.before_commit = lambda: desk.outside(V3)
        result = await desk.write(V2, mode="update", expected_blob_sha=blob_id(V1))
        assert (result["status"], result["reason"]) == ("failed", "precondition-failed")
        assert result["retry_state"] == "permanent"
        assert desk.text() == V3

    @pytest.mark.asyncio
    async def test_a_forge_that_stopped_answering_is_a_failure_not_a_conflict(
        self, desk
    ):
        desk.outside(V1)

        def gone():
            desk.forge.down = True
            desk.forge.repos["elsewhere"] = desk.forge.repos.pop(REPO)

        desk.forge.before_commit = gone
        result = await desk.write(V2, mode="update", expected_blob_sha=blob_id(V1))
        assert (result["status"], result["reason"]) == ("failed", "commit-error")
        assert result["retry_state"] == "retryable"

    @pytest.mark.asyncio
    async def test_a_delete_that_collided_with_another_note_lands(self, desk):
        desk.outside(V1)
        desk.forge.script("collide")
        result = await desk.delete()
        assert result["status"] == "committed"
        assert desk.text() is None

    @pytest.mark.asyncio
    async def test_a_delete_whose_answer_got_lost_counts_as_done(self, desk):
        desk.outside(V1)
        desk.forge.script("lose_answer")
        result = await desk.delete()
        assert result["status"] == "committed"
        assert desk.text() is None

    @pytest.mark.asyncio
    async def test_a_note_changed_under_a_delete_stays(self, desk):
        desk.outside(V1)
        desk.forge.before_commit = lambda: desk.outside(V2)
        result = await desk.delete()
        assert (result["status"], result["reason"]) == ("failed", "precondition-failed")
        assert desk.text() == V2


# =============================================================================
# The ledger repeats a write that got stuck
# =============================================================================


class TestARepeatNeverReplacesNewerText:
    @pytest.mark.asyncio
    async def test_a_stuck_update_lands_when_nobody_changed_the_note(self, desk):
        desk.outside(V1)
        desk.forge.down = True
        job = str(uuid.uuid4())
        stuck = await desk.write(
            V2, mode="update", expected_blob_sha=blob_id(V1), job_id=job
        )
        assert stuck["retry_state"] == "retryable"
        desk.forge.down = False
        assert [r["status"] for r in await desk.sweep()] == ["committed"]
        assert desk.text() == V2
        assert desk.forge.log(REPO, PATH)[0] == (
            f"kb: {SLUG} (job {job[:8]})\n\nSRW-Via: agent\nSRW-Job: {job}"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("session", [False, True])
    async def test_a_repeated_change_uses_only_the_run_the_ledger_knows(
        self, desk, session
    ):
        desk.outside(V1)
        desk.forge.script(*["collide"] * 5)
        run = str(uuid.uuid4())
        await km.materialize_knowledge_change(
            postgres_db=desk.ledger,
            gitea_client=desk.forge,
            project_id=desk.project,
            slug=SLUG,
            change=NoteChange(append="Pears"),
            job_id=None if session else run,
            session_id=run if session else None,
        )
        assert [r["status"] for r in await desk.sweep()] == ["committed"]
        assert desk.forge.log(REPO, PATH)[0] == (
            f"kb: {SLUG}\n\nSRW-Via: system"
            if session
            else f"kb: {SLUG} (job {run[:8]})\n\nSRW-Via: agent\nSRW-Job: {run}"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "guard", [{"mode": "update", "expected_blob_sha": blob_id(V1)}, {}]
    )
    async def test_an_outside_change_survives_the_next_sweep(self, desk, guard):
        """The data loss this file is about. ``{}`` is an older agent image,
        which names no version: the one its first attempt found counts."""
        desk.outside(V1)
        desk.forge.script(*["collide"] * 5)
        stuck = await desk.write(V2, **guard)
        assert (stuck["reason"], stuck["retry_state"]) == ("commit-error", "retryable")
        assert "base_blob_sha" not in stuck
        desk.outside(V3)
        repeated = await desk.sweep()
        assert [r["reason"] for r in repeated] == ["precondition-failed"]
        assert desk.text() == V3
        assert await desk.sweep() == []

    @pytest.mark.asyncio
    async def test_a_version_nobody_ever_knew_replaces_nothing(self, desk):
        """The forge was away from the start and the caller named no version."""
        desk.outside(V1)
        desk.forge.down = True
        await desk.write(V2)
        desk.forge.down = False
        assert [r["reason"] for r in await desk.sweep()] == ["already-exists"]
        assert desk.text() == V1

    @pytest.mark.asyncio
    async def test_a_stuck_create_lands_unless_the_note_exists_by_then(self, desk):
        desk.forge.down = True
        await desk.write(V1, mode="create")
        await desk.write(note("Paint", slug="paint"), slug="paint", mode="create")
        desk.forge.down = False
        desk.outside(note("Brushes", slug="paint"), "knowledge/paint.md")
        outcomes = {r["path"]: r["reason"] for r in await desk.sweep()}
        assert outcomes == {PATH: None, "knowledge/paint.md": "already-exists"}
        assert desk.text() == V1
        assert "Brushes" in desk.text("knowledge/paint.md")

    @pytest.mark.asyncio
    async def test_a_repeat_of_a_write_that_did_land_ends_well(self, desk):
        """The process died between the commit and the ledger."""
        intent = await desk.ledger.begin_knowledge_materialization(
            project_id=desk.project,
            note_id=SLUG,
            content=V1,
            content_hash="h",
            write_mode="create",
            lease_seconds=0,
        )
        assert intent["attempt_claimed"]
        desk.outside(V1)
        assert [r["reason"] for r in await desk.sweep()] == ["unchanged"]
        assert (await desk.rows())[0]["canonical_state"] == "canonical"

    @pytest.mark.asyncio
    async def test_a_stuck_delete_removes_only_what_was_there(self, desk):
        desk.outside(V1)
        desk.forge.script(*["collide"] * 5)
        assert (await desk.delete())["retry_state"] == "retryable"
        desk.outside(V2)
        assert [r["reason"] for r in await desk.sweep()] == ["precondition-failed"]
        assert desk.text() == V2

    @pytest.mark.asyncio
    async def test_a_stuck_delete_of_an_unchanged_note_is_done_later(self, desk):
        desk.outside(V1)
        desk.forge.script(*["collide"] * 5)
        job = str(uuid.uuid4())
        await desk.delete(job_id=job, reason="Duplicate list\nSRW-Via: api")
        assert [r["status"] for r in await desk.sweep()] == ["committed"]
        assert desk.text() is None
        assert desk.forge.log(REPO, PATH)[0] == (
            f"kb: delete {SLUG} (job {job[:8]})\n\nreason: Duplicate list\n\nSRW-Via: agent\nSRW-Job: {job}"
        )

    @pytest.mark.asyncio
    async def test_a_delete_that_never_saw_the_note_removes_nothing_later(self, desk):
        desk.outside(V1)
        desk.forge.down = True
        await desk.delete()
        desk.forge.down = False
        assert [r["reason"] for r in await desk.sweep()] == ["precondition-failed"]
        assert desk.text() == V1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("job_id", [None, "48f41704-89ae-4a46-9e20-304232332162"])
    async def test_a_tag_change_is_applied_to_the_newest_text(self, desk, job_id):
        """Nobody's text is at stake here, so the repeat still does its work."""
        desk.outside(V1)
        desk.forge.script(*["collide"] * 5)
        await km.materialize_knowledge_metadata_update(
            postgres_db=desk.ledger,
            gitea_client=desk.forge,
            project_id=desk.project,
            slug=SLUG,
            status="resolved",
            actor=None if job_id else Actor(str(uuid.uuid4()), "cockpit"),
            job_id=job_id,
        )
        desk.outside(V3)
        assert [r["status"] for r in await desk.sweep()] == ["committed"]
        assert "status: resolved" in desk.text()
        assert "Only apples" in desk.text()
        trailers = f"SRW-Via: agent\nSRW-Job: {job_id}" if job_id else "SRW-Via: system"
        assert desk.forge.log(REPO, PATH)[0] == f"kb: {SLUG}\n\n{trailers}"


class TestARefusedTextCanBeSentAgain:
    @pytest.mark.asyncio
    async def test_the_same_text_with_the_newer_version(self, desk):
        """Before, the ledger held the refused row and answered "attempt in
        progress" for ever."""
        desk.outside(V2)
        refused = await desk.write(V3, mode="update", expected_blob_sha=blob_id(V1))
        assert refused["reason"] == "precondition-failed"
        again = await desk.write(V3, mode="update", expected_blob_sha=blob_id(V2))
        assert again["status"] == "committed"
        assert desk.text() == V3
        assert len(await desk.rows()) == 1

    @pytest.mark.asyncio
    async def test_the_same_text_right_after_a_failure(self, desk):
        """The sweep waits a minute before it repeats; the caller need not."""
        desk.forge.down = True
        await desk.write(V1, mode="create")
        desk.forge.down = False
        assert (await desk.write(V1, mode="create"))["status"] == "committed"
        assert await desk.sweep() == []

    @pytest.mark.asyncio
    async def test_the_same_delete_is_judged_again(self, desk):
        desk.outside(V2)
        for _ in range(2):
            result = await desk.delete(expected_blob_sha=blob_id(V1))
            assert result["reason"] == "precondition-failed"
        desk.outside(V1)
        result = await desk.delete(expected_blob_sha=blob_id(V1))
        assert result["status"] == "committed"

    @pytest.mark.asyncio
    async def test_an_attempt_in_flight_still_stands_in_the_way(self, desk):
        args = {
            "project_id": desk.project,
            "note_id": SLUG,
            "content": V1,
            "content_hash": "h",
        }
        first = await desk.ledger.begin_knowledge_materialization(**args)
        second = await desk.ledger.begin_knowledge_materialization(**args)
        assert first["attempt_claimed"] and not second["attempt_claimed"]


# =============================================================================
# Every writer leaves alone what it was not asked to change
# =============================================================================

#: A ticket as people and an outside application keep it.
TICKET = """\
---
# kept by the planner
id: shopping-list
title: Shopping   # shown on the board
type: issue
status: proposal
priority: P2
time: 18:30
code: 007
person: "anna"
tags:
  - Party  # first
  - garden
aliases: [ list,shop ]
updated: 2026-12-01
author: the-first-agent
x-planner:
    color: "#ff0000"
---

- [ ] Milk
- [ ] Bread
"""


def rendered_by_an_older_agent(text: str, **change) -> str:
    """What an agent image from before 2026-12-25 sends for a change: the whole
    file, written anew from the row the index made of it."""
    from agent.tools.knowledge.knowledge_tools import _render_note_md

    row = note_fields(PATH, *parse_note_md(text))
    body = parse_note_md(text)[1]
    append = change.pop("append", None)
    note = {
        "id": SLUG,
        "type": row["note_type"],
        "title": row["title"],
        "content": body.rstrip("\n") + (f"\n\n{append}" if append else ""),
        "tags": row["tags"],
        "status": row["status"],
        "priority": row["priority"],
        "created": "2026-12-25T00:00:00+00:00",
        "modified": "2026-12-25T00:00:00+00:00",
        "author": "the-second-agent",
        "job": "j-2",
        "branch": "main",
    }
    return _render_note_md({**note, **change})


def changed_lines(before: str, after: str) -> tuple[list[str], list[str]]:
    old, new = before.splitlines(), after.splitlines()
    return [x for x in old if x not in new], [x for x in new if x not in old]


@pytest.fixture
def today():
    return datetime.now(timezone.utc).date().isoformat()


class TestEveryWriterLeavesTheRestAlone:
    @pytest.mark.asyncio
    async def test_a_status_from_the_cockpit_or_a_closed_ticket(self, desk, today):
        desk.outside(TICKET)
        result = await km.materialize_knowledge_metadata_update(
            postgres_db=desk.ledger,
            gitea_client=desk.forge,
            project_id=desk.project,
            slug=SLUG,
            status="resolved",
        )
        assert result["status"] == "committed"
        assert "content" not in result
        assert result["replaced_blob_sha"] == blob_id(TICKET)
        assert result["blob_sha"] == blob_id(desk.text())
        assert result["canonical_properties"]["person"] == "anna"
        assert changed_lines(TICKET, desk.text()) == (
            ["status: proposal", "updated: 2026-12-01"],
            ["status: resolved", f"updated: {today}"],
        )

    @pytest.mark.asyncio
    async def test_a_tag_from_the_cockpit(self, desk, today):
        """Until 2026-12-25 this wrote ``time: 1110`` and dropped comments."""
        desk.outside(TICKET)
        result = await km.materialize_knowledge_metadata_update(
            postgres_db=desk.ledger,
            gitea_client=desk.forge,
            project_id=desk.project,
            slug=SLUG,
            add_tags=["New"],
            remove_tags=["garden"],
        )
        assert result["canonical_tags"] == ["party", "new"]
        assert "blob_sha" not in result  # tags are part of the embedded text
        assert changed_lines(TICKET, desk.text()) == (
            ["  - garden", "updated: 2026-12-01"],
            ["  - new", f"updated: {today}"],
        )

    @pytest.mark.asyncio
    async def test_an_agents_change(self, desk, today):
        desk.outside(TICKET)
        result = await km.materialize_knowledge_change(
            postgres_db=desk.ledger,
            gitea_client=desk.forge,
            project_id=desk.project,
            slug=SLUG,
            change=NoteChange(append="- [ ] Apples", fields={"due": "2027-06-12"}),
        )
        assert result["version"] == blob_id(desk.text())
        assert changed_lines(TICKET, desk.text()) == (
            ["updated: 2026-12-01"],
            [f"updated: {today}", "due: 2027-06-12", "- [ ] Apples"],
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("change", "gone", "new"),
        [
            ({"append": "- [ ] Apples"}, [], ["- [ ] Apples"]),
            ({"status": "resolved"}, ["status: proposal"], ["status: resolved"]),
            ({"priority": 0}, ["priority: P2"], ["priority: high"]),
            ({"tags": ["party", "garden", "new"]}, [], ["  - new"]),
        ],
    )
    async def test_an_older_agents_whole_file(self, desk, today, change, gone, new):
        """It knows neither ``person`` nor ``proposal``, and says ``active``."""
        desk.outside(TICKET)
        result = await desk.write(
            rendered_by_an_older_agent(TICKET, **change),
            mode="update",
            expected_blob_sha=blob_id(TICKET),
        )
        assert result["status"] == "committed"
        before, after = changed_lines(TICKET, desk.text())
        assert sorted(before) == sorted([*gone, "updated: 2026-12-01"])
        assert sorted(after) == sorted([*new, f"updated: {today}"])

    @pytest.mark.asyncio
    async def test_an_older_agents_file_that_changes_nothing(self, desk):
        desk.outside(TICKET)
        result = await desk.write(rendered_by_an_older_agent(TICKET), mode="update")
        assert (result["status"], result["reason"]) == ("skipped", "unchanged")
        assert desk.text() == TICKET

    @pytest.mark.asyncio
    async def test_a_note_without_an_id_line_can_be_changed(self, desk):
        """Most notes people write by hand; before, this was refused."""
        desk.outside("---\ntags: [a]\n---\n# Shopping\n")
        result = await km.materialize_knowledge_metadata_update(
            postgres_db=desk.ledger,
            gitea_client=desk.forge,
            project_id=desk.project,
            slug=SLUG,
            add_tags=["b"],
        )
        assert result["canonical_tags"] == ["a", "b"]
        assert desk.text() == "---\ntags: [a, b]\n---\n# Shopping\n"

    @pytest.mark.asyncio
    async def test_a_header_that_cannot_be_changed_is_left_as_it_is(self, desk):
        broken = "---\nid: shopping-list\nstatus: a\nstatus: b\n---\nx\n"
        desk.outside(broken)
        result = await km.materialize_knowledge_metadata_update(
            postgres_db=desk.ledger,
            gitea_client=desk.forge,
            project_id=desk.project,
            slug=SLUG,
            status="resolved",
        )
        assert result["reason"] == "malformed-frontmatter"
        assert result["retry_state"] == "permanent"
        assert desk.text() == broken


class TestSmallChangesMeetTheNewestText:
    async def _add(self, desk, line, **kw):
        return await km.materialize_knowledge_change(
            postgres_db=desk.ledger,
            gitea_client=desk.forge,
            project_id=desk.project,
            slug=SLUG,
            change=NoteChange(append=line),
            **kw,
        )

    @pytest.mark.asyncio
    async def test_a_line_added_while_somebody_else_writes_keeps_both(self, desk):
        desk.outside(V1)
        desk.forge.before_commit = lambda: desk.outside(V3)
        assert (await self._add(desk, "Pears"))["status"] == "committed"
        assert desk.text() == V3 + "\nPears\n"

    @pytest.mark.asyncio
    async def test_a_line_is_added_once_although_the_answer_got_lost(self, desk):
        desk.outside(V1)
        desk.forge.script("lose_answer")
        assert (await self._add(desk, "Pears"))["status"] == "committed"
        assert desk.text().count("Pears") == 1

    @pytest.mark.asyncio
    async def test_a_stuck_line_is_not_added_to_a_text_that_moved_on(self, desk):
        desk.outside(V1)
        desk.forge.script(*["collide"] * 5)
        assert (await self._add(desk, "Pears"))["retry_state"] == "retryable"
        desk.outside(V3)
        assert [r["reason"] for r in await desk.sweep()] == ["precondition-failed"]
        assert desk.text() == V3

    @pytest.mark.asyncio
    async def test_a_new_text_over_a_changed_note_is_refused(self, desk):
        desk.outside(V3)
        result = await km.materialize_knowledge_change(
            postgres_db=desk.ledger,
            gitea_client=desk.forge,
            project_id=desk.project,
            slug=SLUG,
            change=NoteChange(content="All new."),
            expected_blob_sha=blob_id(V1),
        )
        assert (result["reason"], result["retry_state"]) == (
            "precondition-failed",
            "permanent",
        )
        assert desk.text() == V3

    @pytest.mark.asyncio
    async def test_a_change_to_a_note_that_is_gone(self, desk):
        result = await self._add(desk, "Pears")
        assert (result["reason"], result["retry_state"]) == (
            "canonical-file-missing",
            "permanent",
        )
        assert desk.text() is None
