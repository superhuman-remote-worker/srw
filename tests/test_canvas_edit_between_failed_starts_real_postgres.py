"""A person edits the Canvas while a Session without a volume waits for its next agent.

The edit went into a Pod that the next failed start replaced. It is refused now until an
agent works, and the page keeps it. Real Canvas service, file gateway, recovery and
PostgreSQL; the cluster, the snapshot store and the agent are doubles.
"""

from __future__ import annotations

import pytest

from orchestrator.services.canvas import CanvasEditError, CanvasService, CanvasSetInput
from orchestrator.services.canvas_files import (
    RawWorkspaceFile,
    ThreadWorkspaceFileGateway,
)
from tests import test_ide_files_between_failed_starts_real_postgres as ide

life = ide.life
db = life.db
pg_dsn = life.pg_dsn
_schema_applied = life._schema_applied
NOTES = "workspace/notes.md"


class OpenCanvas:
    """The page that shows ``notes.md``, over the files of the Pod."""

    def __init__(self, session):
        self.session, self.service = session, CanvasService(session.db)

        async def reader(_thread, path, _generation, **_):
            text = session.store.files_in_the_pod()[f"workspace/{path}"]
            return RawWorkspaceFile(data=text.encode())

        async def writer(_thread, path, _generation, data):
            pod = session.store.files[session.store.pod_uid]
            pod[f"workspace/{path}"] = data.decode()

        self.gateway = ThreadWorkspaceFileGateway(
            remote_loader=reader, remote_writer=writer
        )

    async def reads(self, thread):
        return await self.gateway.validate_for_presentation(
            thread, "notes.md", requested_renderer="markdown", alt_text=None
        )

    async def is_presented(self):
        generation, file = await self.reads(await self.session.row())
        source = {
            "type": "workspace_file",
            "workspace_generation": str(generation),
            "path": "notes.md",
        }
        presented = await self.service.set(
            self.session.id,
            CanvasSetInput(
                source=source,
                title="Notes",
                renderer="markdown",
                editable=True,
                alt_text=None,
                source_version=file.source_version,
            ),
        )
        self.record = presented.record

    async def finds_its_file_in_the_new_pod(self):
        async def verifier(record, thread):
            generation, file = await self.reads(thread)
            assert file.source_version == record.source_version
            return generation

        found = await self.service.repin_workspace_generation(
            self.session.id,
            expected_source_version=self.record.source_version,
            verifier=verifier,
        )
        self.record = found.record

    async def saves(self, text):
        async def write(record, thread):
            saved = await self.gateway.replace_current(
                thread,
                record,
                text.encode(),
                expected_source_version=self.record.source_version,
            )
            return saved.source_version

        row = await self.session.row()
        assert self.gateway.supports_editing(row, self.record)
        saved = await self.service.edit_file(
            self.session.id,
            expected_presentation_revision=self.record.presentation_revision,
            expected_source_fingerprint=self.record.source_fingerprint,
            expected_source_version=self.record.source_version,
            expected_thread_user_id=str(row["user_id"]),
            writer=write,
        )
        self.record = saved.record


@pytest.mark.asyncio
async def test_an_edit_in_the_pause_is_refused_until_an_agent_works(db, monkeypatch):
    session = await life.a_session_at_work(db, monkeypatch)
    page = OpenCanvas(session)
    await page.is_presented()
    await life.it_falls_asleep(session)
    with monkeypatch.context() as patch:
        assert await life.prepare_with_an_agent(session, [], patch) == ["ready"]
    await ide.the_next_start_fails(session)
    # A database that answers slowly stops one sweep in the middle; the next goes on.
    for _ in range(2):
        await ide.the_sweep_recovers(session)
    await page.finds_its_file_in_the_new_pod()
    before = session.store.files_in_the_pod()[NOTES]

    with pytest.raises(CanvasEditError, match="waits for its agent") as refused:
        await page.saves("by the person")
    assert refused.value.code == "canvas_editing_unavailable"
    # The next agent is there, but its start can still fail.
    await session.an_agent_starts(status="created")
    with pytest.raises(CanvasEditError, match="waits for its agent"):
        await page.saves("by the person")
    assert session.store.files_in_the_pod()[NOTES] == before

    await db.execute("UPDATE threads SET status='active' WHERE id=$1::uuid", session.id)
    await page.saves("by the person")
    assert session.store.files_in_the_pod()[NOTES] == "by the person"
    await session.end()
    assert session.store.archive[NOTES] == "by the person"
