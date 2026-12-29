"""The memory service for any memory: a person's, an officer's, a named one.

memory_connector.md §4.1, §4.6, §4.8. The write path itself is pinned in
``test_personal_memory_service.py``; here is what does not depend on whose
memory it is, and what differs for work without a person.
"""

from __future__ import annotations

import asyncio
import dataclasses
from types import SimpleNamespace
from uuid import uuid4

import pytest

import shared.personal_memory as lines
from orchestrator.services import memories
from shared.commit_turns import CommitTurns
from shared.personal_memory import Operation
from tests._forge_fake import blob_id
from tests.test_personal_memory_service import (
    D,
    PROJECT,
    REPO_ID,
    TODAY,
    USER,
    VAULT,
    Clock,
    Store,
    add,
)
from tests._forge_fake import ForgeFake

pytestmark = pytest.mark.asyncio

PATHS = {
    "person": memories.MEMORY_PATH,
    "officer": "memory/officers/77777777-7777-7777-7777-777777777777/MEMORY.md",
    "named": None,
}


@pytest.fixture(params=list(PATHS))
def world(request):
    store, forge, clock = Store(), ForgeFake(), Clock()
    forge.add_repo(VAULT)
    memory_id = str(uuid4())
    path = PATHS[request.param] or memories.path_of(memory_id)
    row = store._add(
        memory_id,
        PROJECT,
        "Personal" if request.param == "person" else request.param,
        path,
        USER if request.param == "person" else None,
    )
    deps = memories.MemoryDependencies(
        store=store,
        forge=forge,
        today=lambda: TODAY,
        sleep=clock.sleep,
        jitter=lambda: 0.5,
        monotonic=clock.monotonic,
    )
    return SimpleNamespace(
        store=store,
        forge=forge,
        deps=deps,
        memory=memories.Memory.from_row(row),
        path=path,
        person=request.param == "person",
    )


async def access(world, **options):
    options.setdefault("writable", True)
    return await memories.access_to(world.memory, world.deps, **options)


async def save(world, *ops, writer="agent", options=None, **kw):
    return await memories.edit(
        await access(world, **(options or {})),
        list(ops),
        writer=writer,
        deps=world.deps,
        **kw,
    )


async def test_a_save_is_one_commit_in_the_memorys_own_file(world):
    saved = await save(world, add("Uses pnpm"), session_id="t-1", seq=7)

    heading = "How they want things done" if world.person else "Handled work"
    text = world.forge.text(VAULT, world.path)
    assert text == f"## {heading}\n- Uses pnpm ({D})\n"
    files = [p for p in world.forge.repos[VAULT].files if p.startswith("memory/")]
    assert files == [world.path]
    row = world.store.rows[world.memory.id]
    assert row["content"] == text and row["blob_sha"] == blob_id(text)
    assert row["repository_id"] == REPO_ID and row["last_writer"] == "agent"
    assert saved.note.content == text


async def test_a_jobs_save_names_the_job(world):
    await save(world, add("Uses pnpm"), options={"job_id": "j-1"})
    assert world.forge.log(VAULT, world.path)[0] == "memory: agent add\n\nJob: j-1"
    (entry,) = await memories.history(await access(world), page=1, deps=world.deps)
    assert entry["job_id"] == "j-1" and entry["session_id"] is None


async def test_history_versions_and_restore_are_of_this_file(world):
    world.forge.write_outside(VAULT, "memory/other/MEMORY.md", "- somebody else's\n")
    await save(world, add("Uses pnpm"))
    where = await access(world)
    (first,) = await memories.history(where, page=1, deps=world.deps)
    await save(world, Operation("replace", line="pnpm", text="Uses npm"))
    assert "pnpm" in await memories.version(where, first["commit"], deps=world.deps)
    note = await memories.restore(where, first["commit"], deps=world.deps)
    assert "Uses pnpm" in note.content
    assert world.forge.text(VAULT, world.path) == note.content


async def test_without_the_right_to_write_nothing_reaches_the_forge(world):
    with pytest.raises(memories.MemoryUnavailable) as refused:
        await save(world, add("x"), options={"writable": False})
    assert refused.value.reason == "read_only"
    for call in (memories.clear, lambda a, deps: memories.restore(a, None, deps=deps)):
        with pytest.raises(memories.MemoryUnavailable):
            await call(await access(world, writable=False), deps=world.deps)
    assert world.forge.commit_calls == []


async def test_only_a_person_is_shown_the_mirror_while_the_forge_is_down(world):
    await save(world, add("Uses pnpm"))
    world.forge.down = True
    note = await memories.open_page(await access(world, attended=True), world.deps)
    assert note.available and "Uses pnpm" in note.content
    note = await memories.open_page(await access(world, attended=False), world.deps)
    assert not note.available and note.reason == "file_unreadable"


async def test_a_reader_never_writes_lost_history_back(world):
    await save(world, add("Uses pnpm"))
    world.forge.recreate(VAULT)
    commits = len(world.forge.commit_calls)
    note = await memories.open_page(
        await access(world, writable=False, attended=False), world.deps
    )
    assert not note.available
    note = await memories.open_page(await access(world, writable=False), world.deps)
    assert note.available and "Uses pnpm" in note.content
    assert len(world.forge.commit_calls) == commits


async def test_a_save_waits_for_its_turn_as_long_as_its_budget(world, monkeypatch):
    seen = []
    commit = world.forge.commit_text_file

    async def watch(*args, **kwargs):
        seen.append(kwargs["patience"])
        return await commit(*args, **kwargs)

    monkeypatch.setattr(world.forge, "commit_text_file", watch)
    await save(world, add("Uses pnpm"))
    assert seen == [memories.SAVE_BUDGET]


async def test_many_saves_at_once_into_one_memory_all_land(world, monkeypatch):
    """Each reads after the one before it was written. Before, all of them read
    the same text, and only as many landed as one had attempts."""
    commit = world.forge.commit_text_file
    calls = 0

    async def slow(*args, **kwargs):
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.002)
        return await commit(*args, **kwargs)

    monkeypatch.setattr(world.forge, "commit_text_file", slow)
    await asyncio.gather(*(save(world, add(f"Item {n:02}")) for n in range(30)))
    text = world.forge.text(VAULT, world.path)
    assert [n for n in range(30) if f"Item {n:02}" not in text] == []
    assert calls == 30, "and none of them twice"


async def test_a_save_that_another_orchestrator_keeps_overtaking_still_lands(
    world, monkeypatch
):
    """The turns are per orchestrator. A lost race is no failed attempt: more of
    them than a save has attempts do not refuse it."""
    commit = world.forge.commit_text_file
    other = dataclasses.replace(world.deps, turns=CommitTurns())
    ahead = memories.ATTEMPTS + 2

    async def overtaken(*args, **kwargs):
        nonlocal ahead
        if ahead:
            ahead -= 1
            mine, ahead_then = ahead, ahead
            ahead = 0
            await memories.edit(
                await memories.access_to(world.memory, other, writable=True),
                [add(f"Faster {mine}")],
                writer="agent",
                deps=other,
            )
            ahead = ahead_then
        return await commit(*args, **kwargs)

    monkeypatch.setattr(world.forge, "commit_text_file", overtaken)
    await save(world, add("Slow one"))
    text = world.forge.text(VAULT, world.path)
    assert "Slow one" in text
    assert text.count("Faster") == memories.ATTEMPTS + 2


async def test_a_deleted_memory_leaves_no_text_and_keeps_its_name(world):
    if world.person:
        assert not await world.store.delete_memory(world.memory.id)
        return
    await save(world, add("Uses pnpm"))
    assert await world.store.delete_memory(world.memory.id)
    row = await world.store.get_memory(world.memory.id)
    assert row["content"] == "" and row["name"] == world.memory.name
    gone = await memories.access_to(
        memories.Memory.from_row(row), world.deps, writable=True
    )
    assert gone.reason == "deleted"
    with pytest.raises(memories.MemoryUnavailable):
        await memories.edit(gone, [add("x")], writer="agent", deps=world.deps)

    world.forge.down = True
    await memories.clear_deleted_files(world.deps)
    assert world.forge.text(VAULT, world.path)
    world.forge.down = False
    world.store.rows[world.memory.id]["clear_file_at"] = row["deleted_at"]
    await memories.clear_deleted_files(world.deps)
    assert world.forge.text(VAULT, world.path) is None
    assert world.store.rows[world.memory.id]["clear_file_at"] is None
    assert world.forge.log(VAULT, world.path)[0] == "memory: system remove"


async def test_a_copy_starts_with_the_text_and_goes_its_own_way(world):
    await save(world, add("Uses pnpm"))
    copy = await memories.make(PROJECT, "Ben", created_by=None, deps=world.deps)
    assert copy.path == f"memory/{copy.id}/MEMORY.md" and copy.kind == "agent"
    where = await memories.access_to(copy, world.deps, writable=True)
    text = world.forge.text(VAULT, world.path)
    await memories.copy_text(where, text, deps=world.deps)
    await memories.edit(where, [add("Only Ben")], writer="user", deps=world.deps)
    assert "Uses pnpm" in world.forge.text(VAULT, copy.path)
    assert "Only Ben" not in world.forge.text(VAULT, world.path)


async def test_a_name_is_one_line_that_can_stand_in_a_url():
    assert memories.clean_name("  Anna \n the\tsecond ") == "Anna the second"
    assert memories.clean_name("Jürgen-2.0") == "Jürgen-2.0"
    for bad in ("", " ", "..", "a/b", "x" * 101, "a\x00b", "a‮b", str(uuid4())):
        with pytest.raises(ValueError):
            memories.clean_name(bad)


async def test_a_taken_name_says_who_has_it(world):
    if world.person:
        await memories.make(PROJECT, "Personal", created_by=None, deps=world.deps)
        return
    with pytest.raises(memories.NameTaken) as taken:
        await memories.make(
            PROJECT, world.memory.name.upper(), created_by=None, deps=world.deps
        )
    assert taken.value.memory.id == world.memory.id


async def test_the_limits_hold_for_every_memory(world, monkeypatch):
    monkeypatch.setattr(lines, "MAX_LINES", 1)
    await save(world, add("one"))
    with pytest.raises(lines.Refused):
        await save(world, add("two"))
