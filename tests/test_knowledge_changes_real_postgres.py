"""The change feed of the knowledge base API: ``GET …/changes``.

Two copies are kept from its answers, one by path and one by note id, and have
to end as what is really there.
"""

from __future__ import annotations

import asyncio
import base64
import json
import random
import time
from unittest.mock import patch

import pytest

pytest.importorskip("testcontainers.postgres")

from orchestrator.security.knowledge_access import KnowledgeBase  # noqa: E402
from orchestrator.services import kb_changes, knowledge_index  # noqa: E402
from orchestrator.services.kb_note_commands import (  # noqa: E402
    Actor,
    Change,
    Create,
    Delete,
    run,
)
from tests._forge_fake import blob_id  # noqa: E402
from tests._kb_api import (  # noqa: E402, F401
    ANNA,
    BASE,
    BEN,
    CONNECTED,
    HOME,
    REPO,
    WORK,
    postgres,
    stage,
)

FEED = f"{BASE}/changes"


@pytest.fixture(autouse=True)
def quick():
    """The same steps, with short pauses."""
    with (
        patch.object(kb_changes, "LOOK_SECONDS", 0.3),
        patch.object(kb_changes, "MARK_SECONDS", 0.02),
    ):
        yield


def _commit_of(cursor: str) -> str:
    return json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))[-1]


def _tree(api, commit=None) -> dict[str, str]:
    files = api.forge._files_at(REPO, commit)
    return {p: blob_id(t) for p, t in files.items() if p.startswith("knowledge/")}


class Copy:
    """An application that keeps a copy of the knowledge base."""

    def __init__(self, api, *, limit=500, cursor=None):
        self.api, self.limit, self.cursor = api, limit, cursor
        #: What is at each path, and where each note is.
        self.files: dict[str, str] = {}
        self.notes: dict[str, str] = {}
        self.unreadable: set[str] = set()

    async def pull(self, **params) -> list[dict]:
        """Ask until there is no more, and take everything over."""
        if self.cursor:
            params["since"] = self.cursor
        told = []
        while True:
            answer = await self.api.get(FEED, limit=self.limit, **params)
            self.cursor = params["since"] = answer["cursor"]
            told += answer["changes"]
            if not answer["more"]:
                break
            assert len(answer["changes"]) == self.limit
        paths = [entry["path"] for entry in told]
        assert paths == sorted(set(paths)), "each once, by path"
        for entry in told:
            self._take(entry)
        # At any time the copy is exactly the state the cursor names.
        assert self.files == _tree(self.api, _commit_of(self.cursor))
        return told

    def _take(self, entry) -> None:
        for path in (entry["path"], entry["moved_from"]):
            self.files.pop(path, None)
            self.unreadable.discard(path)
        if entry["change"] != "deleted":
            self.files[entry["path"]] = entry["version"]
        if entry["change"] == "unreadable":
            self.unreadable.add(entry["path"])
            return
        # A file holds one note: what else was in this one is gone.
        for note_id, path in list(self.notes.items()):
            if path in (entry["path"], entry["moved_from"]):
                del self.notes[note_id]
        if entry["change"] == "changed" and entry["kind"] == "note":
            self.notes[entry["id"]] = entry["path"]


def _note(title: str, text: str = "Text", **fields) -> str:
    header = "".join(f"{k}: {v}\n" for k, v in {"title": title, **fields}.items())
    return f"---\n{header}---\n# {title}\n\n{text}\n"


def _short(entry: dict) -> dict:
    """What an entry says beyond the usual."""
    usual = {"kind": "note", "pending": False}
    return {
        k: v
        for k, v in entry.items()
        if v is not None and k not in ("version", "title") and usual.get(k) != v
    }


@pytest.mark.asyncio
async def test_everything_first_and_then_only_what_changed(api):
    first = await api.get(FEED)
    assert first["more"] is False
    assert [_short(e) for e in first["changes"]] == [
        {"change": "unreadable", "path": "knowledge/broken.md"}
        | {"error": first["changes"][0]["error"]},
        {"change": "changed", "id": "party", "path": "knowledge/family/party.md"},
        {"change": "changed", "kind": "file", "path": "knowledge/index.md"},
        {"change": "changed", "id": "old", "path": "knowledge/old.md"},
        {"change": "changed", "kind": "file", "path": "knowledge/photo.png"},
        {"change": "changed", "id": "shopping", "path": "knowledge/shopping.md"},
    ]
    assert first["changes"][0]["error"].startswith("invalid header")
    party = first["changes"][1]
    assert party["title"] == "Summer party"
    assert party["version"] == (await api.get(f"{BASE}/notes/party"))["version"]

    # `now` gives the same place without the list.
    now = await api.get(FEED, since="now")
    assert now == {"changes": [], "cursor": first["cursor"], "more": False}
    assert await api.get(FEED, since=first["cursor"]) == now

    # Through the API: told at once, each note once, in its newest state.
    note = {"title": "Tiles", "body": "Blue\n"}
    await api.ask("POST", f"{BASE}/notes", status=201, json=note)
    for line in ("Eggs", "Salt"):
        await api.ask("PATCH", f"{BASE}/notes/shopping", json={"append": line})
    await api.ask("DELETE", f"{BASE}/notes/old")
    # The private folder in the same repository is nobody's business here.
    api.forge.write_outside(REPO, "memory/anna.md", "more")
    then = await api.get(FEED, since=first["cursor"])
    assert [_short(e) for e in then["changes"]] == [
        {"change": "deleted", "id": "old", "path": "knowledge/old.md"},
        {"change": "changed", "id": "shopping", "path": "knowledge/shopping.md"},
        {"change": "changed", "id": "tiles", "path": "knowledge/tiles.md"},
    ]
    assert then["changes"][0]["version"] is None
    newest = await api.get(f"{BASE}/notes/shopping")
    assert then["changes"][1]["version"] == newest["version"]
    # An old cursor still works, and says the same.
    assert await api.get(FEED, since=first["cursor"]) == then


@pytest.mark.asyncio
async def test_what_a_push_can_do(api):
    copy = Copy(api)
    await copy.pull()

    async def after(changes: dict[str, str | None]) -> list[dict]:
        api.forge.push(REPO, changes)
        return [_short(e) for e in await copy.pull()]

    def changed(note_id: str, path: str, **more) -> dict:
        return {"change": "changed", "id": note_id, "path": path, **more}

    text = api.forge.text(REPO, "knowledge/shopping.md")
    old, new = "knowledge/shopping.md", "knowledge/lists/shopping.md"
    assert await after({old: None, new: text + "- [ ] Eggs\n"}) == [
        changed("shopping", new, moved_from=old)
    ]
    # The new text is there for whoever asks for the note now.
    assert "Eggs" in (await api.get(f"{BASE}/notes/shopping"))["body"]

    # Without an id in its header a note is named by its file.
    plans = "knowledge/plans.md"
    assert await after({new: None, plans: text}) == [
        {"change": "deleted", "id": "shopping", "path": new},
        changed("plans", plans),
    ]
    # Another id in the same file.
    assert await after({plans: _note("Plans", id="ideas")}) == [changed("ideas", plans)]
    # Two notes change places: nothing is gone.
    one, two = _note("One", id="one"), _note("Two", id="two")
    await after({"knowledge/a.md": one, "knowledge/b.md": two})
    assert await after({"knowledge/a.md": two, "knowledge/b.md": one}) == [
        changed("two", "knowledge/a.md"),
        changed("one", "knowledge/b.md"),
    ]
    assert (await api.get(f"{BASE}/notes/one"))["path"] == "knowledge/b.md"

    # A header that breaks: the file is there, and the copy keeps its note.
    [broken] = await after({plans: "---\ntags: [unclosed\n---\n# Plans\n"})
    assert broken["change"] == "unreadable"
    assert broken["error"].startswith("invalid header")
    assert copy.notes["ideas"] == plans
    assert await after({plans: _note("Plans", id="ideas")}) == [changed("ideas", plans)]

    # A second file with an id is left out until the first one is gone, which
    # no commit of its own says.
    twin = "knowledge/z-twin.md"
    [second] = await after({twin: _note("Twin", id="one")})
    assert second["change"] == "unreadable"
    assert second["error"] == "its id 'one' belongs to knowledge/b.md"
    assert await after({"knowledge/b.md": None}) == [
        changed("one", twin, moved_from="knowledge/b.md")
    ]
    # Also a note that takes another one's id is left out, and its old text
    # is no longer shown under the old id.
    [second] = await after({plans: _note("Plans", id="one")})
    assert second["error"] == f"its id 'one' belongs to {twin}"
    assert await api.refused("GET", f"{BASE}/notes/ideas", ANNA, 404) == "not_found"
    # Which of the two was the note cannot be known later, so both are told.
    assert await after({plans: _note("Plans", id="ideas")}) == [
        changed("ideas", plans),
        changed("one", twin),
    ]

    # Files that are no notes, and one that is no text.
    photo = "knowledge/photo.png"
    assert await after({photo: None, "knowledge/new.png": "other"}) == [
        {"change": "changed", "kind": "file", "path": "knowledge/new.png"},
        {"change": "deleted", "kind": "file", "path": photo},
    ]
    listed = await api.get(f"{BASE}/notes", limit=500)
    assert copy.notes == {n["id"]: n["path"] for n in listed["notes"]}


@pytest.mark.asyncio
async def test_a_long_answer_in_pages(api):
    api.forge.push(REPO, {f"knowledge/n{i:02}.md": _note(f"N {i}") for i in range(40)})
    copy = Copy(api, limit=7)
    answer = await api.get(FEED, limit=7)
    assert answer["more"] and len(answer["changes"]) == 7
    # Something changes between two pages. The pages stay as they were, also
    # from an orchestrator that knows nothing yet, and the next question tells
    # it.
    api.forge.push(REPO, {"knowledge/n00.md": None, "knowledge/n39.md": _note("New")})
    told = answer["changes"]
    while answer["more"]:
        service = api.service()
        answer = await kb_changes.list_changes(
            KnowledgeBase(id=HOME, name="Home", role="owner"),
            since=answer["cursor"],
            limit=7,
            dependencies=service,
            memory=kb_changes.FeedMemory(),
        )
        told += answer["changes"]
    assert [e["path"] for e in told] == sorted(
        {**_tree(api), "knowledge/n00.md": "was there"}
    )
    for entry in told:
        copy._take(entry)
    copy.cursor = answer["cursor"]
    assert [(e["change"], e["path"]) for e in await copy.pull()] == [
        ("deleted", "knowledge/n00.md"),
        ("changed", "knowledge/n39.md"),
    ]
    # Many files at once are read from one archive.
    moved = {f"knowledge/n{i:02}.md": None for i in range(1, 39)}
    moved |= {f"knowledge/all/n{i:02}.md": _note(f"N {i}") for i in range(1, 39)}
    with patch.object(api.forge, "read_text_file", side_effect=AssertionError):
        commit = _commit_of(copy.cursor)
        api.forge.push(REPO, moved)
        told = await copy.pull()
    assert len(told) == 38 and commit != _commit_of(copy.cursor)
    assert all(e["moved_from"] == e["path"].replace("/all", "") for e in told)


@pytest.mark.asyncio
async def test_waiting_for_a_change(api):
    cursor = (await api.get(FEED, since="now"))["cursor"]

    async def ask(wait=20) -> tuple[dict, float]:
        began = time.monotonic()
        answer = await api.get(FEED, since=cursor, wait=wait)
        return answer, time.monotonic() - began

    # Through this or another orchestrator: noticed without a look at Git.
    with patch.object(kb_changes, "LOOK_SECONDS", 60):
        waiting = [asyncio.create_task(ask()) for _ in range(5)]
        await asyncio.sleep(0.3)
        assert not any(task.done() for task in waiting)
        await run(
            Change("shopping", append="- [ ] Eggs"),
            KnowledgeBase(id=HOME, name="Home", role="owner"),
            actor=Actor(ANNA, "api"),
            dependencies=api.service(),
        )
        for answer, seconds in await asyncio.gather(*waiting):
            assert [e["id"] for e in answer["changes"]] == ["shopping"]
            assert seconds < 3
    cursor = answer["cursor"]

    # A push is found by looking.
    waiting = asyncio.create_task(ask())
    await asyncio.sleep(0.1)
    api.forge.write_outside(REPO, "knowledge/pushed.md", _note("Pushed"))
    answer, seconds = await waiting
    assert [e["id"] for e in answer["changes"]] == ["pushed"] and seconds < 3
    cursor = answer["cursor"]

    # A commit somewhere else is no change, and need not be looked at again.
    waiting = asyncio.create_task(ask(wait=1))
    await asyncio.sleep(0.1)
    commit = api.forge.write_outside(REPO, "memory/anna.md", "private")
    answer, seconds = await waiting
    assert answer["changes"] == [] and 0.9 < seconds < 3
    assert _commit_of(answer["cursor"]) == commit

    # Nobody has to wait for what is there already.
    api.forge.write_outside(REPO, "knowledge/pushed.md", None)
    answer, seconds = await ask()
    assert [e["change"] for e in answer["changes"]] == ["deleted"] and seconds < 3


@pytest.mark.asyncio
async def test_nobody_is_kept_waiting_for_a_caller_who_left(api):
    asked = iter([False, False, True])

    async def hung_up():
        return next(asked)

    cursor = (await api.get(FEED, since="now"))["cursor"]
    began = time.monotonic()
    await kb_changes.list_changes(
        KnowledgeBase(id=HOME, name="Home", role="owner"),
        since=cursor,
        wait=20,
        dependencies=api.service(),
        memory=kb_changes.FeedMemory(),
        hung_up=hung_up,
    )
    assert time.monotonic() - began < 3


@pytest.mark.asyncio
async def test_when_the_index_cannot_follow(api):
    """The feed says what is in Git all the same."""
    copy = Copy(api)
    await copy.pull()
    failing = patch.object(
        knowledge_index, "reindex_project_kb", side_effect=RuntimeError("no database")
    )
    with failing:
        api.forge.push(
            REPO,
            {
                "knowledge/new.md": _note("New"),
                "knowledge/bad.md": "---\ntags: [unclosed\n---\n",
                "knowledge/binary.md": "\x00BINARY",
                "knowledge/old.md": None,
            },
        )
        told = {e["path"]: e for e in await copy.pull()}
    assert {p: (e["change"], e["pending"]) for p, e in told.items()} == {
        "knowledge/bad.md": ("unreadable", False),
        "knowledge/binary.md": ("unreadable", False),
        "knowledge/new.md": ("changed", True),
        "knowledge/old.md": ("deleted", True),
    }
    assert told["knowledge/new.md"]["title"] == "New"
    assert "no" in told["knowledge/binary.md"]["error"]
    # The next who asks for the same gets it from the index.
    before = await api.get(FEED)
    assert not any(e["pending"] for e in before["changes"])
    assert "new" in {e["id"] for e in before["changes"]}


@pytest.mark.asyncio
async def test_cursors_that_lead_nowhere_and_who_may_ask(api):
    cursor = (await api.get(FEED))["cursor"]
    for wrong in ("nonsense", "", cursor[:-9], "W10", "WzEsMiwzXQ"):
        if wrong:
            code = await api.refused("GET", f"{FEED}?since={wrong}", ANNA, 422)
            assert code == "invalid_cursor"
    for wrong in ("wait=31", "wait=-1", "limit=0", "limit=1001"):
        await api.ask("GET", f"{FEED}?{wrong}", ANNA, 422)

    with patch.object(api.forge, "down", True):
        path = f"{FEED}?since={cursor}"
        assert await api.refused("GET", path, ANNA, 503) == "storage_unavailable"
    # A viewer reads the feed; a stranger does not learn that there is one.
    await api.get(FEED, BEN)
    assert await api.refused("GET", f"/bases/{WORK}/changes", ANNA, 404) == "not_found"
    code = await api.refused("GET", f"/bases/{CONNECTED}/changes", ANNA, 501)
    assert code == "not_supported_here"

    # Another repository in the old one's place.
    api.forge.recreate(REPO)
    code = await api.refused("GET", f"{FEED}?since={cursor}", ANNA, 410)
    assert code == "cursor_unknown"
    assert (await api.get(FEED))["changes"]


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", range(8))
async def test_copies_that_follow_two_applications_and_a_push(api, seed):
    """Random writes through two orchestrators and by pushes, while copies ask
    at random moments: at every cursor a copy is exactly what Git held, and at
    the end its notes are those of the index."""
    dice = random.Random(seed)
    kb = KnowledgeBase(id=HOME, name="Home", role="owner")
    busy = True

    def some(paths):
        return dice.choice(sorted(paths))

    async def application(name: str) -> None:
        desk, mine = api.service(), []
        for n in range(12):
            await asyncio.sleep(dice.random() * 0.03)
            what = dice.choice(("create", "create", "change", "delete"))
            if not mine or what == "create":
                command = Create(title=f"{name} {n}", body=f"{n}\n")
            elif what == "change":
                command = Change(dice.choice(mine), append=f"- {n}")
            else:
                command = Delete(mine.pop(dice.randrange(len(mine))))
            try:
                answer = await run(
                    command, kb, actor=Actor(ANNA, "api"), dependencies=desk
                )
            except Exception as error:
                # The push took the note away, broke it, or was in the way.
                assert getattr(error, "status_code", None) in (404, 409, 422, 503)
                continue
            if isinstance(command, Create):
                mine.append(answer["id"])

    async def push() -> None:
        for n in range(25):
            await asyncio.sleep(dice.random() * 0.03)
            files = api.forge._files_at(REPO, None)
            notes = [p for p in files if p.startswith("knowledge/") and p[-3:] == ".md"]
            path = some(notes)
            text = files[path]
            kind = dice.randrange(7)
            api.forge.push(
                REPO,
                [
                    {f"knowledge/push-{n}.md": _note(f"Push {n}", id=f"push-{n}")},
                    {path: None, f"knowledge/m{n}/{path.split('/')[-1]}": text},
                    {path: None, f"knowledge/renamed-{n}.md": text + f"{n}\n"},
                    {path: f"---\ntags: [broken\n---\n{n}\n"},
                    # Often an id another file has already.
                    {path: _note("Id", text=str(n), id=f"id-{n % 3}")},
                    {path: None},
                    {f"knowledge/p{n % 2}.png": str(n), "memory/x.md": str(n)},
                ][kind],
            )

    async def follow(limit: int) -> Copy:
        copy = Copy(api, limit=limit)
        while busy:
            await copy.pull()
            await asyncio.sleep(dice.random() * 0.1)
        return copy

    copies = [asyncio.create_task(follow(limit)) for limit in (500, 3)]
    await asyncio.gather(application("Left"), application("Right"), push())
    busy = False
    copies = await asyncio.gather(*copies)
    copies.append(Copy(api))  # One that only ever sees the end.
    for copy in copies:
        await copy.pull()
        assert copy.files == _tree(api)
    # What may still happen without a commit has happened after another look.
    await api.sweep()
    listed = await api.get(f"{BASE}/notes", limit=500)
    there = {n["id"]: n["path"] for n in listed["notes"]}
    for copy in copies:
        kept = {i: p for i, p in copy.notes.items() if p not in copy.unreadable}
        assert kept == there
