"""Keep a diary while writing. Reading it back should require no guesses about paths."""

from __future__ import annotations

import os
import random
from dataclasses import dataclass
from datetime import datetime
from pathlib import PurePosixPath

import pytest

from orchestrator.services import kb_materialize
from tests._forge_fake import blob_id
from tests._kb_api import ANNA, BASE, HOME, REPO, postgres, stage  # noqa: F401

NOTES = f"{BASE}/notes"
JOB = "12345678-1000-4000-8000-000000000001"
AUTHORS = {
    "api": {"id": ANNA, "name": "Baker"},
    "agent": None,
    "git": {"id": None, "name": "srw-admin"},
}


@dataclass(frozen=True)
class State:
    commit: str
    path: str
    text: str | None
    change: str
    via: str = "git"
    moved_from: str | None = None
    restored_from: str | None = None
    broken: bool = False

    @property
    def version(self):
        return None if self.text is None else blob_id(self.text)

    @property
    def body(self):
        return (
            self.text.split("---\n", 2)[2]
            if self.text.startswith("---\n")
            else self.text
        )

    def entry(self):
        return {
            "commit": self.commit,
            "change": self.change,
            "path": self.path,
            "moved_from": self.moved_from,
            "version": self.version,
            "via": self.via,
            "by": AUTHORS[self.via],
            "job_id": JOB if self.via == "agent" else None,
            "restored_from": self.restored_from,
        }


def with_id(state, name, path):
    """Our files have either no header or an id on its first line."""
    if state.text.startswith("---\n"):
        return f"---\nid: {name}\n" + state.text.split("\n", 2)[2]
    if PurePosixPath(path).stem == name:
        return state.text
    return f"---\nid: {name}\n---\n{state.text}"


class Diary:
    def __init__(self, api, seed):
        self.api = api
        api.people.users[ANNA]["display_name"] = "Baker"
        self.token = api.people.token(ANNA, f"knowledge:write:{HOME}")
        self.dice = random.Random(seed)
        self.history: dict[str, list[State]] = {}
        self.live: dict[str, State] = {}
        self.snapshots = {self.head: {}}

    @property
    def head(self):
        return self.api.forge.repos[REPO].commits[-1].sha

    def record(self, name, path, text, change, via="git", **fields):
        if change != "deleted":
            assert self.api.forge.text(REPO, path) == text
        state = State(self.head, path, text, change, via, **fields)
        self.history.setdefault(name, []).append(state)
        if text is None:
            del self.live[name]
        else:
            self.live[name] = state
        self.snapshots[self.head] = self.live.copy()

    def push(self, changes):
        self.api.forge.push(REPO, changes, message="Menu")

    async def create(self, name):
        path = f"knowledge/menu/{name}.md"
        body = f"# {name}\n\n- Crème\r\n"
        made = await self.api.ask(
            "POST",
            NOTES,
            self.token,
            201,
            json={
                "id": name,
                "path": path,
                "title": name,
                "body": body,
                "type": "plan",
                "status": "active",
                "tags": ["party"],
            },
        )
        assert (made["commit"], made["body"]) == (self.head, body)
        # Git supplies the creation timestamp in this header.
        header, stored = self.api.forge.text(REPO, path).rsplit("---\n", 1)
        assert header.startswith(f"---\nid: {name}\n") and stored == body
        self.record(name, path, header + "---\n" + body, "created", "api")

    async def restore(self, name, source, *, copy=None, implicit=False):
        target = copy or name
        current = self.live.get(target)
        data = {} if implicit else {"commit": source.commit}
        if copy:
            data["id"] = copy
            path = str(PurePosixPath(source.path).with_name(copy + ".md"))
        elif current:
            path = current.path
            data["version"] = current.version
        else:
            path = source.path
            if any(s.path == path for s in self.live.values()):
                refusal = await self.api.ask(
                    "POST", f"{NOTES}/{name}/restore", self.token, 409, json=data
                )
                assert refusal["detail"]["code"] == "path_exists"
                assert refusal["detail"]["path"] == path
                path = data["path"] = f"knowledge/back-{len(self.snapshots)}/{name}.md"
        text = with_id(source, target, path)
        before = self.head
        restored = await self.api.ask(
            "POST", f"{NOTES}/{name}/restore", self.token, json=data
        )
        assert (
            restored["id"],
            restored["path"],
            restored["body"],
            restored["version"],
        ) == (target, path, source.body, blob_id(text))
        assert self.api.forge.text(REPO, path) == text
        if current and current.text == text:
            assert restored["already_applied"] and self.head == before
        else:
            assert restored["commit"] == self.head != before
            previous = self.history[name][-1].path
            self.record(
                target,
                path,
                text,
                "restored",
                "api",
                restored_from=source.commit,
                moved_from=previous if not copy and previous != path else None,
            )

    def source(self, name):
        return self.dice.choice(
            [s for s in self.history[name] if s.text and not s.broken]
        )

    async def step(self, action):
        name = self.dice.choice(sorted(self.live))
        old = self.live[name]
        n = len(self.snapshots)
        new, folder = f"dish-{n}", f"knowledge/menu-{n}"
        path = old.path
        body = f"# Menu {n}\n\n- Café  \r\n- Pie"
        if action == "agent":
            body += "\n"
        text = old.text.removesuffix(old.body) + body

        if action == "create":
            await self.create(new)
        elif action in ("change", "restore"):
            await self.api.ask(
                "PATCH",
                f"{NOTES}/{name}",
                self.token,
                json={"body": body, "version": old.version},
            )
            self.record(name, path, text, "changed", "api")
            if action == "restore":
                await self.restore(name, old)
        elif action == "delete":
            await self.api.ask("DELETE", f"{NOTES}/{name}", self.token)
            self.record(name, path, None, "deleted", "api")
        elif action == "undelete":
            gone = sorted(self.history.keys() - self.live.keys())
            if not gone:
                await self.step("delete")
                gone = sorted(self.history.keys() - self.live.keys())
            name = self.dice.choice(gone)
            await self.restore(name, self.history[name][-2], implicit=True)
        elif action == "copy":
            name = self.dice.choice(sorted(self.history))
            await self.restore(name, self.source(name), copy=new)
        elif action == "agent":
            result = await kb_materialize.materialize_knowledge_change(
                postgres_db=self.api.ledger,
                gitea_client=self.api.forge,
                project_id=str(HOME),
                slug=name,
                job_id=JOB,
                path_hint=path,
                expected_blob_sha=old.version,
                change=kb_materialize.NoteChange(content=body),
                store=self.api.store,
            )
            assert result["status"] == "committed", result
            self.record(name, path, text, "changed", "agent")
        elif action == "edit":
            self.push({path: text})
            self.record(name, path, text, "changed")
        elif action in ("move", "move-edit", "folder"):
            moving = {name: old}
            if action == "folder":
                folders = {}
                for k, state in self.live.items():
                    folders.setdefault(PurePosixPath(state.path).parent, {})[k] = state
                moving = max(folders.values(), key=len)
            destinations = {
                k: f"{folder}/{PurePosixPath(v.path).name}" for k, v in moving.items()
            }
            changes = {v.path: None for v in moving.values()}
            changes.update(
                {
                    destinations[k]: text if action == "move-edit" else v.text
                    for k, v in moving.items()
                }
            )
            self.push(changes)
            for k, v in moving.items():
                dest = destinations[k]
                self.record(k, dest, changes[dest], "moved", moved_from=v.path)
        elif action == "rename":
            bare = f"pie-{n}"
            path = f"knowledge/menu/{bare}.md"
            self.push({path: body})
            self.record(bare, path, body, "created")
            await self.api.sweep()
            dest = f"knowledge/menu/{new}.md"
            self.push({path: None, dest: body})
            self.record(bare, path, None, "deleted")
            self.record(new, dest, body, "moved", moved_from=path)
        elif action == "id":
            text = with_id(old, new, path)
            self.push({path: text})
            self.record(name, path, None, "deleted")
            self.record(new, path, text, "created")
        elif action == "exchange":
            other = self.dice.choice(sorted(self.live.keys() - {name}))
            second = self.live[other]
            left = with_id(old, other, path)
            right = with_id(second, name, second.path)
            self.push({path: left, second.path: right})
            self.record(other, path, left, "moved", moved_from=second.path)
            self.record(name, second.path, right, "moved", moved_from=path)
        elif action == "remove":
            self.push({path: None})
            self.record(name, path, None, "deleted")
        elif action == "replace":
            gone = self.dice.sample(sorted(self.live), 2)
            added = {f"{new}-{i}": f"# Cake {n}-{i}\n" for i in range(2)}
            self.push(
                {self.live[k].path: None for k in gone}
                | {f"knowledge/menu/{k}.md": v for k, v in added.items()}
            )
            for k in gone:
                self.record(k, self.live[k].path, None, "deleted")
            for k, v in added.items():
                self.record(k, f"knowledge/menu/{k}.md", v, "created")
        elif action == "break":
            broken = "---\ntags: [pie\n---\n" + body
            self.push({path: broken})
            self.record(name, path, broken, "changed", broken=True)
            damaged = self.head
            await self.api.sweep()
            self.push({path: text})
            self.record(name, path, text, "changed")
            await self.older(name, damaged)
        elif action == "reuse":
            vacant = sorted(
                {s.path for states in self.history.values() for s in states}
                - {s.path for s in self.live.values()}
            )
            if not vacant:
                await self.step("remove")
                return await self.step("reuse")
            path = self.dice.choice(vacant)
            text = f"---\nid: {new}\n---\n{body}"
            self.push({path: text})
            self.record(new, path, text, "created")
        else:
            raise AssertionError(action)

    async def pages(self, path, key):
        limit = self.dice.randint(1, 5)
        params = {"limit": limit}
        seen = []
        for _ in range(len(self.snapshots) + len(self.history) + 1):
            answer = await self.api.get(path, self.token, **params)
            if key == "versions":
                assert path == f"{NOTES}/{answer['id']}/versions"
            assert len(answer[key]) <= limit
            seen.extend(answer[key])
            if answer["cursor"] is None:
                return seen
            params["cursor"] = answer["cursor"]
        pytest.fail(f"paging never ended for {path}")

    def date(self, state):
        commit = next(
            c for c in self.api.forge.repos[REPO].commits if c.sha == state.commit
        )
        return datetime.fromisoformat(commit.date)

    async def older(self, name, commit):
        snapshot = self.snapshots[commit]
        state = snapshot.get(name)
        path = state.path if state else self.history[name][0].path
        url = f"{NOTES}/{name}"
        if not state or state.broken:
            answer = await self.api.get(
                url, self.token, 422 if state else 404, commit=commit
            )
            assert answer["detail"]["code"] == (
                "invalid_header" if state else "version_not_found"
            )
            if state:
                assert answer["detail"]["path"] == path
        else:
            note = await self.api.get(url, self.token, commit=commit)
            assert (
                note["id"],
                note["commit"],
                note["path"],
                note["body"],
                note["version"],
            ) == (name, commit, path, state.body, state.version)
            assert note["index"] is note["links"] is None
            assert datetime.fromisoformat(note["modified_at"]) == self.date(state)
        file = next((s for s in snapshot.values() if s.path == path), None)
        response = await self.api.http.get(
            f"/api/knowledge{BASE}/files/{path}",
            params={"commit": commit},
            headers={"Authorization": f"Bearer {self.token}"},
        )
        if file:
            assert (
                response.status_code == 200 and response.content == file.text.encode()
            )
            assert response.headers["etag"] == f'"{file.version}"'
        else:
            assert response.status_code == 404
            assert response.json()["detail"]["code"] == "version_not_found"

    async def check(self):
        deleted = await self.pages(f"{BASE}/deleted", "notes")
        gone = self.history.keys() - self.live.keys()
        assert sorted((d["id"], d["path"], d["version"]) for d in deleted) == sorted(
            (k, self.history[k][-1].path, self.history[k][-2].version) for k in gone
        )
        dates = [datetime.fromisoformat(d["deleted_at"]) for d in deleted]
        assert dates == sorted(dates, reverse=True)
        removals = [self.date(self.history[d["id"]][-1]) for d in deleted]
        assert removals == sorted(removals, reverse=True)
        for d in deleted:
            last = self.history[d["id"]][-2]
            if "\ntitle: " in last.text:
                title = last.text.split("\ntitle: ")[1].splitlines()[0]
                assert (d["title"], d["type"], d["status"], d["tags"]) == (
                    title,
                    "plan",
                    "active",
                    ["party"],
                )
            else:
                assert d["title"] == last.body.splitlines()[0].removeprefix("# ")
        for name, states in self.history.items():
            versions = await self.pages(f"{NOTES}/{name}/versions", "versions")
            expected = [s.entry() for s in reversed(states)]
            assert [{k: v[k] for k in expected[0]} for v in versions] == expected, name
            for v, state in zip(versions, reversed(states), strict=True):
                assert datetime.fromisoformat(v["at"]) == self.date(state)
                assert bool(v["error"]) == state.broken
                if state.broken or state.text is None:
                    assert v["title"] is None
            await self.older(name, self.dice.choice(list(self.snapshots)))


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", range(int(os.getenv("KB_HISTORY_SEEDS", "4"))))
async def test_history_by_id(api, seed):
    diary = Diary(api, seed)
    for n in range(5):
        await diary.create(f"cake-{n}")
    actions = [
        "create",
        "change",
        "delete",
        "restore",
        "undelete",
        "copy",
        "agent",
        "edit",
        "move",
        "move-edit",
        "rename",
        "id",
        "exchange",
        "remove",
        "replace",
        "break",
        "reuse",
        "folder",
    ]
    diary.dice.shuffle(actions)
    for i, action in enumerate(actions):
        await diary.step(action)
        # Give the index a chance to see every pushed state, even a short-lived one.
        if i in (5, 11, 17):
            await diary.check()
        else:
            await api.sweep()
    for name in diary.history:
        await diary.restore(name, diary.source(name))
    await diary.check()


@pytest.mark.asyncio
async def test_delete_just_after_a_push(api):
    old, new = "knowledge/menu.md", "knowledge/party/menu.md"
    await api.ask("POST", NOTES, status=201, json={"title": "Menu", "body": "Pie\n"})
    text = api.forge.text(REPO, old) + "Cake\n"
    moved = api.forge.push(REPO, {old: None, new: text})
    note = f"{NOTES}/menu"
    assert (await api.ask("DELETE", note))["path"] == new
    restored = await api.ask("POST", f"{note}/restore", json={})
    assert (restored["path"], restored["body"]) == (new, "Pie\nCake\n")
    assert (await api.get(f"{note}/versions"))["versions"][0]["restored_from"] == moved


@pytest.mark.asyncio
async def test_deleted_version_after_a_push(api):
    path = "knowledge/menu.md"
    await api.ask("POST", NOTES, status=201, json={"title": "Menu", "body": "Pie\n"})
    text = api.forge.text(REPO, path) + "Cake\n"
    api.forge.write_outside(REPO, path, text)
    gone = await api.ask("DELETE", f"{NOTES}/menu")
    [deleted] = (await api.get(f"{BASE}/deleted"))["notes"]
    assert gone["previous_version"] == blob_id(text)
    assert deleted["version"] == blob_id(text)


@pytest.mark.asyncio
async def test_restore_elsewhere_after_another_note_used_the_path(api):
    path = "knowledge/menu.md"
    first = api.forge.write_outside(REPO, path, "# Menu\n")
    await api.sweep()
    gone = api.forge.write_outside(REPO, path, None)
    await api.sweep()
    api.forge.write_outside(REPO, path, "---\nid: pie\n---\n# Pie\n")
    api.forge.write_outside(REPO, path, None)
    note = f"{NOTES}/menu"
    back = await api.ask(
        "POST", f"{note}/restore", json={"path": "knowledge/party/menu.md"}
    )
    versions = (await api.get(f"{note}/versions"))["versions"]
    assert [v["commit"] for v in versions] == [back["commit"], gone, first]
    assert versions[0]["moved_from"] == path
