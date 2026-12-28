"""The knowledge base API for applications: creating, changing and deleting.

From the request to the commit and the index, on the stage of
``tests/_kb_api.py``. The forge there answers as Gitea does: one of several
commits that arrive together lands, a stale version is refused, and an answer
can get lost after the commit landed.
"""

from __future__ import annotations

import asyncio
import hashlib
from unittest.mock import AsyncMock, patch

import pytest

from orchestrator.services import kb_materialize, kb_write_requests
from orchestrator.services.kb_embedder import embed_due_notes
from orchestrator.services.kb_note_commands import (
    Actor,
    Change,
    Create,
    TextEdit,
    run,
)
from orchestrator.security.knowledge_access import KnowledgeBase
from shared.runtime.services.forge import FilesCommit
from tests._kb_api import (  # noqa: F401 - postgres and stage are fixtures
    ANNA,
    BASE,
    BEN,
    CONNECTED,
    FILES,
    HOME,
    REPO,
    postgres,
    stage,
)

SHOPPING = FILES["knowledge/shopping.md"]
NOTE = f"{BASE}/notes/shopping"


def _version(text: str) -> str:
    return hashlib.sha1(b"blob %d\x00" % len(text.encode()) + text.encode()).hexdigest()


async def _send(api, method, path, /, *, who=ANNA, expect=200, headers=None, **body):
    return await api.ask(method, path, who, expect, json=body, headers=headers)


async def _code(api, method, path, expect, /, **more) -> str:
    answer = await _send(api, method, path, expect=expect, **more)
    return answer["detail"]["code"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "original, change, expected",
    [
        ("Stir.\n", {"body": "# Ingredients\n\nStir.\n"}, "# Ingredients\n\nStir.\n"),
        ("# Soup\n", {"body": "# Herbs\r\nChop.\r\n\r\n"}, "# Herbs\r\nChop.\r\n\r\n"),
        ("# Soup\n", {"body": "See below.\n# Soup\n"}, "See below.\n# Soup\n"),
        ("# Soup\n", {"edits": [{"old": "Soup", "new": "Herbs"}]}, "# Herbs\n"),
        ("# Soup\n", {"body": "# Soup\r\nStir.\r\n"}, "# Menu\r\nStir.\r\n"),
        ("# Soup\n", {"append": "Stir."}, "# Menu\n\nStir.\n"),
        ("---\ntitle: Soup\n---\n# Soup\n", {"body": "# Soup\nStir."}, "# Soup\nStir."),
        ("Stir.\n", {"body": "---\ntitle: Herbs\n---\n"}, "---\ntitle: Herbs\n---\n"),
        ("---\ntitle: Soup\n---", {"body": "# Ingredients\n"}, "# Ingredients\n"),
        ("---\ntitle:\n---\n# Soup\n", {"body": "# Soup\nSalt."}, "# Soup\nSalt."),
    ],
)
async def test_rename_keeps_the_submitted_text(api, original, change, expected):
    path = "knowledge/soup.md"
    api.forge.write_outside(REPO, path, original)
    result = await _send(
        api,
        "PATCH",
        f"{BASE}/notes/soup",
        title="Menu",
        version=_version(original),
        **change,
    )
    assert result["title"] == "Menu"
    assert result["body"] == expected
    header = "" if expected.startswith("# Menu") else "---\ntitle: Menu\n---\n"
    assert api.forge.text(REPO, path) == header + expected


@pytest.mark.asyncio
async def test_a_new_note_is_stored_as_sent_and_found_at_once(api):
    api.embeddings.down = True
    made = await _send(
        api,
        "POST",
        f"{BASE}/notes",
        expect=201,
        title="Einkäufe: Fest",
        body="# Fest\n\n- [ ] Zeppelin\n",
        type="plan",
        tags=["Family"],
        description="What we need",
        properties={
            "due": "2027-06-12",
            "time": "18:30",
            "x-planner": {"color": "red"},
        },
        folder="knowledge/family",
    )
    text = api.forge.text(REPO, "knowledge/family/einkaufe-fest.md")
    header, body = text.removeprefix("---\n").split("---\n", 1)
    assert body == "# Fest\n\n- [ ] Zeppelin\n" == made["body"]
    created = made["created_at"].replace("+00:00", "")
    assert header == (
        "id: einkaufe-fest\ntitle: 'Einkäufe: Fest'\n"
        f"created: {created}+00:00\ntype: plan\n"
        "description: What we need\ntags: [family]\n"
        "due: 2027-06-12\ntime: '18:30'\nx-planner: {color: red}\n"
    )
    assert made["id"] == "einkaufe-fest" and made["version"] == _version(text)
    assert made["index"] == {"text": "ready", "embedding": "pending"}
    assert (made["repeated"], made["already_applied"]) == (False, False)
    assert made["commit"] == api.forge.repos[REPO].commits[-1].sha
    message = api.forge.log(REPO)[0].splitlines()
    assert message[0] == "kb: add einkaufe-fest"
    assert f"SRW-User: {ANNA}" in message and "SRW-Via: api" in message
    # Its own words find it, first, while the embedding server is down.
    hits = (await api.search(query="zeppelin"))["hits"]
    assert [h["note"]["id"] for h in hits] == ["einkaufe-fest"]
    listed = await api.get(f"{BASE}/notes", limit=1)
    assert listed["notes"][0]["id"] == "einkaufe-fest"


@pytest.mark.asyncio
async def test_a_title_that_is_taken_and_one_that_is_free_again(api):
    taken = await _send(
        api, "POST", f"{BASE}/notes", expect=409, title="Shopping", body="x"
    )
    assert taken["detail"]["code"] == "id_exists"
    assert taken["detail"]["note"]["id"] == "shopping"
    # `old` is archived: it does not hold its title.
    made = await _send(api, "POST", f"{BASE}/notes", expect=201, title="Old", body="x")
    assert made["id"].startswith("old-") and len(made["id"]) == len("old-123456")
    again = await _send(api, "POST", f"{BASE}/notes", expect=409, title="Old", body="y")
    assert again["detail"]["note"]["id"] == made["id"]
    nameless = await _send(
        api, "POST", f"{BASE}/notes", expect=201, title="買い物", body="x"
    )
    assert nameless["id"].startswith("note-") and nameless["title"] == "買い物"

    for wrong, status, code in (
        ({"id": "party"}, 409, "id_exists"),
        ({"path": "knowledge/shopping.md", "id": "new"}, 409, "path_exists"),
        ({"path": "memory/anna.md"}, 422, "invalid_path"),
        ({"path": "knowledge/../memory/x.md"}, 422, "invalid_path"),
        ({"path": "knowledge/.git/x.md"}, 422, "invalid_path"),
        ({"path": "knowledge/index.md"}, 422, "invalid_path"),
        ({"folder": "elsewhere"}, 422, "invalid_path"),
        ({"id": "a/b"}, 422, "invalid_id"),
        ({"type": "recipe"}, 422, "invalid_parameter"),
        ({"properties": {"tags": ["ready"]}}, 422, "reserved_field"),
        ({"body": "x" * 1_000_001}, 413, "note_too_large"),
    ):
        body = {"title": "Free", "body": "x", **wrong}
        assert await _code(api, "POST", f"{BASE}/notes", status, **body) == code, wrong
    assert len(api.forge.repos[REPO].commits) == len(FILES) + 3


@pytest.mark.asyncio
async def test_a_change_leaves_everything_else_alone(api):
    changed = await _send(
        api,
        "PATCH",
        NOTE,
        edits=[{"old": "- [ ] Milk", "new": "- [x] Milk", "whole_line": True}],
        append="- [ ] Soap",
        properties={"due": None, "person": "ben"},
        tags_add=["Home"],
    )
    text = api.forge.text(REPO, "knowledge/shopping.md")
    assert text == (
        "---\ntype: plan\ntags: [family, home]\nstatus: proposal\nperson: ben\n---\n"
        "# Shopping\n\n- [x] Milk\n- [x] Bread\n- [ ] Soap\n"
    )
    assert changed["version"] == _version(text)
    assert changed["previous_version"] == _version(SHOPPING)
    # The same tick again is done already: no commit.
    commits = len(api.forge.repos[REPO].commits)
    again = await _send(
        api,
        "PATCH",
        NOTE,
        edits=[{"old": "- [ ] Milk", "new": "- [x] Milk", "whole_line": True}],
    )
    assert (again["already_applied"], again["commit"]) == (True, None)
    assert len(api.forge.repos[REPO].commits) == commits

    titled = await _send(
        api, "PATCH", NOTE, title="Errands", status="active", tags=["errand", "home"]
    )
    text = api.forge.text(REPO, "knowledge/shopping.md")
    assert "# Errands\n" in text and "title:" not in text
    assert "tags: [home, errand]\nstatus: active\n" in text
    assert (titled["title"], titled["id"]) == ("Errands", "shopping")


@pytest.mark.asyncio
async def test_changes_that_do_not_fit(api):
    for wrong, status, code in (
        ({"edits": [{"old": "Eggs", "new": "x"}]}, 422, "edit_no_match"),
        ({"edits": [{"old": "- [", "new": "x"}]}, 422, "edit_not_unique"),
        ({"append": "x", "section": "Nowhere"}, 422, "section_not_found"),
        ({"section": "Shopping"}, 422, "invalid_parameter"),
        ({"body": "x"}, 428, "version_required"),
        ({"body": "x", "append": "y", "version": "*"}, 422, "invalid_parameter"),
        ({"tags": ["a"], "tags_add": ["b"]}, 422, "invalid_parameter"),
        ({"title": None}, 422, "invalid_parameter"),
        ({"properties": {"updated": "2027-01-01"}}, 422, "reserved_field"),
    ):
        assert await _code(api, "PATCH", NOTE, status, **wrong) == code, wrong
    # One of several does not fit: none of them is done.
    two = [{"old": "Milk", "new": "Oat"}, {"old": "Eggs", "new": "x"}]
    assert await _code(api, "PATCH", NOTE, 422, edits=two) == "edit_no_match"
    assert await _code(api, "PATCH", f"{BASE}/notes/nothing", 404, title="x") == (
        "not_found"
    )
    assert await _code(api, "PATCH", f"{BASE}/notes/broken", 422, title="x") == (
        "invalid_header"
    )
    assert api.forge.text(REPO, "knowledge/shopping.md") == SHOPPING


@pytest.mark.asyncio
async def test_a_whole_text_replaces_only_the_version_that_was_read(api):
    read = await api.get(NOTE)
    api.forge.write_outside(REPO, "knowledge/shopping.md", SHOPPING + "- [ ] Eggs\n")
    refused = await _send(
        api, "PATCH", NOTE, expect=412, body="All new\n", version=read["version"]
    )
    # The answer has the new text, although nobody told the index of it.
    now = refused["detail"]["note"]
    assert refused["detail"]["code"] == "version_changed"
    assert now["body"].endswith("- [ ] Eggs\n")
    assert (await api.get(NOTE))["version"] == now["version"]
    done = await _send(
        api,
        "PATCH",
        NOTE,
        headers={"If-Match": f'"{now["version"]}"'},
        body="All new\r\nand exact",
    )
    assert done["body"] == "All new\r\nand exact"
    text = api.forge.text(REPO, "knowledge/shopping.md")
    assert text == SHOPPING.split("# Shopping")[0] + "All new\r\nand exact"
    forced = await _send(api, "PATCH", NOTE, body="Mine\n", version="*")
    assert forced["body"] == "Mine\n"
    # A small change with an old version is refused as well: that was asked for.
    assert await _code(api, "PATCH", NOTE, 412, append="x", version="a" * 40) == (
        "version_changed"
    )


@pytest.mark.asyncio
async def test_a_delete_and_what_stays(api):
    version = (await api.get(NOTE))["version"]
    assert await _code(api, "DELETE", NOTE, 412, headers={"If-Match": '"abc"'}) == (
        "version_changed"
    )
    gone = await _send(api, "DELETE", NOTE, headers={"If-Match": f'"{version}"'})
    assert gone["deleted"] is True and gone["previous_version"] == version
    assert (gone["id"], gone["path"]) == ("shopping", "knowledge/shopping.md")
    assert api.forge.text(REPO, "knowledge/shopping.md") is None
    assert await _code(api, "DELETE", NOTE, 404) == "not_found"
    assert await api.refused("GET", NOTE, ANNA, 404) == "not_found"
    assert not (await api.search(query="milk", mode="words"))["hits"]


@pytest.mark.asyncio
async def test_what_only_the_owner_may_do(api):
    api.people.roles[HOME, BEN] = "editor"
    charter = "knowledge/charter.md"
    api.forge.write_outside(REPO, charter, "---\ntype: charter\n---\n# Charter\n")
    api.forge.write_outside(
        REPO, "knowledge/job.md", "---\ntype: issue\ntags: [ready]\n---\n# Job\n"
    )
    await api.sweep()
    everything = [
        ("PATCH", NOTE, {"tags_add": ["ready"]}),
        ("PATCH", NOTE, {"type": "charter"}),
        ("PATCH", f"{BASE}/notes/job", {"tags": ["other"]}),
        ("PATCH", f"{BASE}/notes/charter", {"append": "New rule"}),
        ("DELETE", f"{BASE}/notes/charter", {}),
        ("DELETE", f"{BASE}/notes/job", {}),
        ("POST", f"{BASE}/notes", {"title": "T", "tags": ["parallel-safe"]}),
    ]
    for method, path, body in everything:
        assert await _code(api, method, path, 403, who=BEN, **body) == "owner_only", (
            path
        )
    raw = f"{BASE}/files/{charter}"
    for method, content in (("PUT", b"# No charter\n"), ("DELETE", None)):
        answer = await api.ask(
            method, raw, BEN, 403, content=content, headers={"If-Match": "*"}
        )
        assert answer["detail"]["code"] == "owner_only"
    # An editor may work on the ticket as long as the release stays.
    await _send(api, "PATCH", f"{BASE}/notes/job", who=BEN, append="Seen")
    for method, path, body in everything[:3]:
        await _send(api, method, path, **body)
    assert "ready_at:" in api.forge.text(REPO, "knowledge/shopping.md")


@pytest.mark.asyncio
async def test_who_may_not_write(api):
    body = {"append": "x"}
    assert await _code(api, "PATCH", NOTE, 403, who=BEN, **body) == "read_only"
    reader = api.people.token(ANNA, f"knowledge:read:{HOME}")
    await _send(api, "PATCH", NOTE, who=reader, expect=403, **body)
    general = api.people.token(ANNA, "knowledge:read")
    await _send(api, "PATCH", NOTE, who=general, expect=403, **body)
    connected = f"/bases/{CONNECTED}/notes"
    assert await _code(api, "POST", connected, 501, title="x") == "not_supported_here"

    api.people.projects[HOME]["status"] = "archived"
    assert await _code(api, "PATCH", NOTE, 409, **body) == "archived"
    assert await _code(api, "POST", f"{BASE}/notes", 409, title="x") == "archived"
    assert (await _send(api, "DELETE", NOTE))["deleted"] is True


@pytest.mark.asyncio
async def test_a_file_byte_for_byte(api):
    path = f"{BASE}/files/knowledge/sub folder/exact.md"
    text = "---\r\nid: exact\r\ndue:   2027-01-01  # soon\r\n---\r\n# Exact\r\n\r\nü"
    made = await api.ask(
        "PUT", path, content=text.encode(), headers={"If-None-Match": "*"}
    )
    assert (made["id"], made["properties"]["due"]) == ("exact", "2027-01-01")
    token = api.people.token(ANNA, "knowledge:read")
    raw = await api.http.get(
        f"/api/knowledge{path}", headers={"Authorization": f"Bearer {token}"}
    )
    assert raw.content == text.encode()
    assert raw.headers["etag"] == f'"{made["version"]}"'
    assert raw.headers["x-content-type-options"] == "nosniff"

    async def put(content, status, **headers):
        named = {k.replace("_", "-"): v for k, v in headers.items()}
        answer = await api.ask(
            "PUT", path, status=status, content=content, headers=named
        )
        return answer.get("detail", {}).get("code")

    assert await put(b"# New", 428) == "version_required"
    assert await put(b"# New", 412, If_None_Match="*") == "version_changed"
    assert await put(b"# New", 412, If_Match='"old"') == "version_changed"
    assert await put(b"---\nid: other\n---\n", 422, If_Match="*") == "id_fixed"
    assert await put(b"---\na: [\n---\n", 422, If_Match="*") == "invalid_header"
    assert await put(b"\xff", 422, If_Match="*") == "invalid_text"
    assert await put(b"x" * 1_000_001, 413, If_Match="*") == "note_too_large"
    # The same bytes again need no version, and make no commit.
    commits = len(api.forge.repos[REPO].commits)
    assert await put(text.encode(), 200) is None
    assert len(api.forge.repos[REPO].commits) == commits
    twin = await api.ask(
        "PUT", f"{BASE}/files/knowledge/party.md", status=409, content=b"# Party 2"
    )
    assert twin["detail"]["code"] == "id_exists"
    # A file nobody can read as a note can be repaired and removed.
    broken = f"{BASE}/files/knowledge/broken.md"
    fixed = await api.ask(
        "PUT", broken, content=b"# Whole\n", headers={"If-Match": "*"}
    )
    assert (fixed["id"], fixed["title"]) == ("broken", "Whole")
    assert (await api.ask("DELETE", broken))["deleted"] is True
    assert await api.refused("GET", broken, ANNA, 404) == "not_found"


# =============================================================================
# Repeating
# =============================================================================


@pytest.mark.asyncio
async def test_the_same_key_makes_one_note(api):
    body = {"title": "Roof", "body": "Fix it", "idempotency_key": "k-1"}
    first = await _send(api, "POST", f"{BASE}/notes", expect=201, **body)
    again = await _send(api, "POST", f"{BASE}/notes", expect=201, **body)
    assert (first["repeated"], again["repeated"]) == (False, True)
    assert (again["id"], again["commit"]) == (first["id"], first["commit"])
    other = {**body, "body": "Another text"}
    assert await _code(api, "POST", f"{BASE}/notes", 409, **other) == (
        "idempotency_key_reused"
    )
    # Two at the same moment are one as well, and an append does not double.
    appended = {"append": "- [ ] Tiles", "idempotency_key": "k-2"}
    answers = await asyncio.gather(
        *(_send(api, "PATCH", f"{BASE}/notes/roof", **appended) for _ in range(4))
    )
    assert sorted(a["repeated"] for a in answers) == [False, True, True, True]
    assert api.forge.text(REPO, "knowledge/roof.md").count("Tiles") == 1
    # A refused request leaves the key free.
    refused = {"append": "x", "section": "No", "idempotency_key": "k-3"}
    await _code(api, "PATCH", f"{BASE}/notes/roof", 422, **refused)
    await _send(api, "PATCH", f"{BASE}/notes/roof", append="x", idempotency_key="k-3")


@pytest.mark.asyncio
async def test_a_lost_answer_of_the_forge_is_no_second_change(api):
    api.forge.script("lose_answer")
    done = await _send(api, "PATCH", NOTE, append="- [ ] Soap")
    assert done["commit"] == api.forge.repos[REPO].commits[-1].sha
    api.forge.script("collide", "collide", "lose_answer")
    done = await _send(api, "PATCH", NOTE, append="- [ ] Eggs")
    text = api.forge.text(REPO, "knowledge/shopping.md")
    assert (text.count("Soap"), text.count("Eggs")) == (1, 1)
    assert done["version"] == _version(text)


@pytest.mark.asyncio
async def test_a_commit_that_lands_late_is_not_made_twice(api):
    """No answer, and no trace of the commit either; it lands before the next
    attempt reads the branch."""
    commit, late = api.forge.commit_files, []

    async def no_answer(*what):
        late.append(what)
        return FilesCommit("unanswered")

    async def the_branch(*args):
        if late:
            await commit(*late.pop())
        return await tree(*args)

    tree = api.forge.list_tree
    with (
        patch.object(
            api.forge, "commit_files", AsyncMock(side_effect=no_answer)
        ) as sent,
        patch.object(api.forge, "list_tree", the_branch),
    ):
        done = await _send(api, "PATCH", NOTE, append="- [ ] Soap")
        assert sent.await_count == 1
    text = api.forge.text(REPO, "knowledge/shopping.md")
    assert text.count("Soap") == 1
    assert (done["version"], done["commit"]) == (
        _version(text),
        api.forge.repos[REPO].commits[-1].sha,
    )


@pytest.mark.asyncio
async def test_without_any_answer_nobody_claims_that_nothing_happened(api):
    never = AsyncMock(return_value=FilesCommit("unanswered"))
    body = {"append": "- [ ] Soap", "idempotency_key": "k"}
    with patch.object(api.forge, "commit_files", never):
        refused = await _send(api, "PATCH", NOTE, expect=503, **body)
    assert "may have been written" in refused["detail"]["message"]
    # The repeat finds that it was not, and need not wait to say so.
    done = await _send(api, "PATCH", NOTE, **body)
    assert done["repeated"] is False
    assert api.forge.text(REPO, "knowledge/shopping.md").count("Soap") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("dies", ["before the commit", "after the commit"])
async def test_the_server_dies_in_between(api, dies):
    """The repeat reads in Git whether the first request got that far."""
    body = {"append": "- [ ] Soap", "idempotency_key": "k"}

    class Died(BaseException):
        pass

    if dies == "before the commit":
        victim = patch.object(api.forge, "commit_files", AsyncMock(side_effect=Died))
    else:
        victim = patch.object(kb_write_requests, "finish", AsyncMock(side_effect=Died))
    with victim, pytest.raises(BaseException) as raised:
        await _send(api, "PATCH", NOTE, **body)
    assert "Died" in repr(raised.value)
    # Whoever repeats it waits until the first can no longer be running.
    await api.pool.execute(
        "UPDATE knowledge_write_requests SET started_at = now() - interval '1 hour'"
    )
    done = await _send(api, "PATCH", NOTE, **body)
    assert done["repeated"] is (dies == "after the commit")
    assert api.forge.text(REPO, "knowledge/shopping.md").count("Soap") == 1
    # The answer shows the new text, although the first never stored it.
    assert done["body"].count("Soap") == 1
    assert done["commit"] == api.forge.repos[REPO].commits[-1].sha


@pytest.mark.asyncio
async def test_a_forge_that_does_not_answer(api):
    api.forge.down = True
    assert await _code(api, "PATCH", NOTE, 503, append="x") == "storage_unavailable"
    api.forge.down = False
    api.forge.script(*["collide"] * 5)
    assert await _code(api, "PATCH", NOTE, 503, append="x") == "storage_unavailable"
    assert api.forge.text(REPO, "knowledge/shopping.md") == SHOPPING
    # Reading goes on, and nothing of it is written later.
    assert (await api.get(NOTE))["body"].startswith("# Shopping")
    await api.sweep()
    assert api.forge.text(REPO, "knowledge/shopping.md") == SHOPPING


# =============================================================================
# Many at once
# =============================================================================


def _slow_forge(api):
    """Commits take a moment, and of those that overlap one lands."""
    commit, busy = api.forge.commit_files, set()

    async def commit_files(repo, branch, files, message):
        crowded = bool(busy)
        busy.add(message)
        await asyncio.sleep(0.01)
        busy.discard(message)
        if crowded:
            api.forge.script("collide")
        return await commit(repo, branch, files, message)

    return patch.object(api.forge, "commit_files", commit_files)


@pytest.mark.asyncio
@pytest.mark.parametrize("orchestrators", [1, 2])
async def test_twenty_ticks_and_an_agent_that_rewrites(api, orchestrators):
    lines = "".join(f"- [ ] Item {n:02}\n" for n in range(20))
    await _send(api, "PATCH", NOTE, body=f"# Shopping\n\n{lines}", version="*")
    kb = KnowledgeBase(id=HOME, name="Home", role="owner")
    desks = [api.service() for _ in range(orchestrators)]

    async def tick(n: int):
        await asyncio.sleep(n % 5 * 0.01)
        for _patience in range(10):
            try:
                return await run(
                    Change(
                        "shopping",
                        edits=(
                            TextEdit(
                                f"- [ ] Item {n:02}",
                                f"- [x] Item {n:02}",
                                whole_line=True,
                            ),
                        ),
                    ),
                    kb,
                    actor=Actor(ANNA, "api"),
                    dependencies=desks[n % orchestrators],
                )
            except Exception as error:
                # With two orchestrators the forge may turn one away five times.
                if getattr(error, "status_code", None) != 503 or orchestrators == 1:
                    raise

    async def agent():
        """Reads the note and replaces its whole text, as kb_update does."""
        done = 0
        for _ in range(60):
            text = api.forge.text(REPO, "knowledge/shopping.md")
            result = await kb_materialize.materialize_knowledge_change(
                postgres_db=api.ledger,
                gitea_client=api.forge,
                project_id=str(HOME),
                slug="shopping",
                change=kb_materialize.NoteChange(
                    content=text.split("---\n", 2)[2] + f"Agent {done}\n"
                ),
                expected_blob_sha=_version(text),
                store=api.store,
            )
            done += result["status"] == "committed"
            if done == 2:
                return done
            await asyncio.sleep(0.02)
        return done

    with _slow_forge(api):
        *answers, rewrites = await asyncio.gather(
            *(tick(n) for n in range(20)), agent()
        )
    text = api.forge.text(REPO, "knowledge/shopping.md")
    assert text.count("- [x] Item") == 20, text
    assert rewrites == 2 and "Agent 1" in text
    assert all(a["commit"] for a in answers)
    # The index ends at the newest text, whoever stored last.
    assert (await api.get(NOTE))["version"] == _version(text)


@pytest.mark.asyncio
async def test_new_notes_at_once_do_not_share_an_id(api):
    kb = KnowledgeBase(id=HOME, name="Home", role="owner")
    desks = [api.service(), api.service()]

    async def create(n: int):
        try:
            return await run(
                Create("Same title", f"Text {n}"),
                kb,
                actor=Actor(ANNA, "api"),
                dependencies=desks[n % 2],
            )
        except Exception as error:
            return error.detail["code"]

    with _slow_forge(api):
        answers = await asyncio.gather(*(create(n) for n in range(6)))
    assert sorted(a for a in answers if isinstance(a, str)) == ["id_exists"] * 5
    assert len([p for p in api.forge.repos[REPO].files if "same-title" in p]) == 1


@pytest.mark.asyncio
async def test_an_agent_finds_the_change_and_its_vectors_follow(api):
    await _send(api, "PATCH", NOTE, append="A celebration with guests.")
    state = (await api.get(NOTE))["index"]
    assert state == {"text": "ready", "embedding": "pending"}
    await embed_due_notes(api.store, api.embeddings)
    assert (await api.get(NOTE))["index"]["embedding"] == "ready"
    # The next sweep finds nothing to do for it.
    assert (await api.sweep())["upserted"] == 0
