"""Follow notes across pushes and API writes, with a real index and request ledger."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest

from orchestrator.services import kb_history, kb_materialize, kb_note_commands
from orchestrator.services.kb_changes import encode_cursor
from shared.runtime.services.knowledge_store import KnowledgeStore
from shared.runtime.services.forge import FileRead
from tests._forge_fake import blob_id
from tests._kb_api import (  # noqa: F401 - postgres and stage are fixtures
    ANNA,
    BASE,
    BEN,
    CONNECTED,
    FILES,
    HOME,
    REPO,
    WORK,
    postgres,
    stage,
)

pytestmark = pytest.mark.asyncio

NOTES = f"{BASE}/notes"
DELETED = f"{BASE}/deleted"
SHOPPING = "knowledge/shopping.md"
PARTY = "knowledge/family/party.md"
BROKEN = FILES["knowledge/broken.md"]


def note(name: str, text: str = "Soup") -> str:
    return f"---\nid: {name}\n---\n# {text}\n"


def head(api):
    return api.forge.repos[REPO].commits[-1].sha


async def versions(api, name, **query):
    return (await api.get(f"{NOTES}/{name}/versions", **query))["versions"]


async def restore(api, name, *, status=200, who=ANNA, headers=None, **body):
    return await api.ask(
        "POST", f"{NOTES}/{name}/restore", who, status, json=body, headers=headers
    )


async def test_one_history_including_a_move_and_a_deletion(api):
    api.people.users[ANNA]["display_name"] = "Chef"
    job, session = str(uuid4()), str(uuid4())
    user = {"id": ANNA, "name": "Chef"}
    author = {"id": None, "name": "srw-admin"}
    path, moved = "knowledge/menu.md", "knowledge/party/menu.md"
    names = f"{NOTES}/menu"
    expected = []

    def record(change, via="api", by=user, *, at=path, job_id=None, session_id=None):
        text = api.forge.text(REPO, at)
        expected.append(
            (
                head(api),
                change,
                via,
                by,
                at,
                blob_id(text) if text else None,
                job_id,
                session_id,
            )
        )

    await api.ask("POST", NOTES, status=201, json={"title": "Menu"})
    record("created")
    await api.ask("PATCH", names, json={"append": "Soup"})
    record("changed")
    api.forge.push(
        REPO,
        {path: note("menu", "Soup and bread")},
        message=f"kb: menu\n\nSRW-Via: agent\nSRW-Job: {job}\nSRW-Session: {session}",
    )
    record("changed", "agent", None, job_id=job, session_id=session)
    pushed = api.forge.push(REPO, {path: note("menu", "Bread")}, message="Shorter")
    record("changed", "git", author)
    api.forge.push(REPO, {path: None, moved: note("menu", "Rolls")})
    record("moved", "git", author, at=moved)
    await api.sweep()
    edited = await api.ask("PATCH", names, json={"append": "Drinks"})
    record("changed", at=moved)
    await api.ask("DELETE", names)
    record("deleted", at=moved)
    assert (await api.get(names, commit=pushed))["path"] == path
    assert (await versions(api, "menu"))[0]["title"] is None
    await restore(api, "menu")
    record("restored", at=moved)
    await api.ask("PATCH", names, json={"append": "Water"})
    record("changed", at=moved)

    answer = await api.get(f"{names}/versions")
    keys = ("commit", "change", "via", "by", "path", "version", "job_id", "session_id")
    history = answer["versions"][::-1]
    assert [tuple(item[k] for k in keys) for item in history] == expected
    assert answer["cursor"] is None and answer["id"] == "menu"
    assert history[4]["moved_from"] == path
    assert history[7]["restored_from"] == edited["commit"]
    assert history[7]["message"] == "kb: restore menu"

    # Every boundary is also a valid place to resume.
    query = {}
    for expected_version in answer["versions"]:
        page = await api.get(f"{names}/versions", limit=1, **query)
        assert page["versions"] == [expected_version]
        query = {"cursor": page["cursor"]}
    assert query["cursor"] is None


@pytest.mark.parametrize("limit", [3, 50])
async def test_every_version_once_while_people_write(api, limit):
    wanted = []
    for i in range(130):
        wanted.append(api.forge.write_outside(REPO, "knowledge/pie.md", f"# Pie {i}"))
    query, seen = {}, []
    while True:
        before = api.forge.reads
        page = await api.get(f"{NOTES}/pie/versions", limit=limit, **query)
        assert api.forge.reads - before <= limit + 10
        seen.extend(v["commit"] for v in page["versions"])
        if page["cursor"] is None:
            break
        assert len(page["versions"]) == limit and len(seen) < len(wanted)
        api.forge.write_outside(REPO, "knowledge/pie.md", f"# New {len(seen)}")
        query = {"cursor": page["cursor"]}
    assert seen == wanted[::-1]


async def test_a_long_gap_on_a_reused_path_can_be_paged_too(api):
    original = api.forge.write_outside(REPO, "knowledge/pie.md", "# Pie")
    other = [
        api.forge.write_outside(REPO, "knowledge/pie.md", note("cake", f"Cake {i}"))
        for i in range(130)
    ]
    latest = api.forge.write_outside(REPO, "knowledge/pie.md", "# New pie")
    query, seen = {}, []
    while True:
        before = api.forge.reads
        page = await api.get(f"{NOTES}/pie/versions", limit=2, **query)
        assert api.forge.reads - before < 30
        seen.extend(v["commit"] for v in page["versions"])
        if page["cursor"] is None:
            break
        api.forge.write_outside(REPO, "knowledge/pie.md", f"# More {api.forge.reads}")
        query = {"cursor": page["cursor"]}
    assert seen == [latest, other[0], original]


async def test_ids_change_places_then_the_path_is_used_again(api):
    a, b = "knowledge/a.md", "knowledge/b.md"
    first = api.forge.push(REPO, {a: note("soup"), b: note("cake")})
    await api.sweep()
    swap = api.forge.push(REPO, {a: note("cake", "Pie"), b: note("soup", "Stew")})
    for name, old, new in (("soup", a, b), ("cake", b, a)):
        # No sweep since the exchange.
        changed, original = await versions(api, name)
        assert (changed["change"], changed["moved_from"], changed["path"]) == (
            "moved",
            old,
            new,
        )
        assert original["commit"] == first
        assert (await api.get(f"{NOTES}/{name}", commit=swap))["path"] == new
    await api.sweep()
    assert not (await api.get(DELETED))["notes"]
    # The body and title do not change, only the id does.
    end = api.forge.write_outside(REPO, b, note("salad", "Stew"))
    assert [n["id"] for n in (await api.get(DELETED))["notes"]] == ["soup"]
    api.forge.write_outside(REPO, b, None)
    api.forge.write_outside(REPO, b, note("bread", "Bread"))
    history = await versions(api, "soup")
    assert [v["commit"] for v in history] == [end, swap, first]
    assert history[0]["change"] == "deleted" and history[0]["version"] is None
    assert [v["change"] for v in await versions(api, "bread")] == ["created"]
    assert (
        await api.refused("GET", f"{NOTES}/soup?commit={end}", ANNA, 404)
        == "version_not_found"
    )
    assert (await restore(api, "soup", status=409))["detail"]["path"] == b
    restored = await restore(api, "soup", path="knowledge/dinner.md")
    assert restored["body"] == "# Stew\n"
    assert [v["change"] for v in await versions(api, "soup")] == [
        "restored",
        "deleted",
        "moved",
        "created",
    ]


async def test_reorganisation_reads_archives_and_follows_the_id(api):
    old = {f"knowledge/a-{i}.md": note(f"item-{i}") for i in range(60)}
    before = api.forge.push(REPO, old)
    new = {f"knowledge/lists/b-{i}.md": note(f"item-{i}", "New") for i in range(60)}
    api.forge.push(REPO, {**dict.fromkeys(old), **new})
    with patch.object(
        api.forge, "download_repo_archive", wraps=api.forge.download_repo_archive
    ) as download:
        moved, made = await versions(api, "item-59")
    assert download.await_count == 2
    assert (moved["moved_from"], made["commit"]) == ("knowledge/a-59.md", before)


async def test_only_moves_in_the_last_paragraph_inside_knowledge_count(api):
    path = "knowledge/bowl.md"
    later = "knowledge/cup.md"
    api.forge.write_outside(REPO, path, note("bowl"))
    wrong = 'SRW-Moved: ["knowledge/shopping.md", "knowledge/cup.md"]'
    message = f'First\n{wrong}\n\nSRW-Moved: invalid\nSRW-Moved: ["memory/anna.md", "{later}"]\nSRW-Moved: ["knowledge/missing.md", "{later}"]'
    api.forge.push(REPO, {later: note("bowl", "Cream"), path: None}, message=message)
    with patch.object(
        api.forge, "read_text_file", wraps=api.forge.read_text_file
    ) as read:
        moved, created = await versions(api, "bowl")
    assert all(call.args[1].startswith("knowledge/") for call in read.await_args_list)
    assert moved["moved_from"] == created["path"] == path
    assert moved["message"] == f"First\n{wrong}"
    # A recorded move can name a source that the commit did not take away.
    new = "knowledge/jug.md"
    api.forge.push(
        REPO,
        {new: note("bowl", "Water")},
        message=f'Move\n\nSRW-Moved: ["{path}", "knowledge/tea.md"]\nSRW-Moved: ["{later}", "{new}"]',
    )
    api.forge.write_outside(REPO, later, None)
    assert (await versions(api, "bowl"))[0]["moved_from"] == later


async def test_old_srw_messages_and_bad_values(api):
    missing = str(uuid4())
    for i, message in enumerate(
        (
            "kb: bowl",
            "kb: bowl (job 1a2b3c4d)",
            "Stir\n\nSRW-User: no\nSRW-Via: agent\nSRW-Job: no\nSRW-Session: no\nSRW-Restored: no",
            f"Serve\n\nSRW-User: {missing}\nSRW-Via: mcp",
            f"Eat\n\nSRW-User: {ANNA}\nSRW-Via: cockpit",
        )
    ):
        api.forge.push(REPO, {"knowledge/bowl.md": str(i)}, message=message)
    api.people.users[ANNA]["display_name"] = "cook@example.test"
    result = (await versions(api, "bowl"))[::-1]
    assert [v["via"] for v in result] == [None, "agent", "agent", "mcp", "cockpit"]
    assert [v["by"] for v in result] == [
        None,
        None,
        None,
        {"id": missing, "name": None},
        {"id": ANNA, "name": None},
    ]
    assert all(result[2][k] is None for k in ("job_id", "session_id", "restored_from"))


async def test_invalid_cursors_and_a_forge_failure_mid_page(api):
    url = f"{NOTES}/shopping/versions"
    for i in range(25):
        api.forge.write_outside(REPO, SHOPPING, f"# List {i}")
    for path in (
        PARTY,
        "memory/anna.md",
        "knowledge/../memory/anna.md",
        "knowledge/%2e%2e/memory/anna.md",
    ):
        cursor = encode_cursor(
            str(HOME), "shopping", head(api), path, 0, True, head(api), False
        )
        assert (await api.get(url, status=422, cursor=cursor))["detail"][
            "code"
        ] == "invalid_cursor"
    for path in (url, DELETED):
        assert (await api.get(path, status=422, cursor="bad"))["detail"][
            "code"
        ] == "invalid_cursor"
    for path, limit in ((url, 0), (url, 51), (DELETED, 201)):
        await api.get(path, status=422, limit=limit)
    assert (
        await api.refused("GET", f"{NOTES}/missing/versions", ANNA, 404) == "not_found"
    )
    read = api.forge.read_text_file
    current = most = calls = 0

    async def failing(*args, **kwargs):
        nonlocal current, most, calls
        calls += 1
        current += 1
        most = max(current, most)
        await asyncio.sleep(0)
        current -= 1
        if calls > 10:
            return FileRead("unavailable")
        return await read(*args, **kwargs)

    with patch.object(api.forge, "read_text_file", failing):
        assert await api.refused("GET", url, ANNA, 503) == "storage_unavailable"
    assert 1 < most <= 8


async def test_old_note_and_bytes_at_an_unrelated_commit(api):
    path = "knowledge/dishes/pasta.md"
    text = "---\r\ntitle:   Fresh pasta # keep\r\n---\r\n# Noodles\r\nü"
    created = api.forge.write_outside(REPO, path, text)
    then = api.forge.write_outside(REPO, "knowledge/pot.md", "# Pot")
    api.forge.push(REPO, {path: None, "knowledge/pasta.md": note("pasta")})
    url = f"{NOTES}/pasta"
    file = f"{BASE}/files/{path}"
    state = await api.get(url, BEN, commit=then)
    assert (state["path"], state["body"], state["version"]) == (
        path,
        "# Noodles\r\nü",
        blob_id(text),
    )
    assert state["commit"] == then
    assert state["modified_at"] == (await api.get(url, commit=created))["modified_at"]
    assert state["index"] is state["links"] is None
    assert state["access"] == {"can_edit": False, "can_delete": False}
    raw = await api.http.get(
        f"/api/knowledge{file}?commit={then}",
        headers={"Authorization": "Bearer " + api.people.token(ANNA, "knowledge:read")},
    )
    assert raw.content == text.encode() and raw.headers["etag"] == f'"{blob_id(text)}"'
    for route in (file, url):
        for commit, status, code in (
            ("bad", 422, "invalid_parameter"),
            ("a" * 40, 404, "version_not_found"),
            (api.forge.repos[REPO].commits[0].sha, 404, "version_not_found"),
        ):
            assert await api.refused(
                "GET", f"{route}?commit={commit}", ANNA, status
            ) == ("not_found" if route == file and status == 404 else code)
    assert (
        await api.refused("GET", f"{url}?commit={then}&include=", ANNA, 422)
        == "invalid_parameter"
    )
    assert (
        await api.refused(
            "GET", f"{BASE}/files/memory/anna.md?commit={then}", ANNA, 422
        )
        == "invalid_path"
    )

    copy = await restore(api, "pasta", commit=then, id="spaghetti")
    assert copy["path"] == "knowledge/dishes/spaghetti.md"
    assert api.forge.text(REPO, copy["path"]) == text
    assert "SRW-Moved:" not in api.forge.log(REPO)[0]
    done = await restore(api, "pasta", commit=then, version="*", message="Fresh again")
    assert done["path"] == "knowledge/pasta.md"
    assert api.forge.text(REPO, done["path"]) == text
    assert api.forge.log(REPO)[0].startswith("Fresh again\n\n")
    assert (await versions(api, "pasta"))[0]["restored_from"] == then


async def test_restore_refusals_and_no_change(api):
    commit = head(api)
    for extra, status, code in (
        ({"commit": "main"}, 422, "invalid_parameter"),
        ({"commit": "0" * 40}, 404, "version_not_found"),
        ({"path": SHOPPING, "version": "*"}, 422, "invalid_parameter"),
        ({}, 428, "version_required"),
        ({"id": "other", "version": "*"}, 422, "invalid_parameter"),
        ({"id": "../x"}, 422, "invalid_id"),
        ({"id": ""}, 422, "invalid_id"),
        ({"id": "shopping"}, 422, "invalid_parameter"),
        ({"id": "party"}, 409, "id_exists"),
        ({"id": "y", "path": PARTY}, 409, "path_exists"),
        ({"id": "y", "path": "memory/y.md"}, 422, "invalid_path"),
        ({"version": "stale"}, 412, "version_changed"),
    ):
        result = await restore(
            api, "shopping", status=status, **{"commit": commit, **extra}
        )
        assert result["detail"]["code"] == code
    await restore(api, "shopping", status=422, commit=commit, hidden=True)
    await restore(
        api,
        "shopping",
        status=422,
        commit=commit,
        version="*",
        headers={"If-Match": "wrong"},
    )
    assert (await restore(api, "shopping", status=422))["detail"][
        "code"
    ] == "invalid_parameter"
    assert (await restore(api, "absent", status=404))["detail"][
        "code"
    ] == "version_not_found"
    result = await restore(api, "shopping", commit=commit, headers={"If-Match": "*"})
    assert (
        result["already_applied"] and result["commit"] is None and head(api) == commit
    )

    huge = api.forge.write_outside(REPO, SHOPPING, "x" * 1_000_001)
    assert (await restore(api, "shopping", commit=huge, id="big", status=413))[
        "detail"
    ]["code"] == "note_too_large"
    api.people.projects[HOME]["status"] = "archived"
    assert (await restore(api, "shopping", commit=commit, version="*", status=409))[
        "detail"
    ]["code"] == "archived"


async def test_restoring_or_removing_a_protected_header_needs_the_owner(api):
    api.people.roles[HOME, BEN] = "editor"
    ordinary = head(api)
    for protected in ("type: charter", "tags: [ready]", "tags: [parallel-safe]"):
        special = api.forge.write_outside(
            REPO, SHOPPING, f"---\n{protected}\n---\nCheck\n"
        )
        for commit in (ordinary, special):
            if commit == special:
                api.forge.write_outside(REPO, SHOPPING, FILES[SHOPPING])
            result = await restore(
                api, "shopping", who=BEN, status=403, commit=commit, version="*"
            )
            assert result["detail"]["code"] == "owner_only"


async def test_guard_after_an_intervening_edit_and_a_lost_answer(api):
    old = head(api)
    changed = await api.ask("PATCH", f"{NOTES}/shopping", json={"append": "Rice"})
    api.forge.before_commit = lambda: api.forge.write_outside(
        REPO, SHOPPING, "# Flour\n"
    )
    result = await restore(
        api, "shopping", status=412, commit=old, version=changed["version"]
    )
    assert result["detail"]["note"]["body"] == "# Flour\n"
    api.forge.script("collide", "lose_answer")
    flour = blob_id("# Flour\n")
    args = {
        "commit": old,
        "idempotency_key": "flour",
        "headers": {"If-Match": f'"{flour}"'},
    }
    with patch.object(api.forge, "get_commits", wraps=api.forge.get_commits) as commits:
        done = await restore(api, "shopping", **args)
    assert len([c for c in commits.await_args_list if c.kwargs.get("path")]) == 1
    assert done["previous_version"] == blob_id("# Flour\n")
    again = await restore(api, "shopping", **args)
    assert again["repeated"] and again["commit"] == done["commit"]
    assert sum("SRW-Restored: " in m for m in api.forge.log(REPO)) == 1


async def test_access_on_every_route(api):
    commit = head(api)
    reader = api.people.token(ANNA, f"knowledge:read:{HOME}")
    writer = api.people.token(ANNA, f"knowledge:write:{HOME}")
    other = api.people.token(ANNA, f"knowledge:write:{WORK}")
    for route in (
        "/notes/shopping/versions",
        "/deleted",
        f"/notes/shopping?commit={commit}",
        f"/files/{SHOPPING}?commit={commit}",
    ):
        for token, status in ((reader, 200), (other, 403)):
            reply = await api.http.get(
                f"/api/knowledge{BASE}{route}",
                headers={"Authorization": f"Bearer {token}"},
            )
            assert reply.status_code == status
        assert (
            await api.refused("GET", f"/bases/{CONNECTED}{route}", ANNA, 501)
            == "not_supported_here"
        )
    await api.get(f"{NOTES}/shopping/versions", BEN)
    for who in (BEN, reader, other):
        await restore(api, "shopping", who=who, status=403, commit=commit, version="*")
    assert (await restore(api, "shopping", who=writer, commit=commit, version="*"))[
        "already_applied"
    ]
    assert (
        await api.refused(
            "POST", f"/bases/{CONNECTED}/notes/shopping/restore", ANNA, 501, json={}
        )
        == "not_supported_here"
    )


async def test_deletions_seen_by_api_push_and_sweep_and_restored_elsewhere(api):
    gone = await api.ask("DELETE", f"{NOTES}/party")
    (item,) = (await api.get(DELETED))["notes"]
    assert datetime.fromisoformat(item.pop("deleted_at")).tzinfo
    assert item == {
        "id": "party",
        "title": "Summer party",
        "type": "plan",
        "status": "active",
        "tags": ["family", "party"],
        "path": PARTY,
        "version": gone["previous_version"],
    }
    await restore(api, "party")
    assert not (await api.get(DELETED))["notes"]
    await api.ask("DELETE", f"{NOTES}/party")
    api.forge.write_outside(REPO, SHOPPING, None)
    await api.sweep()
    api.forge.write_outside(REPO, "knowledge/old.md", None)
    query, ids = {}, []
    while True:
        page = await api.get(DELETED, limit=1, **query)
        ids.extend(n["id"] for n in page["notes"])
        if page["cursor"] is None:
            break
        query = {"cursor": page["cursor"]}
    assert ids == ["old", "shopping", "party"]
    path = "knowledge/recovered.md"
    done = await restore(api, "party", path=path, idempotency_key="back")
    assert done["id"] == "party" and done["path"] == path
    assert (await restore(api, "party", path=path, idempotency_key="back"))["repeated"]
    assert f"SRW-Moved: {json.dumps([PARTY, path])}" in api.forge.log(REPO)[0]
    assert [v["change"] for v in await versions(api, "party")] == [
        "restored",
        "deleted",
        "restored",
        "deleted",
        "created",
    ]
    assert [n["id"] for n in (await api.get(DELETED))["notes"]] == ids[:-1]


async def test_a_broken_header_is_a_version_but_not_a_deletion(api):
    broken = api.forge.write_outside(REPO, PARTY, BROKEN)
    assert not (await api.get(DELETED))["notes"]
    url = f"{NOTES}/party"
    refusal = (await api.get(url, commit=broken, status=422))["detail"]
    assert (refusal["code"], refusal["path"]) == ("invalid_header", PARTY)
    assert (await restore(api, "party", commit=broken, status=422))["detail"][
        "code"
    ] == "invalid_header"
    api.forge.write_outside(REPO, PARTY, FILES[PARTY])
    fixed, bad, made = await versions(api, "party")
    assert fixed["change"] == bad["change"] == "changed" and made["change"] == "created"
    assert bad["title"] is None and bad["error"] and bad["version"] == blob_id(BROKEN)
    api.forge.push(REPO, {PARTY: None, "knowledge/now/party.md": FILES[PARTY]})
    await api.sweep()
    assert (await api.get(url, commit=broken, status=422))["detail"]["path"] == PARTY
    assert not (await api.get(DELETED))["notes"]
    api.forge.down = True
    assert await api.refused("GET", DELETED, ANNA, 503) == "storage_unavailable"


async def test_removing_an_index_row_does_not_remove_the_file(api):
    await api.store.delete_kb_note(HOME, PARTY)
    assert not (await api.get(DELETED))["notes"]
    await api.sweep()
    assert not (await api.get(DELETED))["notes"]


async def test_an_explicit_id_is_still_found_at_a_broken_version_before_a_move(api):
    old = "knowledge/dessert.md"
    api.forge.write_outside(REPO, old, note("pie"))
    broken = api.forge.write_outside(REPO, old, BROKEN)
    api.forge.write_outside(REPO, old, note("pie", "Apples"))
    api.forge.push(REPO, {old: None, "knowledge/pie.md": note("pie", "Cherries")})
    await api.sweep()
    result = await api.get(f"{NOTES}/pie", commit=broken, status=422)
    assert result["detail"]["code"] == "invalid_header"
    assert result["detail"]["path"] == old
    result = await api.get(f"{NOTES}/dessert", commit=broken, status=404)
    assert result["detail"]["code"] == "version_not_found"


async def test_a_recreated_note_keeps_its_history_even_across_broken_states(api):
    api.forge.write_outside(REPO, SHOPPING, BROKEN)
    api.forge.write_outside(REPO, SHOPPING, BROKEN + "More\n")
    api.forge.write_outside(REPO, SHOPPING, None)
    api.forge.write_outside(REPO, SHOPPING, "# New list")
    result = await versions(api, "shopping")
    assert [v["change"] for v in result] == [
        "created",
        "deleted",
        "changed",
        "changed",
        "created",
    ]
    assert [bool(v["error"]) for v in result] == [False, False, True, True, False]


async def test_a_copy_changes_only_an_id_that_would_be_wrong(api):
    text = "---\r\nid: salad  # keep\r\ntitle:   Lunch\r\n---\r\nLettuce\r\n"
    commit = api.forge.write_outside(REPO, "knowledge/food/salad.md", text)
    copy = await restore(
        api, "salad", id="greens", commit=commit, path="knowledge/garden.md"
    )
    assert api.forge.text(REPO, copy["path"]) == text.replace("id: salad", "id: greens")
    assert (await versions(api, "greens"))[0]["change"] == "restored"
    assert (await versions(api, "salad"))[0]["change"] == "created"


async def test_intervening_move_to_a_different_filename_returns_the_new_text(api):
    old = head(api)
    changed = await api.ask("PATCH", f"{NOTES}/shopping", json={"append": "Bread"})
    moved = "knowledge/basket.md"
    api.forge.before_commit = lambda: api.forge.push(
        REPO, {SHOPPING: None, moved: note("shopping", "Rice")}
    )
    refused = await restore(
        api, "shopping", status=412, commit=old, version=changed["version"]
    )
    current = refused["detail"]["note"]
    assert current["path"] == moved and current["body"] == "# Rice\n"


async def test_restoring_a_version_from_before_a_move_joins_the_last_deletion(api):
    original = head(api)
    moved = "knowledge/today/shopping.md"
    api.forge.push(REPO, {SHOPPING: None, moved: note("shopping", "Rice")})
    await api.sweep()
    await api.ask("DELETE", f"{NOTES}/shopping")
    await restore(api, "shopping", commit=original)
    result = await versions(api, "shopping")
    assert [v["change"] for v in result] == ["restored", "deleted", "moved", "created"]
    assert result[0]["path"] == SHOPPING and result[0]["moved_from"] == moved


async def test_ready_date_needs_an_owner_even_when_the_tag_stays(api):
    api.people.roles[HOME, BEN] = "editor"
    early = "---\ntags: [ready]\nready_at: 2026-01-01\n---\n# Menu\n"
    commit = api.forge.write_outside(REPO, SHOPPING, early)
    api.forge.write_outside(REPO, SHOPPING, early.replace("01-01", "02-02"))
    refused = await restore(
        api, "shopping", who=BEN, status=403, commit=commit, version="*"
    )
    assert refused["detail"]["code"] == "owner_only"
    result = await api.ask(
        "PUT",
        f"{BASE}/files/{SHOPPING}",
        BEN,
        403,
        content=early,
        headers={"If-Match": "*"},
    )
    assert result["detail"]["code"] == "owner_only"


async def test_nul_in_route_query_or_body(api):
    assert await api.refused("GET", f"{NOTES}/pie%00", ANNA, 404) == "not_found"
    assert (
        await api.refused("GET", f"{NOTES}?tag=x%00&tag=y", ANNA, 422)
        == "invalid_parameter"
    )
    for field in ("idempotency_key", "message", "id", "path"):
        result = await restore(
            api, "shopping", status=422, commit=head(api), **{field: "pie\x00"}
        )
        assert result["detail"]["code"] == "invalid_parameter"


@pytest.mark.parametrize("skew", [False, True])
async def test_a_merge_walk_stays_in_the_same_log(api, skew):
    # Both branches descend from base. Git can list their common ancestor
    # before the right side when the committer clocks disagree.
    path = "knowledge/menu.md"
    base, right, left, merge = [
        api.forge.write_outside(REPO, path, text)
        for text in ("# Menu", note("pie"), "# Starter", "# Dinner")
    ]
    get = api.forge.get_commits

    async def history(*args, **kwargs):
        commits = await get(*args, **kwargs)
        for c in commits:
            if c["sha"] == merge:
                c["parents"] = [left, right]
            if c["sha"] == left:
                c["parents"] = [base]
        if kwargs["sha"] == left:
            return [c for c in commits if c["sha"] != right]
        if skew and kwargs["sha"] == merge:
            commits[-2:] = reversed(commits[-2:])
        return commits

    expected = [
        (merge, "changed"),
        (left, "changed"),
        (right, "deleted"),
        (base, "created"),
    ]
    if skew:
        expected[-2:] = reversed(expected[-2:])
    with patch.object(api.forge, "get_commits", history):
        for limit in (1, 3, 20):
            query, seen = {}, []
            for _ in range(5):
                page = await api.get(f"{NOTES}/menu/versions", limit=limit, **query)
                seen.extend((v["commit"], v["change"]) for v in page["versions"])
                if not page["cursor"]:
                    break
                query = {"cursor": page["cursor"]}
            assert seen == expected


@pytest.mark.parametrize("damaged", [False, True])
async def test_even_an_unknown_or_unreadable_log_has_a_read_budget(api, damaged):
    for i in range(100):
        text = BROKEN + str(i) if damaged else note("cake", str(i))
        api.forge.write_outside(REPO, "knowledge/pie.md", text)
    before = api.forge.reads
    page = await api.get(f"{NOTES}/pie/versions", limit=1)
    assert api.forge.reads - before < 30 and page["cursor"]
    assert bool(page["versions"]) == damaged
    if damaged:
        assert page["versions"][0]["error"]


@pytest.mark.parametrize("broken_before", [True, False])
async def test_a_broken_header_on_either_side_of_a_move(api, broken_before):
    path = "knowledge/dinner.md"
    if broken_before:
        api.forge.write_outside(REPO, PARTY, BROKEN)
        api.forge.push(REPO, {PARTY: None, path: note("party")})
    else:
        api.forge.push(
            REPO,
            {PARTY: None, path: BROKEN},
            message=f'Move\n\nSRW-Moved: ["{PARTY}", "{path}"]',
        )
        at_move = await versions(api, "party")
        assert at_move[0]["change"] == "moved" and at_move[0]["error"]
        api.forge.write_outside(REPO, path, note("party"))
    result = await versions(api, "party")
    assert [v["change"] for v in result] == (
        ["moved", "changed", "created"]
        if broken_before
        else ["changed", "moved", "created"]
    )
    assert result[1]["error"]


async def test_move_then_delete_before_the_sweep(api):
    path = "knowledge/supper.md"
    api.forge.push(REPO, {PARTY: None, path: note("party", "Dinner")})
    api.forge.write_outside(REPO, path, None)
    assert [v["change"] for v in await versions(api, "party")] == [
        "deleted",
        "moved",
        "created",
    ]
    done = await restore(api, "party")
    assert (done["path"], done["body"]) == (path, "# Dinner\n")


async def test_a_write_adopts_the_pushed_path_before_a_sweep(api):
    old = head(api)
    path = "knowledge/trolley.md"
    api.forge.push(REPO, {SHOPPING: None, path: note("shopping", "Apples")})
    done = await restore(api, "shopping", commit=old, version="*")
    current = await api.get(f"{NOTES}/shopping")
    assert (current["path"], current["version"]) == (path, done["version"])


@pytest.mark.parametrize("busy", [False, True])
async def test_a_lost_commit_survives_a_busy_retry_and_a_long_log(api, busy):
    args = dict(commit=head(api), version="*", idempotency_key="again")
    await api.ask("PATCH", f"{NOTES}/party", json={"append": "Tea"})
    api.forge.script("lose_answer")
    get = api.forge.get_commits

    async def lost(*a, **kw):
        return await get(*a, **kw) if kw.get("path") else None

    with patch.object(api.forge, "get_commits", lost):
        await restore(api, "party", status=503, **args)
    landed = head(api)
    api.forge.write_outside(REPO, PARTY, "# More tea")
    if busy:
        deps = api.http._transport.app.state.knowledge_bases_dependencies_factory()
        with patch.object(kb_note_commands, "TURN_SECONDS", 0.01):
            async with deps.service.turns.take(f"{REPO}@main", patience=1):
                await restore(api, "party", status=503, **args)
        assert (
            await api.pool.fetchval("SELECT count(*) FROM knowledge_write_requests")
            == 1
        )
    else:
        for i in range(50):
            api.forge.write_outside(REPO, SHOPPING, str(i))
    result = await restore(api, "party", **args)
    assert (result["commit"], result["repeated"], result["body"]) == (
        landed,
        True,
        "# More tea",
    )
    assert api.forge.text(REPO, PARTY) == "# More tea"


async def test_finished_key_before_indexing_and_repeated_noop(api):
    args = dict(commit=head(api), id="menu", idempotency_key="copy")
    with patch.object(kb_note_commands, "_store", AsyncMock(side_effect=TimeoutError)):
        await restore(api, "shopping", status=503, **args)
    again = await restore(api, "shopping", **args)
    assert (
        again["repeated"] and (await api.get(f"{NOTES}/menu"))["body"] == again["body"]
    )
    args = dict(commit=head(api), version="*", idempotency_key="same")
    for _ in range(2):
        assert (await restore(api, "shopping", **args))["already_applied"]


@pytest.mark.parametrize("removed", [False, True])
async def test_a_replacement_can_displace_a_note_or_be_a_duplicate(api, removed):
    changes = {SHOPPING: note("party", "Dinner")}
    if removed:
        changes[PARTY] = None
    api.forge.push(REPO, changes)
    assert [item["id"] for item in (await api.get(DELETED))["notes"]] == ["shopping"]
    assert (await api.get(f"{NOTES}/party"))["path"] == (SHOPPING if removed else PARTY)


async def test_a_rebuild_and_lost_skip_records_do_not_invent_deletions(api):
    api.forge.write_outside(REPO, PARTY, BROKEN)
    live = kb_history.History._locations

    async def rebuild(self, files):
        result = await live(self, files)
        await api.store.delete_kb_index(HOME)
        return result

    with (
        patch.object(
            KnowledgeStore, "replace_skipped_files", AsyncMock(side_effect=TimeoutError)
        ),
        patch.object(kb_history.History, "_locations", rebuild),
    ):
        assert not (await api.get(DELETED))["notes"]


async def test_a_missing_read_of_a_listed_file_is_not_a_deletion(api):
    with patch.object(
        api.forge, "read_text_file", AsyncMock(return_value=FileRead("missing"))
    ):
        assert (
            await api.refused("GET", f"{NOTES}/party/versions", ANNA, 503)
            == "storage_unavailable"
        )


async def test_a_purge_also_records_the_latest_pushed_version(api):
    text = "# Dinner"
    api.forge.write_outside(REPO, PARTY, text)
    result = await kb_materialize.materialize_knowledge_note_delete(
        postgres_db=api.ledger,
        gitea_client=api.forge,
        project_id=str(HOME),
        slug="party",
        store=api.store,
        path_hint=PARTY,
    )
    assert result["row_deleted"]
    (removed,) = (await api.get(DELETED))["notes"]
    assert (removed["title"], removed["version"]) == ("Dinner", blob_id(text))


async def test_an_existing_file_cannot_have_an_empty_log(api):
    with patch.object(api.forge, "get_commits", AsyncMock(return_value=[])):
        assert (
            await api.refused("GET", f"{NOTES}/party/versions", ANNA, 503)
            == "storage_unavailable"
        )


async def test_a_failed_pre_delete_store_leaves_the_pushed_file_in_place(api):
    api.forge.write_outside(REPO, PARTY, "# More tea")
    with patch.object(
        KnowledgeStore, "store_note_text", AsyncMock(side_effect=RuntimeError)
    ):
        assert (
            await api.refused("DELETE", f"{NOTES}/party", ANNA, 503)
            == "storage_unavailable"
        )
    assert api.forge.text(REPO, PARTY) == "# More tea"


async def test_implicit_restore_needs_a_commit_when_the_old_id_is_too_far_back(api):
    original = head(api)
    await api.ask("DELETE", f"{NOTES}/party")
    for i in range(100):
        api.forge.write_outside(REPO, PARTY, note("tea", str(i)))
    before = api.forge.reads
    result = await restore(api, "party", status=422)
    assert result["detail"]["code"] == "invalid_parameter"
    assert api.forge.reads - before < 70
    restored = await restore(api, "party", commit=original, path="knowledge/new.md")
    assert restored["body"].startswith("# Summer party")
