"""One plan from the request through the forge to the index and history."""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock, patch

import pytest

from orchestrator.services import (
    kb_materialize,
    kb_note_commands,
    kb_note_plan,
    knowledge_bases,
)
from shared.runtime.services.forge import FilesCommit
from shared.runtime.services.knowledge_store import KnowledgeStore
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
CHANGES = f"{BASE}/changes"
SHOP = "knowledge/shopping.md"
PARTY = "knowledge/family/party.md"
CART = "knowledge/cart.md"


def head(api):
    return api.forge.repos[REPO].commits[-1].sha


async def move(api, *, name="shopping", who=ANNA, status=200, **body):
    return await api.ask("PATCH", f"{NOTES}/{name}", who, status, json=body)


async def batch(api, *operations, status=200, who=ANNA, **body):
    return await api.ask(
        "POST", CHANGES, who, status, json={**body, "operations": operations}
    )


def update(note="shopping", **fields):
    return {"op": "update", "id": note, **fields}


async def test_move_with_edits_and_links_history_and_feed(api):
    start = (await api.get(CHANGES, since="now"))["cursor"]
    old = blob_id(FILES[SHOP])
    args = dict(
        path=CART,
        version=old,
        append="Peaches",
        tags_add=["fruit"],
        idempotency_key="cart",
    )
    done = await move(api, **args)
    assert (done["id"], done["path"], done["moved_from"]) == ("shopping", CART, SHOP)
    assert done["previous_version"] == old
    assert done["commit"] == head(api)
    text = api.forge.text(REPO, CART)
    assert "id: shopping\n" in text and "fruit" in text and text.endswith("Peaches\n")
    assert done["version"] == blob_id(text)
    assert api.forge.text(REPO, SHOP) is None
    other = FILES[PARTY].replace("[[shopping]]", "[[cart]]")
    assert api.forge.text(REPO, PARTY) == other
    assert done["links_updated"] == [
        {"path": PARTY, "id": "party", "version": blob_id(other)}
    ]
    assert (await api.get(f"{NOTES}/party"))["version"] == blob_id(other)
    again = await move(api, **args)
    assert again["repeated"] and again["links_updated"] == done["links_updated"]
    assert again["moved_from"] == SHOP and again["commit"] == done["commit"]
    (call,) = api.forge.commit_calls
    assert call["message"].startswith("kb: move shopping\n\n")
    assert f"SRW-Moved: {json.dumps([SHOP, CART])}" in call["message"]
    assert {p: (op, sha) for op, p, _, sha in call["changes"]} == {
        SHOP: ("delete", old),
        CART: ("create", None),
        PARTY: ("update", blob_id(FILES[PARTY])),
    }
    moved, created = (await api.get(f"{NOTES}/shopping/versions"))["versions"]
    assert moved["change"] == "moved" and moved["moved_from"] == created["path"] == SHOP
    feed = (await api.get(CHANGES, since=start))["changes"]
    assert [(e["id"], e["moved_from"], e["path"]) for e in feed] == [
        ("shopping", SHOP, CART),
        ("party", None, PARTY),
    ]
    assert not (await api.get(f"{BASE}/deleted"))["notes"]


async def test_move_preserves_bytes_and_same_place_is_no_move(api):
    text = "# Soup\r\n\r\nUse milk"
    api.forge.write_outside(REPO, "knowledge/soup.md", text)
    folder = "knowledge/recipes"
    done = await move(
        api, name="soup", folder=folder + "/", message="Put away\nSRW-Moved: lie"
    )
    path = folder + "/soup.md"
    assert api.forge.text(REPO, path) == text
    assert done["previous_version"] == done["version"] == blob_id(text)
    assert done["path"] == path and done["links_updated"] == []
    message = api.forge.log(REPO)[0]
    assert message.startswith("Put away\n\n") and message.count("SRW-Moved:") == 1
    for target in (dict(path=path), dict(folder=folder)):
        same = await move(api, name="soup", **target)
        assert same["commit"] is None and same["already_applied"]
        assert same["moved_from"] is None and not same["links_updated"]
    new = folder + "/Soup.md"
    done = await move(api, name="soup", path=new)
    assert done["moved_from"] == path and done["id"] == "soup"
    assert api.forge.text(REPO, new) == "---\r\nid: soup\r\n---\r\n" + text
    assert api.forge.text(REPO, path) is None


async def test_only_candidates_are_read_including_unindexed_files_and_protected_links(
    api,
):
    api.people.roles[HOME, BEN] = "editor"
    protected = {
        "knowledge/menu.md": "---\ntype: charter\n---\n[[shopping]]",
        "knowledge/ticket.md": "---\ntags: [ready]\nready_at: 2027-01-01\n---\n[[shopping]]",
    }
    api.forge.push(REPO, protected)
    await api.sweep()
    pushed = {
        "knowledge/index.md": "[[shopping]]\r\n",
        "knowledge/log.md": "Today [[shopping]]",
        "knowledge/broken.md": FILES["knowledge/broken.md"] + "[[shopping]]",
        "knowledge/later.md": "---\nid: later-list\n---\n[[shopping]]",
        PARTY: "# A push\n[[shopping]]",
    }
    api.forge.push(REPO, {**pushed, "memory/list.md": "[[shopping]]"})
    with patch.object(
        api.forge, "read_text_file", wraps=api.forge.read_text_file
    ) as read:
        result = await move(api, who=BEN, path=CART)
    paths = [call.args[1] for call in read.await_args_list]
    assert "knowledge/old.md" not in paths and "memory/list.md" not in paths
    links = {e["path"]: e for e in result["links_updated"]}
    assert links.keys() == (protected | pushed).keys()
    for path, text in (protected | pushed).items():
        expected = text.replace("[[shopping]]", "[[cart]]")
        assert api.forge.text(REPO, path) == expected
        assert links[path]["version"] == blob_id(expected)
    assert links["knowledge/later.md"]["id"] == "later-list"
    for name in ("broken", "log", "index"):
        assert links[f"knowledge/{name}.md"]["id"] is None
    assert api.forge.text(REPO, "memory/list.md") == "[[shopping]]"
    for name, changes in (("menu", {}), ("ticket", {"tags": []})):
        error = await move(
            api, name=name, who=BEN, status=403, folder="knowledge/new", **changes
        )
        assert error["detail"]["code"] == "owner_only"


async def test_a_new_file_name_can_capture_another_notes_links(api):
    other = "knowledge/recipes/pie.md"
    menu = "knowledge/menu.md"
    api.forge.push(REPO, {other: "---\nid: dessert\n---\n# Pie", menu: "[[pie]]"})
    await api.sweep()
    done = await move(api, path="knowledge/pie.md")
    assert menu in [item["path"] for item in done["links_updated"]]
    assert "recipes/pie" in api.forge.text(REPO, menu)


@pytest.mark.parametrize("who", [ANNA, BEN], ids=["owner", "editor"])
async def test_link_edits_cannot_change_protected_fields(api, who):
    api.people.roles[HOME, BEN] = "editor"
    files = {
        f"knowledge/card-{i}.md": f"---\n{field}\n---\n[[shopping]]"
        for i, field in enumerate(
            (
                "id: list",
                "id: 1",
                "type: charter",
                "status: archived",
                "tags: [ready]",
                "ready_at: today",
            )
        )
    }
    api.forge.push(REPO, files)

    def unsafe(text, *, now_at, **_):
        if "id: 1\n" in text:
            return text.replace("id: 1", "id: true")
        return "[[cart]]" if now_at in files else text

    with patch.object(kb_note_plan, "repoint", unsafe):
        result = await move(api, who=who, path=CART)
    assert result["links_updated"] == []
    assert {p: api.forge.text(REPO, p) for p in files} == files


async def test_links_updated_omits_all_moved_notes(api):
    party = "knowledge/party.md"
    menu = "knowledge/menu.md"
    done = await batch(
        api,
        update("party", path=party, update_links=False),
        update(path=CART),
        {
            "op": "create",
            "title": "Menu",
            "id": "menu",
            "path": SHOP,
            "body": "[[shopping]]",
        },
        update("menu", path=menu),
    )
    assert "[[cart]]" in api.forge.text(REPO, party)
    assert "[[cart]]" in api.forge.text(REPO, menu)
    assert done["links_updated"] == []


async def test_mixed_moves_only_rewrite_links_to_the_enabled_move(api):
    party = "knowledge/party.md"
    api.forge.write_outside(REPO, PARTY, "[list](../shopping.md) [pie](pie.md)")
    api.forge.write_outside(REPO, "knowledge/family/pie.md", "Pie")
    await batch(api, update("party", path=party, update_links=False), update(path=CART))
    assert api.forge.text(REPO, party) == "[list](cart.md) [pie](pie.md)"


async def test_moving_without_links_changes_only_the_id_line(api):
    done = await move(api, path=CART, update_links=False)
    assert done["links_updated"] == []
    assert api.forge.text(REPO, PARTY) == FILES[PARTY]
    assert api.forge.text(REPO, CART).replace("id: shopping\n", "") == FILES[SHOP]
    assert len(api.forge.commit_calls[0]["changes"]) == 2


async def test_move_refusals(api):
    for body, status, code in (
        ({"path": "knowledge/photo.png/file.md"}, 409, "path_exists"),
        ({"path": PARTY}, 409, "path_exists"),
        ({"path": CART, "folder": "knowledge"}, 422, "invalid_parameter"),
        ({"update_links": False}, 422, "invalid_parameter"),
        ({"update_links": True, "path": SHOP}, 422, "invalid_parameter"),
        ({"path": CART, "version": "stale"}, 412, "version_changed"),
        ({"path": CART, "body": "Milk"}, 428, "version_required"),
        ({"folder": "memory"}, 422, "invalid_path"),
        ({"folder": "knowledge/../x"}, 422, "invalid_path"),
        ({"path": "knowledge/index.md"}, 422, "invalid_path"),
        ({"path": "knowledge/photo.png"}, 422, "invalid_path"),
        ({"path": "knowledge/cart.md.md"}, 422, "invalid_path"),
        *(({"folder": f"knowledge/ba{c}d"}, 422, "invalid_path") for c in "[]#^|"),
        ({"path": CART, "append": "x" * 1_000_000}, 413, "note_too_large"),
        *(({"path": f"knowledge/ba{c}d.md"}, 422, "invalid_path") for c in "[]#^|"),
    ):
        result = await move(api, status=status, **body)
        assert result["detail"]["code"] == code, body.keys()
    assert not api.forge.commit_calls


async def test_growth_of_a_link_and_the_file_limit(api):
    api.forge.write_outside(REPO, PARTY, "x" * 999_988 + "[[shopping]]")
    path = "knowledge/groceries.md"
    result = await move(api, status=413, path=path)
    assert result["detail"]["code"] == "note_too_large"
    assert result["detail"]["path"] == PARTY
    assert "update_links: false" in result["detail"]["message"]
    assert await batch(api, update(path=path), status=413) == result
    api.forge.push(REPO, {f"knowledge/n{i}.md": "[[shopping]]" for i in range(498)})
    result = await move(api, status=422, path=CART)
    assert result["detail"]["code"] == "too_many_files"
    assert (
        "501" in result["detail"]["message"]
        and "update_links: false" in result["detail"]["message"]
    )
    assert not api.forge.commit_calls
    await move(api, path=CART, update_links=False)


async def test_a_body_cannot_give_a_headerless_note_a_different_id(api):
    api.forge.write_outside(REPO, SHOP, "# Shopping")
    result = await move(api, version="*", body="---\nid: party\n---\nMilk", status=422)
    assert result["detail"]["code"] == "id_fixed"
    assert not api.forge.commit_calls


@pytest.mark.parametrize(
    "paths", [(CART, CART + "/fruit.md"), (CART + "/fruit.md", CART)]
)
async def test_put_file_cannot_use_a_file_as_a_directory(api, paths):
    result = await batch(
        api,
        *({"op": "put_file", "path": p, "text": "Milk"} for p in paths),
        dry_run=True,
        status=422,
    )
    (error,) = result["detail"]["errors"]
    assert (error["index"], error["code"]) == (1, "path_exists")


async def test_order_and_original_versions_in_one_commit(api):
    old = head(api)
    version = blob_id(FILES[SHOP])
    ops = [
        {
            "op": "create",
            "title": "Soup",
            "folder": "knowledge/recipes",
            "body": "Cream",
        },
        update("soup", append="Milk"),
        update(append="More", version=version),
        update(path=CART, version=version, body="Pie"),
        {"op": "delete", "id": "old"},
        {
            "op": "put_file",
            "path": "knowledge/old.md",
            "text": "---\nid: new\n---\nRain",
        },
        {"op": "delete_file", "path": "knowledge/broken.md"},
        {"op": "restore", "id": "shopping", "as_id": "copy", "commit": old},
        update("party", append="See [[shopping]]"),
    ]
    done = await batch(api, *ops)
    assert done["commit"] == head(api) != old
    assert not done["pending"] and not done["dry_run"] and not done["repeated"]
    (call,) = api.forge.commit_calls
    assert call["message"].startswith("kb: 9 changes\n\n")
    paths = [p for _, p, _, _ in call["changes"]]
    assert len(paths) == len(set(paths)) == 7
    results = done["results"]
    assert [r["op"] for r in results] == [op["op"] for op in ops]
    assert all(not r["already_applied"] for r in results)
    assert (
        results[0]["version"]
        == results[1]["version"]
        == (await api.get(f"{NOTES}/soup"))["version"]
    )
    assert api.forge.text(REPO, results[0]["path"]).endswith("Milk\n")
    for result in results[2:4]:
        assert result["path"] == CART and result["version"] == blob_id(
            api.forge.text(REPO, CART)
        )
        assert result["previous_version"] == version
    assert results[3]["moved_from"] == SHOP
    assert results[4]["version"] is results[6]["version"] is None
    assert (await api.get(f"{NOTES}/new"))["path"] == "knowledge/old.md"
    assert results[7]["id"] == "copy"
    assert api.forge.text(REPO, PARTY).count("[[cart]]") == 2
    assert done["links_updated"][0]["version"] == results[8]["version"]
    for name, change in (
        ("copy", "restored"),
        ("shopping", "moved"),
        ("party", "changed"),
    ):
        entry = (await api.get(f"{NOTES}/{name}/versions"))["versions"][0]
        assert entry["change"] == change
        if name == "copy":
            assert entry["restored_from"] == old


async def test_path_swap_and_move_to_a_freed_path(api):
    version = blob_id(FILES[SHOP])
    done = await batch(
        api,
        update(path=CART),
        update("party", path=SHOP),
        update(path=PARTY, version=version),
    )
    assert not done["pending"]
    changes = api.forge.commit_calls[0]["changes"]
    assert len(changes) == 2 and all(c[0] == "update" for c in changes)
    msg = api.forge.log(REPO)[0]
    assert msg.count("SRW-Moved:") == 2 and CART not in msg
    for name, old, new in (("shopping", SHOP, PARTY), ("party", PARTY, SHOP)):
        assert (await api.get(f"{NOTES}/{name}"))["path"] == new
        moved, original = (await api.get(f"{NOTES}/{name}/versions"))["versions"]
        assert (
            moved["change"] == "moved"
            and moved["moved_from"] == original["path"] == old
        )
    assert "[[party]]" in api.forge.text(REPO, SHOP)
    done = await batch(api, {"op": "delete", "id": "party"}, update(path=SHOP))
    assert not done["pending"]
    assert (await api.get(f"{NOTES}/shopping"))["path"] == SHOP
    await api.get(f"{NOTES}/party", status=404)


async def test_every_independent_refusal_and_no_partial_writes(api):
    api.people.roles[HOME, BEN] = "editor"
    before = head(api)
    result = await batch(
        api,
        update(version="stale", path=CART),
        {"op": "put_file", "path": CART, "text": "---\nbad: [\n---\n"},
        {"op": "delete_file", "path": SHOP, "version": "also-stale"},
        update("party", body="No version"),
        update("party", edits=[{"old": "wrong", "new": "xx"}]),
        update("gone", append="Milk"),
        {"op": "create", "title": "Forbidden", "tags": ["ready"]},
        {"op": "create", "title": "Broken", "id": "bad/slug"},
        {"op": "delete_file", "path": "knowledge/absent.md"},
        {"op": "restore", "id": "x", "as_id": "y", "commit": before, "version": "*"},
        {"op": "put_file", "path": "knowledge/old.md", "text": "# Replace"},
        {"op": "delete", "id": "old", "version": "stale"},
        {"op": "create", "title": "Secret", "properties": {"tags": ["ready"]}},
        {"op": "create", "title": "Quiet", "body": "x" * 1_000_001},
        {"op": "create", "title": "Fine"},
        update("broken", append="New"),
        status=422,
        who=BEN,
        idempotency_key="errors",
    )
    error = result["detail"]
    assert error["code"] == "operations_refused"
    assert [(e["index"], e["status"], e["code"]) for e in error["errors"]] == [
        (0, 412, "version_changed"),
        (3, 428, "version_required"),
        (5, 404, "not_found"),
        (6, 403, "owner_only"),
        (7, 422, "invalid_id"),
        (8, 404, "not_found"),
        (9, 422, "invalid_parameter"),
        (10, 428, "version_required"),
        (12, 422, "reserved_field"),
        (13, 413, "note_too_large"),
        (15, 422, "invalid_header"),
    ]
    assert all(e["message"] and "note" not in e for e in error["errors"])
    assert head(api) == before and not api.forge.commit_calls
    assert not await api.pool.fetchval("SELECT count(*) FROM knowledge_write_requests")


async def test_refused_combinations_in_a_batch(api):
    result = await batch(
        api,
        {"op": "create", "title": "Shopping"},
        {"op": "put_file", "path": PARTY, "text": "# New", "version": "*"},
        {"op": "update", "id": "old", "path": "memory/old.md"},
        {"op": "update", "id": "q", "update_links": False},
        {
            "op": "create",
            "title": "Menu",
            "folder": "knowledge",
            "path": "knowledge/menu.md",
        },
        {"op": "put_file", "path": "knowledge/recipe.md", "text": "---\nid: [\n---\n"},
        {"op": "restore", "id": "absent", "commit": "0" * 40},
        {"op": "delete_file", "path": "knowledge/index.md"},
        status=422,
    )
    assert [e["code"] for e in result["detail"]["errors"]] == [
        "id_exists",
        "invalid_path",
        "invalid_parameter",
        "invalid_parameter",
        "invalid_header",
        "version_not_found",
        "invalid_path",
    ]
    assert not api.forge.commit_calls


async def test_union_locates_the_field_and_limits_operations(api):
    for op, field in (
        ({"op": "create", "title": "Soup", "message": "why"}, "message"),
        ({"op": "restore", "id": "pie", "idempotency_key": "x"}, "idempotency_key"),
        ({"op": "update", "id": "pie", "edits": [{"old": "pie"}]}, "new"),
        ({"op": "delete", "path": "knowledge/x.md"}, "id"),
        ({"op": "put_file", "path": CART}, "text"),
        ({"op": "delete_file", "path": CART, "text": "x"}, "text"),
    ):
        error = (await batch(api, op, status=422))["detail"][0]
        assert error["loc"][:4] == ["body", "operations", 0, op["op"]]
        assert error["loc"][-1] == field
    for operations in ([], [{"op": "move"}], [update()] * 201):
        await batch(api, *operations, status=422)
    assert not api.forge.commit_calls


async def test_file_versions_and_a_path_used_again(api):
    old = blob_id(FILES[SHOP])
    result = await batch(
        api,
        update(append="Sugar"),
        {"op": "put_file", "path": SHOP, "text": "# List", "version": old},
        {"op": "delete_file", "path": SHOP, "version": old},
        {"op": "create", "title": "Breakfast", "path": SHOP, "id": "breakfast"},
    )
    assert result["results"][2]["previous_version"] == old
    assert result["results"][2]["version"] is None
    assert (await api.get(f"{NOTES}/breakfast"))["path"] == SHOP
    assert [r["id"] for r in (await api.get(f"{BASE}/deleted"))["notes"]] == [
        "shopping"
    ]
    assert not result["pending"]
    changes = api.forge.commit_calls[0]["changes"]
    assert len(changes) == 1 and changes[0][3] == old
    replaced = await batch(
        api,
        {
            "op": "put_file",
            "path": SHOP,
            "version": "*",
            "text": "---\nid: breakfast\n---\nNew",
        },
    )
    assert (
        not replaced["pending"]
        and (await api.get(f"{NOTES}/breakfast"))["body"] == "New"
    )


async def test_no_final_change_and_a_repeat(api):
    operations = [
        {"op": "create", "title": "List"},
        {"op": "delete", "id": "list"},
        update(edits=[{"old": "Milk", "new": "Beans"}]),
        update(edits=[{"old": "Beans", "new": "Milk"}]),
        update(path=SHOP),
    ]
    for repeated in (False, True):
        done = await batch(api, *operations, idempotency_key="unchanged")
        assert (
            done["commit"] is None
            and not done["pending"]
            and done["repeated"] is repeated
        )
        assert done["results"][0]["version"] is None
        assert done["results"][-1]["already_applied"]
        assert done["results"][2]["version"] == blob_id(FILES[SHOP])
    assert not api.forge.commit_calls


async def test_dry_run_does_not_consume_a_key_or_index_a_pushed_deletion(api):
    api.forge.write_outside(REPO, "knowledge/old.md", "# Changed")
    before = head(api)
    ops = [update(path=CART), {"op": "delete", "id": "old"}]
    dry = await batch(api, *ops, dry_run=True, idempotency_key="safe")
    assert (
        dry["dry_run"]
        and dry["commit"] is None
        and not dry["repeated"]
        and not dry["pending"]
    )
    assert not await api.pool.fetchval("SELECT count(*) FROM knowledge_write_requests")
    assert not api.forge.commit_calls and head(api) == before
    assert (await api.get(f"{NOTES}/old"))["title"] == "Old"
    refused = await batch(api, update(version="bad"), dry_run=True, status=422)
    assert refused["detail"]["errors"][0]["code"] == "version_changed"
    done = await batch(api, *ops, message="Party", idempotency_key="safe")
    assert (
        done["results"] == dry["results"]
        and done["links_updated"] == dry["links_updated"]
    )
    assert done["commit"] and not done["repeated"]
    assert api.forge.log(REPO)[0].startswith("Party\n\n")
    again = await batch(api, *ops, message="Party", idempotency_key="safe")
    assert again == {**done, "repeated": True}
    changed = await batch(
        api, update(append="Bread"), idempotency_key="safe", status=409
    )
    assert changed["detail"]["code"] == "idempotency_key_reused"


@pytest.mark.parametrize("concurrent", [SHOP, PARTY])
async def test_race_with_a_link_or_the_note_itself_and_a_lost_answer(api, concurrent):
    api.forge.before_commit = lambda: api.forge.write_outside(
        REPO, concurrent, FILES[concurrent] + "More\n"
    )
    api.forge.script("ok", "lose_answer")
    ops = [update(path=CART, append="Sugar"), {"op": "create", "title": "Pie"}]
    done = await batch(api, *ops, idempotency_key="lost")
    assert not done["pending"] and done["commit"] == head(api)
    assert len(api.forge.commit_calls) == 2
    assert "More" in api.forge.text(REPO, CART if concurrent == SHOP else PARTY)
    assert "[[cart]]" in api.forge.text(REPO, PARTY)
    assert api.forge.text(REPO, CART).count("Sugar") == 1
    assert await batch(api, *ops, idempotency_key="lost") == {**done, "repeated": True}
    assert len(api.forge.commit_calls) == 2


@pytest.mark.parametrize("newer", [False, True])
async def test_repeat_after_lost_answer_and_unreadable_log(api, newer):
    ops = [update(path=CART), update("party", append="Juice")]
    api.forge.script("lose_answer")
    with patch.object(api.forge, "get_commits", AsyncMock(return_value=None)):
        await batch(api, *ops, idempotency_key="log", status=503)
    landed = head(api)
    if newer:
        api.forge.write_outside(REPO, PARTY, api.forge.text(REPO, PARTY) + "Later\n")
    done = await batch(api, *ops, idempotency_key="log")
    assert done["commit"] == landed and done["repeated"] and not done["pending"]
    assert len(api.forge.commit_calls) == 1
    assert (await api.get(f"{NOTES}/shopping"))["path"] == CART
    party = await api.get(f"{NOTES}/party")
    assert party["body"].count("Juice") == 1
    assert ("Later" in party["body"]) == newer
    assert (party["version"] != done["results"][1]["version"]) == newer


async def test_generated_ids_belong_to_the_request_and_operation(api):
    ops = [{"op": "create", "title": title} for title in ("米", "米", "Old")]
    api.forge.script("down", "collide")
    with patch.object(kb_note_commands, "_ATTEMPTS", 1):
        await batch(api, *ops, idempotency_key="list", status=503)
    api.forge.write_outside(REPO, "knowledge/old.md", None)
    done = await batch(api, *ops, idempotency_key="list")
    paths = [r["path"] for r in done["results"]]
    assert len(set(paths)) == 3
    for call in api.forge.commit_calls:
        assert [c[1] for c in call["changes"]] == paths
        assert call["changes"] == api.forge.commit_calls[0]["changes"]


@pytest.mark.parametrize("lost_log", [False, True])
async def test_a_late_commit_uses_the_plan_that_landed(api, lost_log):
    commit = api.forge.commit_files
    first = []
    menu = "knowledge/menu.md"

    async def delayed(*args):
        if not first:
            first.append(args)
            api.forge.write_outside(REPO, menu, "[[shopping]]")
            return FilesCommit("unanswered")
        await commit(*first[0])
        if lost_log:
            raise TimeoutError
        return await commit(*args)

    with patch.object(api.forge, "commit_files", delayed):
        done = await batch(
            api,
            update(path=CART),
            idempotency_key="late",
            status=503 if lost_log else 200,
        )
    again = await batch(api, update(path=CART), idempotency_key="late")
    assert again["repeated"] and again["commit"] == head(api)
    if not lost_log:
        assert again == {**done, "repeated": True}
    assert [r["path"] for r in again["links_updated"]] == [PARTY]
    assert api.forge.text(REPO, menu) == "[[shopping]]"
    assert not await api.pool.fetchval(
        "SELECT 1 FROM knowledge_index WHERE path=$1 AND blob_sha=$2",
        menu,
        blob_id("[[cart]]"),
    )


async def test_unknown_commit_with_the_request_line_is_not_a_match(api):
    async def different(repo, branch, files, message):
        api.forge.push(repo, {SHOP: "Other"}, message=message)
        return FilesCommit("refused")

    with patch.object(api.forge, "commit_files", different):
        for _ in range(2):
            error = await batch(
                api, update(append="Milk"), idempotency_key="milk", status=503
            )
            assert "may have been written" in error["detail"]["message"]


async def test_intervening_change_with_guard_and_forge_down_on_send(api):
    api.forge.before_commit = lambda: api.forge.write_outside(REPO, SHOP, "# Now")
    result = await batch(
        api,
        update(path=CART, version=blob_id(FILES[SHOP])),
        update("party", append="Juice"),
        status=422,
    )
    assert result["detail"]["errors"][0]["code"] == "version_changed"
    assert api.forge.text(REPO, PARTY) == FILES[PARTY]
    assert api.forge.text(REPO, CART) is None
    before = head(api)
    api.forge.script(*["down"] * 5)
    result = await batch(
        api, update(path=CART), update("party", append="Juice"), status=503
    )
    assert result["detail"]["code"] == "storage_unavailable"
    assert head(api) == before


async def test_access_also_for_a_dry_run(api):
    reader = api.people.token(ANNA, f"knowledge:read:{HOME}")
    writer = api.people.token(ANNA, f"knowledge:write:{HOME}")
    other = api.people.token(ANNA, f"knowledge:write:{WORK}")
    for who in (BEN, reader, other):
        await batch(api, update(path=CART), status=403, who=who)
        await batch(api, update(path=CART), status=403, who=who, dry_run=True)
        await move(api, who=who, path=CART, status=403)
    for method, route, body in (
        ("POST", "changes", {"operations": [update(path=CART)]}),
        ("PATCH", "notes/shopping", {"path": CART}),
    ):
        assert (
            await api.refused(
                method, f"/bases/{CONNECTED}/{route}", ANNA, 501, json=body
            )
            == "not_supported_here"
        )
    assert not api.forge.commit_calls
    await batch(api, update(path=CART), who=writer)
    api.people.projects[HOME]["status"] = "archived"
    await move(api, path=SHOP, status=409)
    result = await batch(
        api, update(path=SHOP), {"op": "delete", "id": "party"}, status=422
    )
    assert [e["code"] for e in result["detail"]["errors"]] == ["archived"]
    await batch(api, {"op": "delete", "id": "party"}, who=writer)


async def test_unseen_push_is_authoritative_for_both_ids_and_paths(api):
    api.forge.push(
        REPO,
        {
            SHOP: "---\nid: milk\n---\n# Milk",
            "knowledge/fresh.md": "---\nid: shopping\n---\n# Fresh",
        },
    )
    done = await batch(
        api, update(append="Oats"), update("milk", append="Bread"), dry_run=True
    )
    assert [r["path"] for r in done["results"]] == ["knowledge/fresh.md", SHOP]
    refused = await batch(api, {"op": "create", "title": "Milk"}, status=422)
    assert refused["detail"]["errors"][0]["code"] == "id_exists"


async def test_large_batch_one_lookup_and_a_sweep(api):
    api.forge.push(REPO, {f"knowledge/n{i}.md": "# Bread" for i in range(3000)})
    await api.pool.execute(
        """
        INSERT INTO knowledge_index(kb_id, project_id, path, note_id, title, note_type, content, blob_sha)
        SELECT $1,$1,'knowledge/n'||i||'.md','n'||i,'Bread','plan','# Bread',$2
        FROM generate_series(0,2999) AS i""",
        HOME,
        blob_id("# Bread"),
    )
    with patch.object(
        api.forge, "download_repo_archive", wraps=api.forge.download_repo_archive
    ) as download:
        dry = await batch(
            api, *(update(f"n{i}", append="Yeast") for i in range(200)), dry_run=True
        )
    assert len(dry["results"]) == 200 and download.await_count == 1
    with patch.object(
        knowledge_bases, "look_at_git", wraps=knowledge_bases.look_at_git
    ) as sweep:
        done = await batch(
            api, *({"op": "create", "title": f"Recipe {i}"} for i in range(200))
        )
    assert not done["pending"] and len(done["results"]) == 200
    assert sweep.call_count == 1
    assert (
        len(api.forge.commit_calls) == 1
        and len(api.forge.commit_calls[0]["changes"]) == 200
    )
    assert (await api.get(f"{NOTES}/recipe-199"))["version"] == done["results"][-1][
        "version"
    ]


async def test_index_deadline_and_failure_are_visible(api):
    with patch.object(
        kb_materialize,
        "store_committed_note",
        AsyncMock(return_value={"indexed": False}),
    ):
        done = await batch(api, update(append="Rice"), idempotency_key="late")
    assert done["pending"] and done["commit"] == head(api)
    again = await batch(api, update(append="Rice"), idempotency_key="late")
    assert not again["pending"] and again["repeated"]
    wait = asyncio.Event()
    stalled = asyncio.create_task(wait.wait())
    try:
        with (
            patch.object(kb_note_commands, "DEADLINE_SECONDS", 0.7),
            patch.object(knowledge_bases, "look_at_git", return_value=stalled),
        ):
            done = await batch(
                api, *({"op": "create", "title": f"Recipe {i}"} for i in range(26))
            )
        assert done["pending"] and done["commit"] == head(api)
        assert not stalled.done()
    finally:
        wait.set()
        await stalled


async def test_temporary_name_does_not_change_the_file(api):
    done = await batch(api, update(path=CART), update(path=SHOP))
    assert done["commit"] is None and not api.forge.commit_calls
    assert done["results"][0]["version"] == blob_id(FILES[SHOP])


@pytest.mark.parametrize("restore_first", [False, True])
async def test_a_restore_and_a_move_can_share_an_origin(api, restore_first):
    await batch(api, {"op": "delete", "id": "shopping"})
    await batch(
        api, {"op": "put_file", "path": SHOP, "text": "---\nid: list\n---\nMilk"}
    )
    ops = [
        update("list", path=CART),
        {"op": "restore", "id": "shopping", "path": "knowledge/old-list.md"},
    ]
    await batch(api, *(reversed(ops) if restore_first else ops))
    assert "[[cart]]" in api.forge.text(REPO, PARTY)
    for note, changes in (
        ("list", ["moved", "created"]),
        ("shopping", ["restored", "deleted", "created"]),
    ):
        versions = (await api.get(f"{NOTES}/{note}/versions"))["versions"]
        assert [v["change"] for v in versions] == changes
        assert versions[0]["moved_from"] == SHOP


@pytest.mark.parametrize("lost", [False, True])
async def test_delete_resolves_a_shared_alias_immediately(api, lost):
    api.forge.push(
        REPO,
        {
            SHOP: "---\nid: list\naliases: [buy]\n---\nMilk",
            CART: "---\naliases: [buy]\n---\nFruit",
            PARTY: "[[shopping]] [[buy]]",
        },
    )
    await api.sweep()
    if lost:
        api.forge.script("lose_answer")
        assert (await api.ask("DELETE", f"{NOTES}/list"))["deleted"]
    else:
        done = await batch(api, {"op": "delete", "id": "list"})
        assert not done["pending"]
    assert dict(
        await api.pool.fetch(
            "SELECT target_ref, target_id FROM knowledge_links WHERE source_id='party'"
        )
    ) == {"shopping": "shopping", "buy": "cart"}


async def test_matching_blobs_do_not_hide_unresolved_links(api):
    with patch.object(KnowledgeStore, "resolve_note_links", side_effect=RuntimeError):
        done = await batch(api, update(path=CART), idempotency_key="cart")
        assert done["pending"]
        assert (await api.get(f"{NOTES}/shopping"))["version"] == done["results"][0][
            "version"
        ]
        assert (await batch(api, update(path=CART), idempotency_key="cart"))["pending"]
    assert not (await batch(api, update(path=CART), idempotency_key="cart"))["pending"]
    assert (await api.get(f"{NOTES}/party", include="links"))["links"][
        "unresolved"
    ] == ["nowhere"]


async def test_restore_sees_an_earlier_deletion_and_can_copy_it(api):
    done = await batch(
        api,
        update(append="Plums"),
        {"op": "delete", "id": "shopping"},
        {"op": "restore", "id": "shopping", "as_id": "cart"},
        {"op": "restore", "id": "shopping"},
    )
    assert not done["pending"] and done["results"][1]["version"] is None
    for name in ("shopping", "cart"):
        assert (await api.get(f"{NOTES}/{name}"))["body"].endswith("Plums\n")


async def test_a_repeat_after_newer_changes_keeps_the_result_and_reports_the_index_now(
    api,
):
    ops = [update(path=CART), update("party", append="Juice")]
    done = await batch(api, *ops, idempotency_key="party")
    api.forge.push(REPO, {CART: "---\nid: shopping\n---\n# New", PARTY: "# More"})
    await api.sweep()
    assert await batch(api, *ops, idempotency_key="party") == {**done, "repeated": True}
    assert api.forge.text(REPO, PARTY) == "# More"
    assert len(api.forge.commit_calls) == 1


async def test_refused_parameters_also_block_the_proposed_id_and_path(api):
    result = await batch(
        api,
        {"op": "create", "title": "Tea", "type": "bad"},
        update("tea", append="More"),
        update("shopping", folder="knowledge/market", tags=["a"], tags_add=["b"]),
        {"op": "delete_file", "path": "knowledge/market/shopping.md"},
        {
            "op": "restore",
            "id": "party",
            "as_id": "list",
            "version": "*",
            "commit": head(api),
        },
        update("list", body="More"),
        {"op": "delete_file", "path": "knowledge/family/list.md"},
        update("old", edits=[{"old": "missing", "new": "new"}]),
        status=422,
    )
    assert [(e["index"], e["code"]) for e in result["detail"]["errors"]] == [
        (0, "invalid_parameter"),
        (2, "invalid_parameter"),
        (4, "invalid_parameter"),
        (7, "edit_no_match"),
    ]


async def test_restores_from_one_revision_share_a_snapshot(api):
    paths = [f"knowledge/recipe-{i}.md" for i in range(30)]
    then = api.forge.push(REPO, {p: f"# Soup {i}" for i, p in enumerate(paths)})
    api.forge.push(REPO, {p: "# Changed" for p in paths})
    await api.sweep()
    operations = [
        {
            "op": "restore",
            "id": f"recipe-{i}",
            "version": blob_id("# Changed"),
            "commit": then,
        }
        for i in range(30)
    ]
    with patch.object(
        api.forge, "download_repo_archive", wraps=api.forge.download_repo_archive
    ) as download:
        done = await batch(api, *operations, dry_run=True)
    assert [r["version"] for r in done["results"]] == [
        blob_id(f"# Soup {i}") for i in range(30)
    ]
    assert [c.args[1] for c in download.await_args_list] == [head(api), then]


async def test_the_first_25_files_are_indexed_inline(api):
    with patch.object(
        knowledge_bases, "look_at_git", wraps=knowledge_bases.look_at_git
    ) as sweep:
        done = await batch(
            api, *({"op": "create", "title": f"Soup {i}"} for i in range(25))
        )
    assert not done["pending"] and not sweep.called
    assert (await api.get(f"{NOTES}/soup-24"))["version"] == done["results"][-1][
        "version"
    ]


async def test_repeat_after_a_lost_move_brings_in_the_links(api):
    api.forge.script("lose_answer")
    args = {"idempotency_key": "move", "path": CART}
    with patch.object(api.forge, "get_commits", AsyncMock(return_value=None)):
        await move(api, status=503, **args)
    result = await move(api, **args)
    assert result["repeated"] and result["moved_from"] == SHOP
    assert (await api.get(f"{NOTES}/party"))["version"] == result["links_updated"][0][
        "version"
    ]
    assert len(api.forge.commit_calls) == 1


@pytest.mark.parametrize("replace", [False, True])
async def test_damaged_push_does_not_leave_the_old_note_in_the_index(api, replace):
    broken = "---\ntags: [\n---\nMilk"
    api.forge.write_outside(REPO, SHOP, broken)
    op = {"path": SHOP, "version": blob_id(broken)}
    if replace:
        op.update(op="put_file", text="---\nid: list\n---\nTea")
    else:
        op.update(op="delete_file")
    done = await batch(api, op)
    assert not done["pending"]
    await api.get(f"{NOTES}/shopping", status=404)
    if replace:
        assert (await api.get(f"{NOTES}/list"))["body"] == "Tea"
    else:
        assert done["results"][0]["id"] is None


async def test_removing_a_damaged_file_keeps_a_later_writers_row(api):
    api.forge.write_outside(REPO, SHOP, FILES["knowledge/broken.md"])
    commit = api.forge.commit_files

    async def replaced(*args):
        result = await commit(*args)
        api.forge.write_outside(REPO, SHOP, "New list")
        await api.sweep()
        return result

    with patch.object(api.forge, "commit_files", replaced):
        done = await batch(api, {"op": "delete_file", "path": SHOP})
    assert done["pending"]
    assert (await api.get(f"{NOTES}/shopping"))["body"] == "New list"


async def test_a_broken_file_is_not_its_namesake(api):
    path = "knowledge/extra/shopping.md"
    api.forge.write_outside(REPO, path, FILES["knowledge/broken.md"])
    done = await batch(api, {"op": "delete_file", "path": path}, update(append="Oats"))
    assert done["results"][0]["id"] is None
    assert (await api.get(f"{NOTES}/shopping"))["body"].endswith("Oats\n")


@pytest.mark.parametrize("method", ["DELETE", "PUT"])
async def test_an_unreadable_file_still_has_a_version(api, method):
    url = f"{BASE}/files/{CART}"
    text = "\x00BINARY"
    api.forge.write_outside(REPO, CART, text)
    data = {"content": "Peaches"} if method == "PUT" else {}
    await api.ask(method, url, status=412, headers={"If-Match": "old"}, **data)
    result = await api.ask(method, url, headers={"If-Match": blob_id(text)}, **data)
    assert result["previous_version"] == blob_id(text)
    assert result["id"] == ("cart" if data else None)
    assert api.forge.text(REPO, CART) == data.get("content")


@pytest.mark.parametrize("owner", ["indexed", "pushed", "named", "alphabet"])
async def test_duplicate_ids_pick_the_same_note_for_history_writes_and_conflicts(
    api, owner
):
    first, named, last = "knowledge/a.md", "knowledge/list.md", "knowledge/z.md"
    prefix = "---\nid: list\n---\n"
    if owner in ("indexed", "pushed"):
        api.forge.write_outside(REPO, last, prefix + "Old")
        await api.sweep()
    files = {first: prefix + "Apple"}
    if owner != "alphabet":
        files[named] = prefix + "Milk"
    if owner != "indexed":
        files[last] = prefix + "Tea"
    commit = api.forge.push(REPO, files)
    path = {"named": named, "alphabet": first}.get(owner, last)
    note = await api.get(f"{NOTES}/list", commit=commit)
    assert note["path"] == path
    for op in (update("list", append="Fruit"), {"op": "delete", "id": "list"}):
        assert (await batch(api, op, dry_run=True))["results"][0]["path"] == path
    error = await move(api, name="list", status=412, version="old", append="Fruit")
    assert error["detail"]["note"]["path"] == path


@pytest.mark.parametrize("legacy", ["watermark", "row"])
async def test_a_move_reads_files_whose_old_parser_missed_links(api, legacy):
    text = "---\ninfo: '[[shopping]]'\n---\n![[shopping]]"
    if legacy == "row":
        text += " [[party]]"
    api.forge.write_outside(REPO, CART, text)
    await api.sweep()
    await api.pool.execute(
        "DELETE FROM knowledge_links WHERE source_id='cart' AND target_id='shopping'"
    )
    if legacy == "watermark":
        await api.pool.execute(
            "UPDATE kb_index_watermark SET pipeline_version='none:okf-parser-v1:old'"
        )
    else:
        await api.pool.execute(
            "UPDATE knowledge_links SET target_ref=NULL, target_key=NULL WHERE source_id='cart'"
        )
    await move(api, path="knowledge/bag.md")
    assert api.forge.text(REPO, CART) == text.replace("[[shopping]]", "[[bag]]")


async def test_known_changes_ignore_an_unrelated_push(api):
    api.forge.push(REPO, {f"knowledge/n{i}.md": "Tea" for i in range(25)})
    with (
        patch.object(api.forge, "download_repo_archive", return_value=False) as archive,
        patch.object(
            api.forge, "read_text_file", wraps=api.forge.read_text_file
        ) as read,
    ):
        await move(api, append="Bread")
        await move(api, path=SHOP, append="Tea")
        await api.ask("DELETE", f"{BASE}/files/{PARTY}")
        assert not archive.called
        assert {c.args[1] for c in read.await_args_list} == {SHOP, PARTY}


async def test_recreating_a_file_cannot_take_an_id_from_a_push(api):
    api.forge.write_outside(REPO, CART, "Peaches")
    refused = await batch(
        api,
        {"op": "delete", "id": "shopping"},
        {"op": "put_file", "path": SHOP, "text": "---\nid: cart\n---\nTea"},
        status=422,
    )
    assert refused["detail"]["errors"][0]["code"] == "id_exists"


async def test_an_id_conflict_in_a_push_returns_the_current_note(api):
    text = "---\nid: fruit\n---\nApples"
    api.forge.write_outside(REPO, CART, text)
    error = await api.ask("POST", NOTES, status=409, json={"title": "Fruit"})
    note = error["detail"]["note"]
    assert (note["path"], note["body"], note["version"]) == (
        CART,
        "Apples",
        blob_id(text),
    )


async def test_a_push_can_release_an_id_before_the_next_sweep(api):
    api.forge.write_outside(REPO, SHOP, "---\nid: list\n---\nPeaches")
    done = await batch(
        api, {"op": "create", "title": "Shopping", "path": CART, "id": "shopping"}
    )
    assert not done["pending"]
    assert (await api.get(f"{NOTES}/shopping"))["path"] == CART


async def test_write_flags_are_booleans_and_empty_versions_are_refused(api):
    await batch(api, update(path=CART), dry_run="off", status=422)
    await move(api, path=CART, update_links=0, status=422)
    for key in ("all", "whole_line"):
        await batch(
            api, update(edits=[{"old": "Milk", "new": "Tea", key: "no"}]), status=422
        )
    await move(api, append="Tea", version="", status=422)
    await batch(api, {"op": "delete", "id": "shopping", "version": ""}, status=422)
    for header in ("", '""', 'W/""'):
        await api.ask(
            "DELETE", f"{NOTES}/shopping", status=422, headers={"If-Match": header}
        )
    assert not api.forge.commit_calls
