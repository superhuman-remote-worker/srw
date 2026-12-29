"""One knowledge tree for the raw file routes, moves and note targets."""

import asyncio
import json
import socket
from dataclasses import replace
from unittest.mock import patch
from urllib.parse import quote

import httpx
import pytest
import uvicorn

from orchestrator.services import kb_files
from orchestrator.services.kb_files import MB
from shared.runtime.services.forge import BlobRead
from tests._forge_fake import Symlink, blob_id
from tests._kb_api import (  # noqa: F401
    BASE,
    CONNECTED,
    HOME,
    REPO,
    WORK,
    postgres,
    stage,
)

pytestmark = pytest.mark.asyncio
FILES = f"{BASE}/files"
PIC = "knowledge/bowl.png"
MENU = "knowledge/menu.md"
NEW = "knowledge/pics/New bowl.png"
PNG = b"\x89PNG\r\n\x1a\n\x00\xff"
CHANGES = f"{BASE}/changes"


def member(api, role):
    return next(
        user
        for (kb, user), level in api.people.roles.items()
        if kb == HOME and level == role
    )


def auth(api):
    return {
        "Authorization": "Bearer "
        + api.people.token(member(api, "owner"), "knowledge:write", "knowledge:read")
    }


def configure(api, **settings):
    app = api.http._transport.app
    deps = app.state.knowledge_bases_dependencies_factory()
    service = replace(deps.service, **settings)
    app.state.knowledge_bases_dependencies_factory = lambda: replace(
        deps, service=service
    )
    return service


async def raw(api, path, **kw):
    return await api.http.get(
        f"/api/knowledge{FILES}/{path}",
        headers={**auth(api), **kw.pop("headers", {})},
        **kw,
    )


async def test_search_only_indexes_downloadable_paths(api):
    allowed = {
        "knowledge/cost #3+?%.jpg",
        "knowledge/ending space ",
        "knowledge/🦆 鳥.png",
    }
    refused = {
        "knowledge/foo\\bar.png",
        "knowledge/line\nbreak.jpg",
        "knowledge/space%09.jpg",
    }
    api.forge.push(REPO, dict.fromkeys(allowed | refused, PNG))
    await api.sweep()
    listed = {f["path"] for f in (await api.get(FILES))["files"]}
    assert allowed | refused <= listed
    for path in refused:
        assert (await raw(api, quote(path))).status_code in (404, 422)
    found = await api.search(query=".", kind="file", mode="regex")
    paths = {f["path"] for f in found["files"]}
    assert allowed <= paths and paths.isdisjoint(refused)
    assert paths == set(await api.store.indexed_files(HOME))
    for path in paths:
        assert (await raw(api, quote(path))).status_code == 200


async def test_public_search_uses_the_download_limit(api):
    for size in (100 * MB, 100 * MB + 1):
        await api.pool.execute("UPDATE knowledge_files SET size=$1", size)
        found = await api.search(query="photo", mode="words")
        assert bool(found["files"]) == (size == 100 * MB)


async def test_file_round_trip_and_guards(api):
    url = f"{FILES}/{PIC}"
    first = await api.ask("PUT", url, content=PNG, headers={"If-None-Match": "*"})
    version = blob_id(PNG)
    assert first == {
        "kind": "file",
        "path": PIC,
        "version": version,
        "size": len(PNG),
        "previous_commit": None,
        "previous_version": None,
        "commit": api.forge.repos[REPO].commits[-1].sha,
        "moved_from": None,
        "already_applied": False,
        "repeated": False,
        "links_updated": [],
    }
    assert api.forge.log(REPO)[0].startswith(f"kb: add {PIC}\n")
    with patch.object(api.forge, "read_blob", side_effect=AssertionError):
        same = await api.ask("PUT", url, content=PNG)
        assert same["already_applied"] and same["commit"] is None
        await api.ask("PUT", url, status=428, content=b"")
        for method, headers in (
            ("PUT", {"If-None-Match": "*"}),
            ("DELETE", {"If-Match": "old"}),
            ("PUT", {"If-Match": "old"}),
        ):
            result = await api.ask(method, url, status=412, headers=headers)
            assert result["detail"]["file"] == {
                "path": PIC,
                "version": version,
                "size": len(PNG),
            }
        changed = await api.ask(
            "PUT", url, content=b"", headers={"If-Match": f'"{version}"'}
        )
    assert changed["version"] == blob_id(b"") and changed["size"] == 0
    assert changed["previous_commit"] == first["commit"]
    assert changed["previous_version"] == version
    gone = await api.ask("DELETE", url, headers={"If-Match": "*"})
    assert gone["deleted"] and gone["version"] is gone["size"] is None
    assert gone["previous_version"] == changed["version"]
    await api.ask("DELETE", url, status=404)
    refused = await api.ask("PUT", url, status=412, headers={"If-Match": version})
    assert refused["detail"]["file"] is None
    assert (await raw(api, PIC)).status_code == 404
    assert (
        await raw(api, PIC, params={"commit": gone["previous_commit"]})
    ).content == b""
    assert (await raw(api, PIC, params={"commit": first["commit"]})).content == PNG


@pytest.mark.parametrize(
    ("name", "data", "kind"),
    [
        ("red bowl.txt", PNG, "image/png"),
        ("soup.svg", b"<svg></svg>", "application/octet-stream"),
        ("bowl.png", b"<html>", "application/octet-stream"),
        ("dish.pdf", b"GIF89a", "image/gif"),
        ("photo", b"\xff\xd8\xff", "image/jpeg"),
        ("sauce", b"RIFF1234WEBP", "image/webp"),
        ("dough.md", b"\xff", "application/octet-stream"),
        ("grün.md", b"---\ntags: [\n---\n", "text/markdown; charset=utf-8"),
    ],
)
async def test_response_headers_and_cached_tree(api, name, data, kind):
    path = f"knowledge/{name}"
    commit = api.forge.push(REPO, {path: data})
    got = await raw(api, path)
    assert got.status_code == 200 and got.content == data
    assert got.headers["content-type"] == kind
    style = "attachment" if kind == "application/octet-stream" else "inline"
    assert (
        got.headers["content-disposition"] == f"{style}; filename*=UTF-8''{quote(name)}"
    )
    tag = got.headers["etag"]
    assert tag == f'"{blob_id(data)}"'
    with (
        patch.object(api.forge, "read_blob", side_effect=AssertionError),
        patch.object(api.forge, "list_tree", side_effect=AssertionError),
    ):
        for value in ("*", tag, f'"older", W/{tag}'):
            known = await raw(
                api, path, params={"commit": commit}, headers={"If-None-Match": value}
            )
            assert known.status_code == 304 and not known.content
            for response in (got, known):
                assert response.headers["etag"] == tag
                assert response.headers["x-content-type-options"] == "nosniff"
                assert response.headers["referrer-policy"] == "no-referrer"
                assert response.headers["cache-control"] == "private, no-cache"
                assert (
                    response.headers["content-security-policy"]
                    == "default-src 'none'; sandbox"
                )


async def test_unsafe_paths_links_and_wrong_bytes(api):
    hidden = "knowledge/.draft/pot"
    api.forge.push(
        REPO,
        {
            hidden: "pot",
            PIC: Symlink("../memory/private"),
            "memory/private": "hidden",
            "knowledge/garden/pot": "pot",
        },
    )
    assert (await raw(api, hidden)).content == b"pot"
    assert (await raw(api, PIC)).json()["detail"]["code"] == "invalid_path"
    assert (await raw(api, PIC, headers={"If-None-Match": "*"})).status_code == 422
    for path in (
        hidden,
        "memory/private",
        "knowledge/a%252F..%252Fpot",
        "knowledge/a /pot",
        "knowledge/" + "a" * 121,
    ):
        result = await api.ask("PUT", f"{FILES}/{path}", status=422, content=b"")
        assert result["detail"]["code"] == "invalid_path"
    for path in ("knowledge/photo.png/sub", "knowledge/.draft", "knowledge/garden"):
        await api.ask(
            "PUT",
            f"{FILES}/{path}",
            status=422 if ".draft" in path else 409,
            content=b"",
        )
    with patch.object(api.forge, "read_blob", return_value=BlobRead("found", b"wrong")):
        assert (await raw(api, hidden)).status_code == 422
    await api.ask("DELETE", f"{FILES}/{hidden}")


async def test_move_updates_links_recovers_and_repeats(api):
    other = "knowledge/other/New bowl.png"
    text = """---
cover: '![Food](bowl.png)'
---
![[bowl.png|300]] ![Food](bowl.png#top "hot") [Other](<New bowl.png>)
`![Food](bowl.png)`"""
    old = api.forge.push(
        REPO,
        {
            PIC: PNG,
            MENU: text,
            other: b"other",
            "knowledge/index.md": "[[bowl.png]]",
            "knowledge/log.md": "![Food](bowl.png)",
        },
    )
    await api.sweep()
    api.forge.script("lose_answer")
    url = f"{FILES}/{PIC}"
    body = {"to": NEW, "version": blob_id(PNG), "idempotency_key": "move-bowl"}
    moved = await api.ask("PATCH", url, json=body)
    assert moved["moved_from"] == PIC and moved["previous_commit"] == old
    assert moved["version"] == moved["previous_version"] == blob_id(PNG)
    assert {e["path"] for e in moved["links_updated"]} == {
        MENU,
        "knowledge/index.md",
        "knowledge/log.md",
    }
    assert (await raw(api, NEW)).content == PNG
    assert (
        api.forge.text(REPO, MENU)
        == """---
cover: '![Food](pics/New%20bowl.png)'
---
![[pics/New bowl.png|300]] ![Food](pics/New%20bowl.png#top "hot") [Other](<other/New bowl.png>)
`![Food](bowl.png)`"""
    )
    again = await api.ask("PATCH", url, json=body)
    assert again == {**moved, "repeated": True}
    await api.ask("PATCH", url, status=409, json={**body, "to": other})
    assert len(api.forge.commit_calls) == 1


async def test_targets_and_mixed_moves(api):
    body = """![[bowl.png|300]] [[bowl.png]] ![[bowl.png]] [Food](bowl.png)
[[shopping#List|items]] ![Other](<gone bowl.png>) [x](https://test.invalid)
`[y](gone.png)` [z](#part) [z](../memory/hidden) [[shopping]] [x](shopping)"""
    api.forge.push(REPO, {MENU: body, PIC: PNG})
    await api.sweep()
    url = f"{BASE}/notes/menu"
    note = await api.get(url, include=["links", "targets"])
    assert "outgoing" in note["links"]
    assert [(t["ref"], t["embed"], t["kind"], t["id"]) for t in note["targets"]] == [
        ("bowl.png", True, "file", None),
        ("bowl.png", False, "file", None),
        ("bowl.png", False, "file", None),
        ("shopping", False, "note", "shopping"),
        ("gone bowl.png", True, None, None),
        ("shopping", False, None, None),
    ]
    assert note["targets"][0]["size"] == len(PNG)
    assert note["targets"][0]["version"] == blob_id(PNG)
    assert [t["markdown"] for t in note["targets"]] == [
        False,
        False,
        True,
        False,
        True,
        True,
    ]
    await api.get(url, include="links,targets")
    await api.get(url, status=422, include="targets", commit="0" * 40)
    await api.get(f"/bases/{CONNECTED}/notes/menu", status=501, include="targets")
    dest = "knowledge/soup/menu.md"
    ops = [
        {"op": "move_file", "path": MENU, "to": dest},
        {"op": "move_file", "path": PIC, "to": NEW},
    ]
    done = await api.ask("POST", CHANGES, json={"operations": ops})
    assert not done["pending"] and done["results"][0]["id"] == "menu"
    assert done["results"][1]["id"] is None
    assert done["results"][1]["size"] == len(PNG)
    assert "![[" in api.forge.text(REPO, dest)
    assert "[Food](../pics/New%20bowl.png)" in api.forge.text(REPO, dest)


async def test_file_feed_and_watermark(api):
    before = (await api.get(CHANGES, since="now"))["cursor"]
    waiting = asyncio.create_task(api.get(CHANGES, since=before, wait=10))
    await asyncio.sleep(0.2)
    made = await api.ask("PUT", f"{FILES}/{PIC}", content=PNG)
    assert (await asyncio.wait_for(waiting, 2.5))["changes"][0]["path"] == PIC
    state = (await api.get(BASE))["index"]
    assert state["indexed_commit"] == state["newest_commit"] == made["commit"]
    assert state["pending"] == 0 and state["embedded"] == 3
    api.forge.push(REPO, {"knowledge/a": PNG})
    cursor = (await api.get(CHANGES, since="now"))["cursor"]
    api.forge.push(
        REPO,
        {
            "knowledge/a": None,
            PIC: None,
            NEW: PNG,
            "knowledge/b": PNG,
            "knowledge/c": PNG,
        },
    )
    result = await api.get(CHANGES, since=cursor)
    assert [c["moved_from"] for c in result["changes"]] == ["knowledge/a", PIC, None]


async def test_access_archive_and_path_move_rules(api):
    viewer = member(api, "viewer")
    api.forge.push(REPO, {PIC: PNG, MENU: "---\ntype: charter\n---\n# Menu"})
    url = f"{FILES}/{PIC}"
    for method, kw in (
        ("PUT", {"content": b"new"}),
        ("DELETE", {}),
        ("PATCH", {"json": {"to": NEW}}),
    ):
        for reader in (
            viewer,
            api.people.token(member(api, "owner"), f"knowledge:read:{HOME}"),
        ):
            await api.ask(method, url, reader, 403, **kw)
        await api.ask(
            method,
            url,
            api.people.token(member(api, "owner"), f"knowledge:write:{WORK}"),
            403,
            **kw,
        )
        await api.ask(method, f"/bases/{CONNECTED}/files/{PIC}", status=501, **kw)
    for to in ("knowledge/photo.png", "knowledge/index.md"):
        await api.ask("PATCH", url, status=409, json={"to": to})
    for body in (
        {"to": MENU},
        {"to": "knowledge/[bowl]"},
        {"to": NEW, "other": 1},
        {"to": NEW, "update_links": "false"},
    ):
        await api.ask("PATCH", url, status=422, json=body)
    assert (await api.ask("PATCH", url, json={"to": PIC}))["already_applied"]
    api.people.roles[HOME, viewer] = "editor"
    await api.ask(
        "PATCH", f"{FILES}/{MENU}", viewer, 403, json={"to": "knowledge/new.md"}
    )
    api.people.projects[HOME]["status"] = "archived"
    await api.ask("PATCH", url, status=409, json={"to": NEW})
    await api.ask("PUT", url, status=409, content=PNG)
    assert (await api.ask("DELETE", url))["deleted"]


async def test_large_upload_limit_on_a_socket(api):
    from fastapi import FastAPI

    from orchestrator.application.http import install
    from orchestrator.routers.knowledge_bases import router

    app = FastAPI()
    install(app)
    app.include_router(router)
    service = configure(api, knowledge_file_max_bytes=MB)
    assert (await api.get(BASE))["limits"]["file_bytes"] == MB
    app.state.knowledge_bases_dependencies_factory = (
        api.http._transport.app.state.knowledge_bases_dependencies_factory
    )
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", lifespan="off"))
        task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    await asyncio.sleep(0.01)

            async def parts():
                for _ in range(64):
                    yield b"p" * 65536

            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", headers=auth(api)
            ) as client:
                for content in (b"x" * (4 * MB), parts()):
                    got = await client.put(
                        f"/api/knowledge{FILES}/{PIC}", content=content
                    )
                    assert (
                        got.status_code == 413
                        and got.json()["detail"]["code"] == "file_too_large"
                    )
                    assert "1 MB" in got.json()["detail"]["message"]
                with patch.object(kb_files, "commit_limit", return_value=MB):
                    for content in (b"x" * (4 * MB), parts()):
                        got = await client.post(
                            f"/api/knowledge{CHANGES}", content=content
                        )
                        assert got.status_code == 413
                        assert got.json()["detail"]["code"] == "commit_too_large"
                sent = await client.put(
                    f"/api/knowledge{FILES}/{PIC}", content=b"x" * MB
                )
                assert sent.status_code == 200 and sent.json()["size"] == MB
                batch = await client.post(
                    f"/api/knowledge{CHANGES}",
                    json={
                        "dry_run": True,
                        "operations": [
                            {"op": "put_file", "path": NEW, "text": "x" * MB}
                        ],
                    },
                )
                assert (
                    batch.status_code == 200
                    and batch.json()["results"][0]["size"] == MB
                )
                budget = service.file_budget
                await budget.acquire(budget.capacity)
                try:
                    with patch.object(kb_files, "WAIT_SECONDS", 0.02):
                        refused = await client.post(
                            f"/api/knowledge{CHANGES}",
                            json={
                                "operations": [
                                    {"op": "put_file", "path": NEW, "text": "x" * MB}
                                ]
                            },
                        )
                    assert refused.status_code == 503 and refused.headers["retry-after"]
                finally:
                    budget.release(budget.capacity)
        finally:
            server.should_exit = True
            await task
    assert budget.available == budget.capacity


async def test_large_transfers_share_capacity_and_release_it_on_failure(
    api, monkeypatch
):
    data = b"x" * (MB + 1)
    api.forge.push(REPO, {PIC: data})
    budget = configure(api).file_budget
    monkeypatch.setattr(kb_files, "WAIT_SECONDS", 0.05)
    await budget.acquire(budget.capacity)
    assert not budget.available
    try:
        assert (await raw(api, PIC, headers={"If-None-Match": "*"})).status_code == 304
        busy = await raw(api, PIC)
        assert busy.status_code == 503 and busy.headers["retry-after"]
        await api.ask(
            "PATCH",
            f"{FILES}/{PIC}",
            status=503,
            json={"to": NEW, "update_links": False},
        )
        await api.ask("PUT", f"{FILES}/{NEW}", status=503, content=data)
        dry = await api.ask(
            "POST",
            CHANGES,
            json={
                "dry_run": True,
                "operations": [
                    {"op": "move_file", "path": PIC, "to": NEW, "update_links": False}
                ],
            },
        )
        assert dry["results"][0]["size"] == len(data)
    finally:
        budget.release(budget.capacity)
    with patch.object(api.forge, "read_blob", return_value=BlobRead("unavailable")):
        assert (await raw(api, PIC)).status_code == 503
    assert (await raw(api, PIC)).content == data
    assert budget.available == budget.capacity


@pytest.mark.parametrize("phase", ["waiting", "reading", "answering"])
async def test_disconnect_frees_the_place(api, phase):
    data = b"x" * (MB + 1)
    api.forge.push(REPO, {PIC: data})
    budget = configure(api).file_budget
    if phase == "waiting":
        await budget.acquire(budget.capacity)
    app = kb_files.FileTransfers(api.http._transport.app)
    reached, disconnect = asyncio.Event(), asyncio.Event()

    async def receive():
        if phase == "waiting":
            reached.set()
        await disconnect.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.body":
            assert phase == "answering"
            reached.set()
            await asyncio.Future()

    read = api.forge.read_blob

    async def block(*args, **kwargs):
        if phase == "reading":
            reached.set()
            await asyncio.Future()
        return await read(*args, **kwargs)

    scope = {
        "type": "http",
        "method": "GET",
        "path": f"/api/knowledge{FILES}/{PIC}",
        "headers": [(b"authorization", auth(api)["Authorization"].encode())],
        "query_string": b"",
        "scheme": "http",
        "server": ("srw", 80),
    }
    with patch.object(api.forge, "read_blob", block):
        call = asyncio.create_task(app(scope, receive, send))
        await asyncio.wait_for(reached.wait(), 2)
        assert budget.available == (
            0 if phase == "waiting" else budget.capacity - len(data)
        )
        disconnect.set()
        await asyncio.wait_for(call, 2)
    if phase == "waiting":
        budget.release(budget.capacity)
    assert budget.available == budget.capacity and not budget._waiting


async def test_batch_of_files_swaps_and_preserves_a_skipped_link(api):
    other = "knowledge/plate.png"
    api.forge.push(
        REPO, {PIC: PNG, other: b"plate", MENU: "![B](bowl.png) ![[plate.png]]"}
    )
    await api.sweep()
    result = await api.ask(
        "POST",
        CHANGES,
        json={
            "operations": [
                {"op": "move_file", "path": PIC, "to": other},
                {"op": "move_file", "path": other, "to": PIC, "update_links": False},
                {"op": "put_file", "path": "knowledge/list.canvas", "text": "café\x00"},
            ]
        },
    )
    assert not result["pending"]
    assert result["results"][2]["size"] == 6
    assert api.forge.text(REPO, MENU) == "![B](plate.png) ![[plate.png]]"
    assert (await raw(api, PIC)).content == b"plate"
    assert (await raw(api, other)).content == PNG


async def test_picture_move_checks_indexed_text_and_only_reads_candidates(api):
    text = "![Food](plates/tea%20cup.png)"
    source = "knowledge/plates/tea cup.png"
    api.forge.push(
        REPO,
        {
            **{f"knowledge/n{i}.md": "![Other](plate.png)" for i in range(3000)},
            "knowledge/n0.md": text,
            source: PNG,
        },
    )
    await api.pool.execute(
        """
        INSERT INTO knowledge_index(kb_id, project_id, path, note_id, title, note_type, content, blob_sha, properties)
        SELECT $1,$1,'knowledge/n'||i||'.md','n'||i,'Tea','plan',
               CASE WHEN i=0 THEN $2 ELSE '![Other](plate.png)' END,
               CASE WHEN i=0 THEN $3 ELSE $4 END, '{}'::jsonb
        FROM generate_series(0,2999) AS i""",
        HOME,
        text,
        blob_id(text),
        blob_id("![Other](plate.png)"),
    )
    api.forge.push(REPO, {"knowledge/n1.md": text})
    with (
        patch.object(
            api.forge, "read_text_file", wraps=api.forge.read_text_file
        ) as texts,
        patch.object(api.forge, "read_blob", wraps=api.forge.read_blob) as blobs,
        patch.object(api.forge, "download_repo_archive", side_effect=AssertionError),
    ):
        result = await api.ask(
            "POST",
            CHANGES,
            json={
                "dry_run": True,
                "operations": [{"op": "move_file", "path": source, "to": NEW}],
            },
        )
    assert {row["path"] for row in result["links_updated"]} == {
        "knowledge/n0.md",
        "knowledge/n1.md",
    }
    assert {call.args[1] for call in texts.await_args_list} <= {
        "knowledge/n0.md",
        "knowledge/n1.md",
        "knowledge/broken.md",
    }
    assert all(call.args[1] != source for call in blobs.await_args_list)


async def test_a_pushed_file_can_exceed_the_upload_limit(api):
    configure(api, knowledge_file_max_bytes=MB)
    data = b"x" * (MB + 1)
    api.forge.push(REPO, {PIC: data})
    assert (await raw(api, PIC)).content == data
    result = await api.ask("PATCH", f"{FILES}/{PIC}", status=413, json={"to": NEW})
    assert result["detail"]["code"] == "file_too_large"
    original = api.forge.list_tree

    async def huge(*args):
        return [{**e, "size": 100 * MB + 1} for e in await original(*args)]

    api.forge.push(REPO, {PIC: b"large"})
    with (
        patch.object(api.forge, "list_tree", huge),
        patch.object(api.forge, "read_blob", side_effect=AssertionError),
    ):
        assert (await raw(api, PIC)).status_code == 413


@pytest.mark.parametrize(
    "source,target", [(PIC, "knowledge/Bowl.png"), (MENU, "knowledge/Menu.md")]
)
async def test_move_repairs_links_in_existing_names(api, source, target):
    paths = [
        "knowledge/.trash/old.md",
        "knowledge/ bowl.md",
        "knowledge/" + "p" * 127 + ".md",
    ]
    old = source.split("/")[-1]
    new = target.split("/")[-1]
    tree = {PIC: PNG, MENU: "# Menu\n", "knowledge/plate.png": b"plate"}
    for i, path in enumerate(paths):
        prefix = "../" if i == 0 else ""
        tree[path] = (
            f"---\nid: dish-{i}\n---\n![Dish]({prefix}{old}) "
            f"![[{old}]] [Plate]({prefix}PLATE.PNG)"
        )
    api.forge.push(REPO, tree)
    await api.sweep()
    result = await api.ask("PATCH", f"{FILES}/{source}", json={"to": target})
    assert {item["path"] for item in result["links_updated"]} == set(paths)
    for path in paths:
        assert api.forge.text(REPO, path) == tree[path].replace(old + ")", new + ")")


async def test_targets_distinguish_the_same_file_in_both_forms(api):
    plate = "knowledge/plate.png"
    api.forge.push(
        REPO,
        {
            MENU: "[[plate.png]] [Plate](plate.png) [[plate.png]] [More](plate.png)",
            plate: PNG,
        },
    )
    await api.sweep()
    targets = (await api.get(f"{BASE}/notes/menu", include="targets"))["targets"]
    assert [(t["ref"], t["markdown"], t["path"]) for t in targets] == [
        ("plate.png", False, plate),
        ("plate.png", True, plate),
    ]


async def test_refresh_does_not_hold_the_write_or_hide_it_from_waiters(
    api, monkeypatch
):
    from orchestrator.services import knowledge_index

    started, release = asyncio.Event(), asyncio.Event()
    real = knowledge_index.reindex_project_kb
    calls = 0

    async def busy(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            return {"status": "already-indexing"}
        if calls == 2:
            result = await real(*args, **kwargs)
            started.set()
            await release.wait()
            return result
        return await real(*args, **kwargs)

    monkeypatch.setattr(knowledge_index, "reindex_project_kb", busy)
    first = await asyncio.wait_for(api.ask("PUT", f"{FILES}/{PIC}", content=PNG), 1)
    await asyncio.wait_for(started.wait(), 2)
    since = (await api.get(CHANGES, since="now"))["cursor"]
    waiting = asyncio.create_task(api.get(CHANGES, since=since, wait=8))
    try:
        await asyncio.sleep(0.1)
        second = await asyncio.wait_for(
            api.ask("PUT", f"{FILES}/{NEW}", content=PNG), 1
        )
        assert (await api.get(BASE))["index"]["indexed_commit"] == first["commit"]
        assert (await asyncio.wait_for(waiting, 2))["changes"][0]["path"] == NEW
        assert calls == 2
    finally:
        release.set()
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)
    await asyncio.wait_for(asyncio.gather(*api.index.tasks.pending()), 2)
    assert calls == 3
    assert (await api.get(BASE))["index"]["indexed_commit"] == second["commit"]


async def test_batch_checks_sign_in_and_drains_oversize_content(api, monkeypatch):
    url = f"/api/knowledge{CHANGES}"
    received = 0

    async def stream():
        nonlocal received
        for _ in range(6):
            received += 1
            yield b" " * MB

    assert (await api.http.post(url, content=stream())).status_code == 401
    assert received == 0
    assert kb_files.commit_limit(MB) == 50 * MB
    assert kb_files.commit_limit(75 * MB) == 75 * MB
    monkeypatch.setattr(kb_files, "commit_limit", lambda limit: 2 * MB)
    for headers in ({}, {"Content-Length": str(6 * MB)}):
        received = 0
        refused = await api.http.post(
            url, headers={**auth(api), **headers}, content=stream()
        )
        assert refused.status_code == 413
        assert refused.json()["detail"]["code"] == "commit_too_large"
        assert received == 6
    body = b'{"operations":[{"op":"put_file","path":"knowledge/list","text":"soup"}]}'
    ok = await api.http.post(
        url,
        headers={**auth(api), "Content-Type": "application/json"},
        content=body.ljust(4 * MB),
    )
    assert ok.status_code == 200


@pytest.mark.parametrize("server_stops", [False, True])
async def test_disconnected_write_and_repeat(api, server_stops):
    from orchestrator.services import kb_write_requests

    budget = configure(api).file_budget
    app = kb_files.FileTransfers(api.http._transport.app)
    key = "store-soup"
    data = {
        "operations": [
            {"op": "put_file", "path": PIC, "text": "x" * (MB + 12)},
            {"op": "create", "id": "soup", "title": "Soup", "body": "A bowl"},
        ],
        "idempotency_key": key,
    }
    body = json.dumps(data).encode()
    sent, disconnected, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    pending = [{"type": "http.request", "body": body, "more_body": False}]

    async def receive():
        if pending:
            return pending.pop()
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        pass

    commit = api.forge.commit_files

    async def slow(*args, **kwargs):
        result = await commit(*args, **kwargs)
        sent.set()
        await release.wait()
        return result

    scope = {
        "type": "http",
        "method": "POST",
        "path": f"/api/knowledge{CHANGES}",
        "headers": [
            (b"authorization", auth(api)["Authorization"].encode()),
            (b"content-type", b"application/json"),
        ],
        "query_string": b"",
        "scheme": "http",
        "server": ("srw", 80),
    }
    with (
        patch.object(api.forge, "commit_files", slow),
        patch.object(
            kb_write_requests, "give_back", wraps=kb_write_requests.give_back
        ) as give_back,
        patch.object(
            kb_write_requests, "let_go", wraps=kb_write_requests.let_go
        ) as let_go,
    ):
        task = asyncio.create_task(app(scope, receive, send))
        await asyncio.wait_for(sent.wait(), 3)
        if server_stops:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            let_go.assert_awaited_once()
        else:
            disconnected.set()
            await asyncio.sleep(0.05)
            assert not task.done()
            assert budget.available < budget.capacity
            release.set()
            await asyncio.wait_for(task, 3)
            assert await api.pool.fetchval(
                "SELECT finished_at IS NOT NULL FROM knowledge_write_requests WHERE idempotency_key=$1",
                key,
            )
            assert (await api.get(f"{BASE}/notes/soup"))["body"] == "A bowl"
        give_back.assert_not_awaited()
    assert budget.available == budget.capacity
    again = await api.ask("POST", CHANGES, json=data)
    assert again["repeated"] and not again["pending"]
    assert len(api.forge.commit_calls) == 1


async def test_two_text_batches_can_take_turns_with_space_for_one(api, monkeypatch):
    budget = kb_files.FileBudget(7 * MB)
    configure(api, file_budget=budget)
    monkeypatch.setattr(kb_files, "WAIT_SECONDS", 2)
    sent, release = asyncio.Event(), asyncio.Event()
    commit = api.forge.commit_files

    async def hold_first(*args, **kwargs):
        if not sent.is_set():
            sent.set()
            await release.wait()
        return await commit(*args, **kwargs)

    async def batch(path):
        return await api.ask(
            "POST",
            CHANGES,
            json={
                "operations": [{"op": "put_file", "path": path, "text": "x" * (2 * MB)}]
            },
        )

    with patch.object(api.forge, "commit_files", hold_first):
        first = asyncio.create_task(batch(PIC))
        second = asyncio.create_task(batch(NEW))
        try:
            await asyncio.wait_for(sent.wait(), 1)
            assert budget.available < MB
        finally:
            release.set()
            await asyncio.gather(first, second)
    assert budget.available == budget.capacity


@pytest.mark.parametrize("op", ["delete_file", "put_file", "move_file"])
async def test_guard_after_path_reuse(api, op):
    cup = "knowledge/cup.md"
    soup = "knowledge/soup.md"
    api.forge.push(REPO, {cup: "Cup", soup: "Soup"})
    last = {"op": op, "path": cup, "version": blob_id("Cup")}
    if op == "put_file":
        last["text"] = "---\nid: soup\n---\nHot"
    if op == "move_file":
        last["to"] = "knowledge/pot.md"
    body = {
        "operations": [
            {"op": "move_file", "path": cup, "to": "knowledge/cup2.md"},
            {"op": "move_file", "path": soup, "to": cup},
            last,
        ]
    }
    refused = await api.ask("POST", CHANGES, json=body, status=422)
    assert refused["detail"]["errors"][0]["status"] == 412
    assert not api.forge.commit_calls
    last["version"] = blob_id("Soup")
    done = await api.ask("POST", CHANGES, json=body)
    result = done["results"][-1]
    assert result["id"] == "soup" and result["previous_version"] == blob_id("Soup")
    assert api.forge.text(REPO, "knowledge/cup2.md").endswith("Cup")


async def test_new_note_at_vacated_path_has_no_previous_version(api):
    api.forge.push(REPO, {MENU: "Menu"})
    ops = [
        {"op": "move_file", "path": MENU, "to": "knowledge/list.md"},
        {"op": "put_file", "path": MENU, "text": "---\nid: dinner\n---\nSoup"},
    ]
    done = await api.ask("POST", CHANGES, json={"operations": ops})
    assert done["results"][-1]["previous_version"] is None


async def test_binary_link_candidates_keep_their_bytes(api):
    original = {
        "knowledge/log.md": b"\0![Bowl](bowl.png)",
        "knowledge/pic.gif": b"GIF89a![Bowl](bowl.png)",
        "knowledge/raw/index.md": b"\xff![Bowl](../bowl.png)",
        "knowledge/food.md": "GIF89a![Bowl](bowl.png)",
    }
    api.forge.push(REPO, {PIC: PNG, **original})
    dest = "knowledge/pics/index.md"
    ops = [
        {"op": "move_file", "path": PIC, "to": NEW},
        {"op": "move_file", "path": "knowledge/pic.gif", "to": dest},
    ]
    done = await api.ask("POST", CHANGES, json={"operations": ops})
    assert not done["links_updated"]
    assert api.forge.raw(REPO, dest) == original.pop("knowledge/pic.gif")
    for path, data in original.items():
        assert api.forge.raw(REPO, path) == (
            data.encode() if isinstance(data, str) else data
        )


async def test_oversize_header_is_a_candidate(api):
    text = '---\nphoto: "[Bowl](bowl.png)"\ninfo: ' + "x" * 65536 + "\n---\n# Menu\n"
    api.forge.push(REPO, {PIC: PNG, MENU: text})
    await api.sweep()
    assert await api.pool.fetchval(
        "SELECT properties IS NULL FROM knowledge_index WHERE path=$1", MENU
    )
    await api.ask("PATCH", f"{FILES}/{PIC}", json={"to": "knowledge/cup.png"})
    assert api.forge.text(REPO, MENU) == text.replace("bowl.png", "cup.png")


async def test_folded_path_conflicts_and_case_rename(api):
    other = "knowledge/Bowl.png"
    api.forge.push(REPO, {PIC: PNG, MENU: "Menu", "knowledge/café": "Cup"})
    for method, url, kwargs in [
        ("PUT", f"{FILES}/{other}", {"content": PNG}),
        ("PUT", f"{FILES}/knowledge/cafe\u0301", {"content": "Cup"}),
        ("PUT", f"{FILES}/knowledge/Menu.md", {"content": "Hot"}),
        (
            "POST",
            f"{BASE}/notes",
            {"json": {"id": "pot", "title": "Pot", "path": "knowledge/Menu.md"}},
        ),
        ("PATCH", f"{FILES}/knowledge/café", {"json": {"to": other}}),
    ]:
        detail = (await api.ask(method, url, status=409, **kwargs))["detail"]
        assert detail["code"] == "path_exists" and "computers" in detail["message"]
    await api.ask("PATCH", f"{FILES}/{PIC}", json={"to": other})
    await api.ask("PATCH", f"{FILES}/{MENU}", json={"to": "knowledge/Menu.md"})
    api.forge.push(REPO, {PIC: "pushed"})
    await api.ask("PUT", f"{FILES}/{PIC}", headers={"If-Match": "*"}, content="edited")
    ops = [
        {"op": "delete_file", "path": other},
        {"op": "move_file", "path": PIC, "to": other},
    ]
    await api.ask("POST", CHANGES, json={"operations": ops})
    assert api.forge.text(REPO, other) == "edited"


@pytest.mark.parametrize("broken", [False, True])
async def test_actual_changes_wake_feed(api, broken):
    text = "---\ntags: [bad\n---\n[Bowl](bowl.png)" if broken else "# Menu"
    api.forge.push(REPO, {PIC: PNG, MENU: text})
    await api.sweep()
    since = (await api.get(CHANGES, since="now"))["cursor"]
    waiting = asyncio.create_task(api.get(CHANGES, since=since, wait=4))
    try:
        await asyncio.sleep(0.2)
        ops = (
            [{"op": "move_file", "path": PIC, "to": NEW}]
            if broken
            else [
                {"op": "move_file", "path": MENU, "to": MENU},
                {"op": "put_file", "path": NEW, "text": "Cup"},
            ]
        )
        result = await api.ask("POST", CHANGES, json={"operations": ops})
        await asyncio.gather(*api.index.tasks.pending())
        assert (await api.get(BASE))["index"]["indexed_commit"] == result["commit"]
        assert (await asyncio.wait_for(waiting, 2))["changes"]
        if broken:
            assert await api.pool.fetchval(
                "SELECT blob_sha FROM knowledge_skipped_files WHERE path=$1", MENU
            ) == blob_id(api.forge.text(REPO, MENU))
    finally:
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)


async def test_delete_needs_no_size(api):
    api.forge.push(REPO, {PIC: PNG})
    tree = api.forge.list_tree

    async def without_size(*args, **kwargs):
        rows = await tree(*args, **kwargs)
        for row in rows:
            row.pop("size")
        return rows

    with patch.object(api.forge, "list_tree", without_size):
        result = await api.ask(
            "DELETE", f"{FILES}/{PIC}", headers={"If-Match": blob_id(PNG)}
        )
    assert result["deleted"]


async def test_budget_wait_releases_branch_and_replans(api):
    data = b"x" * (2 * MB)
    api.forge.push(REPO, {PIC: data})
    budget = configure(api).file_budget
    await budget.acquire(budget.capacity)
    pending = asyncio.create_task(
        api.ask(
            "PATCH",
            f"{FILES}/{PIC}",
            status=412,
            json={"to": NEW, "version": blob_id(data)},
        )
    )
    try:
        async with asyncio.timeout(2):
            while not budget._waiting:
                await asyncio.sleep(0.01)
        await asyncio.wait_for(
            api.ask("PUT", f"{FILES}/{PIC}", content=PNG, headers={"If-Match": "*"}), 1
        )
    finally:
        budget.release(budget.capacity)
        await asyncio.gather(pending, return_exceptions=True)
    assert (await pending)["detail"]["code"] == "version_changed"
    assert api.forge.raw(REPO, PIC) == PNG and api.forge.raw(REPO, NEW) is None
    assert budget.available == budget.capacity


async def test_repair_stops_at_commit_limit(api, monkeypatch):
    docs = {
        f"knowledge/{i}/index.md": "[Bowl](../bowl.png)" + "x" * 200 for i in range(9)
    }
    api.forge.push(REPO, {PIC: PNG, **docs})
    monkeypatch.setattr(kb_files, "commit_limit", lambda _: 500)
    with patch.object(api.forge, "read_blob", wraps=api.forge.read_blob) as read:
        result = await api.ask("PATCH", f"{FILES}/{PIC}", json={"to": NEW}, status=413)
    assert result["detail"]["code"] == "commit_too_large"
    assert sum(call.args[1] in docs for call in read.await_args_list) == 3


@pytest.mark.parametrize("cleanup", ["give_back", "let_go"])
async def test_key_cleanup_is_bounded(api, cleanup, monkeypatch):
    from orchestrator.services import kb_note_commands, kb_write_requests

    async def stall(*args, **kwargs):
        await asyncio.Event().wait()

    api.forge.push(REPO, {PIC: PNG})
    monkeypatch.setattr(kb_note_commands, "DEADLINE_SECONDS", 3)
    with patch.object(kb_write_requests, cleanup, side_effect=stall) as stuck:
        if cleanup == "give_back":
            path, status = NEW, 404
        else:
            path, status = PIC, 503
            monkeypatch.setattr(api.forge, "commit_files", stall)
        async with asyncio.timeout(3.2):
            response = await api.ask(
                "PATCH",
                f"{FILES}/{path}",
                json={"to": MENU if status == 404 else NEW, "idempotency_key": "soup"},
                status=status,
            )
        stuck.assert_awaited_once()
        assert response["detail"]["code"] == (
            "not_found" if status == 404 else "storage_unavailable"
        )


async def test_busy_repeat_includes_retry_after(api, monkeypatch):
    from orchestrator.services import kb_write_requests

    api.forge.push(REPO, {PIC: PNG})
    body = {"to": NEW, "idempotency_key": "busy"}
    await api.ask("PATCH", f"{FILES}/{PIC}", json=body)
    await api.pool.execute(
        "UPDATE knowledge_write_requests SET finished_at=NULL WHERE idempotency_key='busy'"
    )
    monkeypatch.setattr(kb_write_requests, "_WAIT_SECONDS", 0.05)
    response = await api.http.patch(
        f"/api/knowledge{FILES}/{PIC}", json=body, headers=auth(api)
    )
    assert response.status_code == 503
    assert int(response.headers["retry-after"]) > 0


async def test_delete_and_recreate_cannot_reuse_old_guard(api):
    api.forge.push(REPO, {MENU: "Old"})
    ops = [
        {"op": "delete", "id": "menu"},
        {"op": "create", "id": "menu", "title": "Menu", "path": MENU},
        {"op": "delete_file", "path": MENU, "version": blob_id("Old")},
    ]
    error = await api.ask("POST", CHANGES, json={"operations": ops}, status=422)
    assert error["detail"]["errors"][0]["status"] == 412


async def test_folded_path_conflict_on_restore_and_note_move(api):
    first = api.forge.push(REPO, {MENU: "Menu", "knowledge/soup.md": "Soup"})
    for method, url, data in [
        (
            "POST",
            f"{BASE}/notes/menu/restore",
            {"commit": first, "id": "copy", "path": "knowledge/Soup.md"},
        ),
        ("PATCH", f"{BASE}/notes/menu", {"path": "knowledge/Soup.md"}),
        (
            "POST",
            f"{BASE}/notes",
            {"title": "Soup", "id": "soup", "path": "knowledge/Soup.md"},
        ),
    ]:
        answer = await api.ask(method, url, json=data, status=409)
        assert answer["detail"]["code"] == "path_exists"


async def test_removing_skipped_note_refreshes_head(api):
    broken = "knowledge/broken.md"
    assert await api.pool.fetchval(
        "SELECT 1 FROM knowledge_skipped_files WHERE path=$1", broken
    )
    result = await api.ask("DELETE", f"{FILES}/{broken}")
    await asyncio.gather(*api.index.tasks.pending())
    assert (await api.get(BASE))["index"]["indexed_commit"] == result["commit"]


async def test_mixed_batch_refresh_follows_inline_index(api, monkeypatch):
    from orchestrator.services import kb_materialize, knowledge_bases

    stored = kb_materialize.store_committed_note
    look = knowledge_bases.look_at_git
    events = []

    async def record_store(**kwargs):
        result = await stored(**kwargs)
        events.append("stored")
        return result

    def record_refresh(*args, **kwargs):
        if kwargs.get("after_write"):
            events.append("refresh")
        return look(*args, **kwargs)

    monkeypatch.setattr(kb_materialize, "store_committed_note", record_store)
    monkeypatch.setattr(knowledge_bases, "look_at_git", record_refresh)
    ops = [
        {"op": "delete_file", "path": "knowledge/broken.md"},
        {"op": "create", "title": "Bowl"},
    ]
    result = await api.ask("POST", CHANGES, json={"operations": ops})
    await asyncio.gather(*api.index.tasks.pending())
    assert events == ["stored", "refresh"]
    assert not result["pending"]
