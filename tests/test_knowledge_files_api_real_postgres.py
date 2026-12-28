"""One knowledge tree for the raw file routes, moves and note targets."""

import asyncio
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
        ("shopping", False, "note", "shopping"),
        ("gone bowl.png", True, None, None),
        ("shopping", False, None, None),
    ]
    assert note["targets"][0]["size"] == len(PNG)
    assert note["targets"][0]["version"] == blob_id(PNG)
    assert note["targets"][4]["markdown"] and not note["targets"][2]["markdown"]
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
    from orchestrator.application.http import install

    install(api.http._transport.app)
    service = configure(api, knowledge_file_max_bytes=MB)
    assert (await api.get(BASE))["limits"]["file_bytes"] == MB
    app = api.http._transport.app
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
                for _ in range(4):
                    await service.file_slots.acquire()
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
                    for _ in range(4):
                        service.file_slots.release()
        finally:
            server.should_exit = True
            await task
    assert not service.file_slots.locked()


async def test_large_transfers_share_capacity_and_release_it_on_failure(
    api, monkeypatch
):
    data = b"x" * (MB + 1)
    api.forge.push(REPO, {PIC: data})
    slots = configure(api).file_slots
    monkeypatch.setattr(kb_files, "WAIT_SECONDS", 0.05)
    for _ in range(4):
        await slots.acquire()
    assert slots.locked()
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
        for _ in range(4):
            slots.release()
    with patch.object(api.forge, "read_blob", return_value=BlobRead("unavailable")):
        assert (await raw(api, PIC)).status_code == 503
    assert (await raw(api, PIC)).content == data
    assert slots._value == 4


@pytest.mark.parametrize("phase", ["waiting", "reading", "answering"])
async def test_disconnect_frees_the_place(api, phase):
    data = b"x" * (MB + 1)
    api.forge.push(REPO, {PIC: data})
    slots = configure(api).file_slots
    if phase == "waiting":
        for _ in range(4):
            await slots.acquire()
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
        assert slots._value == (0 if phase == "waiting" else 3)
        disconnect.set()
        await asyncio.wait_for(call, 2)
    if phase == "waiting":
        for _ in range(4):
            slots.release()
    assert slots._value == 4 and not slots._waiters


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
        INSERT INTO knowledge_index(kb_id, project_id, path, note_id, title, note_type, content, blob_sha)
        SELECT $1,$1,'knowledge/n'||i||'.md','n'||i,'Tea','plan',
               CASE WHEN i=0 THEN $2 ELSE '![Other](plate.png)' END,
               CASE WHEN i=0 THEN $3 ELSE $4 END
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
