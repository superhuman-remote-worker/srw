"""Public contract for files in a project knowledge base."""

import asyncio
import hashlib
import json
import re
import tempfile
import time
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from urllib.parse import quote

import httpx
import pytest
import yaml

from tests import _forge_fake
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
MB = 1024**2
FILES = f"{BASE}/files"
CHANGES = f"{BASE}/changes"
NOTES = f"{BASE}/notes"
BOWL = "knowledge/bowl.png"
PIC = "knowledge/pics/bowl.png"
SOUP = "knowledge/recipes/soup.md"
PNG = b"\x89PNG\r\n\x1a\n\x00\xff\x80"
OLD = "0" * 40


def blob(data):
    digest = hashlib.sha1(b"blob %d\0" % len(data))
    digest.update(data)
    return digest.hexdigest()


def member(api, role="owner"):
    return next(
        user for (kb, user), r in api.people.roles.items() if kb == HOME and r == role
    )


def auth(api, token=None):
    token = token or api.people.token(member(api), "knowledge:read", "knowledge:write")
    return {"Authorization": f"Bearer {token}"}


def head(api):
    return api.forge.repos[REPO].commits[-1].sha


async def request(
    api,
    method,
    path,
    status=200,
    code=None,
    *,
    token=None,
    headers=None,
    base=BASE,
    **kw,
):
    encoded = quote(path).replace("/../", "/%2E%2E/").replace("/./", "/%2E/")
    url = f"/api/knowledge{base}/files/{encoded}"
    response = await api.http.request(
        method, url, headers={**auth(api, token), **(headers or {})}, **kw
    )
    allowed = status if isinstance(status, tuple) else (status,)
    assert response.status_code in allowed, (
        method,
        path,
        response.status_code,
        response.content[:300],
    )
    if code:
        detail = response.json()["detail"]
        assert detail["code"] == code and detail["message"].strip(), detail
    return response


async def batch(api, *ops, status=200, **kw):
    return await api.ask("POST", CHANGES, status=status, json={"operations": ops, **kw})


def move(path=BOWL, to=PIC, **kw):
    return {"op": "move_file", "path": path, "to": to, **kw}


def put(path, text, **kw):
    return {"op": "put_file", "path": path, "text": text, **kw}


def check_bytes(response, path, data, mime="application/octet-stream"):
    assert len(response.content) == len(data)
    assert response.content == data
    h = response.headers
    assert h["etag"] == f'"{blob(data)}"'
    assert h["content-type"] == mime
    mode = "attachment" if mime == "application/octet-stream" else "inline"
    disposition = h["content-disposition"]
    assert disposition.split(";")[0] == mode
    name = quote(path.rsplit("/", 1)[-1], safe="")
    assert f"filename*=UTF-8''{name}" in disposition
    check_security_headers(h)


def check_security_headers(h):
    assert h["x-content-type-options"] == "nosniff"
    assert h["content-security-policy"] == "default-src 'none'; sandbox"
    assert h["referrer-policy"] == "no-referrer"
    assert h["cache-control"] == "private, no-cache"


@pytest.mark.parametrize(
    "name,data,mime",
    [
        ("bowl.svg", b"<svg onload='1'/>", None),
        ("Schüssel 50% (1).bin", PNG, "image/png"),
        ("bowl.gif", b"\xff\xd8\xff\xe0\x00\x10JFIF\0", "image/jpeg"),
        ("bowl.txt", b"GIF87a" + bytes(8), "image/gif"),
        ("bowl", b"GIF89a" + bytes(8), "image/gif"),
        ("bowl.jpg", b"RIFF\x10\0\0\0WEBPVP8 " + bytes(12), "image/webp"),
        ("bowl.png", b"<html><script>1</script>", None),
        ("bowl.html", b"<h1>Soup</h1>", None),
        ("bowl.pdf", b"%PDF-1.6\n", None),
        ("bowl.canvas", b"{}", None),
        ("index.md", b"# Index\r\n", "text/markdown; charset=utf-8"),
        ("log.md", b"log", "text/markdown; charset=utf-8"),
        ("Photo.MD", b"picture", None),
        ("raw.md", b"\xff\xfe", None),
        ("soup.md", b"---\ntags: [\n---\n# Soup", "text/markdown; charset=utf-8"),
    ],
    ids=[
        "svg",
        "png",
        "jpeg",
        "gif87",
        "gif89",
        "webp",
        "fake-png",
        "html",
        "pdf",
        "canvas",
        "index",
        "log",
        "upper",
        "binary-md",
        "bad-header",
    ],
)
async def test_content_and_headers(api, name, data, mime):
    path = f"knowledge/{name}"
    payload = data.decode() if data.isascii() else data
    commit = api.forge.push(REPO, {path: payload})
    listed = next(row for row in (await api.get(FILES))["files"] if row["path"] == path)
    assert listed["kind"] == ("note" if name in ("raw.md", "soup.md") else "file")
    assert (listed["size"], listed["version"]) == (len(data), blob(data))
    for params in ({}, {"commit": commit}):
        check_bytes(
            await request(api, "GET", path, params=params),
            path,
            data,
            mime or "application/octet-stream",
        )


async def test_listed_paths_and_missing_revisions(api):
    for entry in (await api.get(FILES))["files"]:
        path = entry["path"]
        response = await request(api, "GET", path)
        assert response.content == api.forge.raw(REPO, path)
        assert response.headers["etag"] == f'"{entry["version"]}"'
    before = head(api)
    commit = api.forge.push(REPO, {BOWL: "old"})
    await request(api, "GET", BOWL, 404, "not_found", params={"commit": OLD})
    api.forge.push(REPO, {BOWL: None})
    for params in ({}, {"commit": before}, {"commit": OLD}):
        await request(api, "GET", BOWL, 404, "not_found", params=params)
    check_bytes(
        await request(api, "GET", BOWL, params={"commit": commit}), BOWL, b"old"
    )


async def test_conditional_read_never_fetches_the_blob(api):
    commit = api.forge.push(REPO, {BOWL: "peas"})
    tag = f'"{blob(b"peas")}"'
    miss = await request(api, "GET", BOWL, headers={"If-None-Match": '"different"'})
    assert miss.content == b"peas"
    with patch.object(
        api.forge, "read_blob", side_effect=AssertionError("read on 304")
    ) as fetch:
        for value in (tag, "*", "W/" + tag, f'"x", W/{tag}, "y"', f'{tag}, "other"'):
            for params in ({}, {"commit": commit}):
                r = await request(
                    api,
                    "GET",
                    BOWL,
                    304,
                    params=params,
                    headers={"If-None-Match": value},
                )
                assert r.content == b"" and r.headers["etag"] == tag
                check_security_headers(r.headers)
        fetch.assert_not_called()


async def test_symlink_cannot_read_private_bytes_or_move_them(api):
    path = "knowledge/card"
    commit = api.forge.push(
        REPO, {"memory/card": "private", path: _forge_fake.Symlink("../memory/card")}
    )
    assert path in {row["path"] for row in (await api.get(FILES))["files"]}
    for params in ({}, {"commit": commit}):
        r = await request(api, "GET", path, 422, "invalid_path", params=params)
        assert b"private" not in r.content
    await request(api, "PATCH", path, 422, "invalid_path", json={"to": PIC})
    assert head(api) == commit


async def test_mismatched_blob_is_never_served(api):
    commit = api.forge.push(REPO, {BOWL: "other bytes"})
    tree = await api.forge.list_tree(REPO, commit)
    declared = next(row for row in tree if row["path"] == BOWL)
    declared["sha"] = blob(b"right bytes")
    with patch.object(api.forge, "list_tree", return_value=tree):
        response = await request(
            api, "GET", BOWL, 422, "invalid_path", params={"commit": commit}
        )
        assert b"other bytes" not in response.content


async def test_submodule_not_in_files(api):
    tree = await api.forge.list_tree(REPO, "main")
    tree.append(
        {"type": "commit", "mode": "160000", "path": BOWL, "sha": head(api), "size": 0}
    )
    with patch.object(api.forge, "list_tree", return_value=tree):
        assert BOWL not in {row["path"] for row in (await api.get(FILES))["files"]}
        await request(api, "GET", BOWL, 404, "not_found")


@pytest.mark.parametrize(
    "name",
    [
        "index.md",
        "log.md",
        "Photo.MD",
        "menu.canvas",
        "empty",
        "pics/Schüssel (1) %.png",
    ],
)
async def test_file_lifecycle(api, name):
    path = "knowledge/" + name
    if path == "knowledge/index.md":
        api.forge.push(REPO, {path: None})
    for verb, method, data, previous in (
        ("add", "PUT", b"", None),
        ("change", "PUT", PNG, b""),
        ("delete", "DELETE", None, PNG),
    ):
        before = len(api.forge.repos[REPO].commits)
        guard = (
            {"If-None-Match": "*"}
            if previous is None
            else {"If-Match": f'"{blob(previous)}"'}
        )
        result = (await request(api, method, path, headers=guard, content=data)).json()
        assert len(api.forge.repos[REPO].commits) == before + 1
        assert api.forge.raw(REPO, path) == data
        expected = dict(
            kind="file",
            path=path,
            version=None if data is None else blob(data),
            size=None if data is None else len(data),
            commit=head(api),
            previous_version=None if previous is None else blob(previous),
            moved_from=None,
            links_updated=[],
            repeated=False,
            already_applied=False,
        )
        if data is None:
            expected["deleted"] = True
        assert {k: result[k] for k in expected} == expected
        if previous is None:
            assert result["previous_commit"] is None
        else:
            assert result["previous_commit"]
            old = await request(
                api, "GET", path, params={"commit": result["previous_commit"]}
            )
            assert old.content == previous
        message = api.forge.log(REPO)[0]
        assert message.splitlines()[0] == f"kb: {verb} {path}"
        for field in ("Request", "User", "Via"):
            assert re.search(rf"^SRW-{field}: \S+", message, re.M)
    await request(api, "DELETE", path, 404, "not_found")


async def test_create_replace_and_no_change(api):
    first = (await request(api, "PUT", BOWL, content=PNG)).json()
    again = (await request(api, "PUT", BOWL, content=PNG)).json()
    assert again["already_applied"] is True and again["commit"] is None
    await request(api, "PUT", BOWL, 428, "version_required", content=b"new")
    for guard in ({"If-None-Match": "*"}, {"If-Match": f'"{OLD}"'}):
        for body in (PNG, b"new"):
            r = await request(
                api, "PUT", BOWL, 412, "version_changed", headers=guard, content=body
            )
            assert r.json()["detail"]["file"] == {
                "path": BOWL,
                "size": len(PNG),
                "version": blob(PNG),
            }
    assert head(api) == first["commit"]
    await request(api, "PUT", BOWL, headers={"If-Match": "*"}, content=b"new")
    assert api.forge.raw(REPO, BOWL) == b"new"
    for guard in ("*", f'"{OLD}"'):
        r = await request(
            api,
            "PUT",
            PIC,
            412,
            "version_changed",
            content=b"x",
            headers={"If-Match": guard},
        )
        assert r.json()["detail"]["file"] is None


@pytest.mark.parametrize("method", ["PUT", "PATCH", "DELETE"])
async def test_if_match_forms(api, method):
    commit = api.forge.push(REPO, {BOWL: "old"})
    args = {"PUT": {"content": b"new"}, "PATCH": {"json": {"to": PIC}}, "DELETE": {}}[
        method
    ]
    for value in ("", '""', 'W/""'):
        await request(api, method, BOWL, 422, headers={"If-Match": value}, **args)
    for value in (OLD, f'W/"{OLD}"', f'"{OLD}", "other"'):
        await request(
            api, method, BOWL, (412, 422), headers={"If-Match": value}, **args
        )
    r = await request(
        api,
        method,
        BOWL,
        412,
        "version_changed",
        headers={"If-Match": f'"{OLD}"'},
        **args,
    )
    assert r.json()["detail"]["file"] == {
        "path": BOWL,
        "version": blob(b"old"),
        "size": 3,
    }
    assert head(api) == commit
    for value in (f'"{blob(b"old")}"', "*"):
        api.forge.push(REPO, {BOWL: "old", PIC: None})
        await request(api, method, BOWL, headers={"If-Match": value}, **args)
        assert api.forge.raw(REPO, BOWL) == (b"new" if method == "PUT" else None)


async def test_conflicting_guards_cannot_replace_or_move(api):
    start = api.forge.push(REPO, {BOWL: "old"})
    match = {"If-Match": f'"{blob(b"old")}"'}
    await request(
        api,
        "PUT",
        BOWL,
        (412, 422),
        headers={**match, "If-None-Match": "*"},
        content=b"new",
    )
    await request(
        api, "PATCH", BOWL, (412, 422), headers=match, json={"to": PIC, "version": OLD}
    )
    await request(
        api,
        "PATCH",
        BOWL,
        (412, 422),
        headers={"If-Match": f'"{OLD}"'},
        json={"to": PIC, "version": blob(b"old")},
    )
    assert head(api) == start


async def test_note_write_guards(api):
    data = b"---\nid: soup\n---\n# Soup\n"
    await request(
        api, "PUT", SOUP, 422, "invalid_header", content=b"---\ntags: [\n---\n# Soup"
    )
    note = (await request(api, "PUT", SOUP, content=data)).json()
    assert (note["id"], note["body"], note["version"]) == (
        "soup",
        "# Soup\n",
        blob(data),
    )
    await request(
        api,
        "PUT",
        SOUP,
        422,
        "id_fixed",
        headers={"If-Match": "*"},
        content=data.replace(b"soup", b"broth"),
    )
    full = data.ljust(1_000_000, b"x")
    await request(api, "PUT", SOUP, headers={"If-Match": "*"}, content=full)
    await request(
        api,
        "PUT",
        SOUP,
        413,
        "note_too_large",
        headers={"If-Match": "*"},
        content=full + b"x",
    )
    assert (await request(api, "GET", SOUP)).content == full
    await request(
        api,
        "DELETE",
        SOUP,
        412,
        "version_changed",
        headers={"If-Match": f'"{blob(data)}"'},
    )
    await request(api, "DELETE", SOUP, headers={"If-Match": f'"{blob(full)}"'})
    await request(api, "GET", SOUP, 404, "not_found")


async def test_note_move_by_path(api):
    note = (await request(api, "PUT", SOUP, content=b"# Soup\n")).json()
    await request(api, "PUT", "knowledge/menu.md", content=b"[[soup]]\n")
    moved = (
        await request(
            api,
            "PATCH",
            SOUP,
            json={"to": "knowledge/broth.md", "version": note["version"]},
        )
    ).json()
    assert (moved["id"], moved["body"], moved["moved_from"]) == (
        "soup",
        "# Soup\n",
        SOUP,
    )
    assert [r["id"] for r in moved["links_updated"]] == ["menu"]
    assert (await api.get(f"{NOTES}/menu"))["body"] == "[[broth]]\n"


LONG = "knowledge/" + ("x" * 120 + "/") * 3 + "a" * 27


@pytest.mark.parametrize(
    "path",
    [
        "memory/secret",
        "bowl.png",
        "knowledge2/pic",
        "knowledge//bowl",
        "knowledge/pics/",
        "knowledge/ bowl",
        "knowledge/pics /bowl",
        "knowledge/bowl ",
        "knowledge/.hidden/bowl",
        "knowledge/.bowl",
        "knowledge/a\\b",
        "knowledge/a\tb",
        "knowledge/a\x00b",
        "knowledge/" + "a" * 121,
        LONG + "x",
        "knowledge/../memory/secret",
        "knowledge/./bowl",
    ],
    ids=[
        "memory",
        "root",
        "prefix",
        "empty",
        "trailing",
        "leading-space",
        "folder-space",
        "end-space",
        "hidden-folder",
        "hidden",
        "backslash",
        "tab",
        "null",
        "component-length",
        "total-length",
        "traversal",
        "dot",
    ],
)
async def test_write_path(api, path):
    start = api.forge.push(REPO, {BOWL: "x"})
    code = "invalid_parameter" if "\0" in path else "invalid_path"
    await request(api, "PUT", path, 422, code, content=b"peas")
    await request(api, "PATCH", BOWL, 422, code, json={"to": path})
    assert head(api) == start


async def test_maximum_path_and_occupied_paths(api):
    assert len(LONG) == 400
    await request(api, "PUT", LONG, content=b"x")
    await request(api, "PUT", BOWL, content=b"x")
    for path, source in ((BOWL + "/small", LONG), ("knowledge/" + "x" * 120, BOWL)):
        await request(api, "PUT", path, 409, "path_exists", content=b"x")
        await request(api, "PATCH", source, 409, "path_exists", json={"to": path})


@pytest.mark.parametrize(
    "path",
    ["memory/card", "knowledge/../memory/card", "knowledge/a\\b", "knowledge//card"],
)
async def test_unsafe_source(api, path):
    before = api.forge.push(REPO, {"memory/card": "private"})
    for method in ("GET", "DELETE", "PATCH"):
        kw = {"json": {"to": PIC}} if method == "PATCH" else {}
        r = await request(api, method, path, 422, "invalid_path", **kw)
        assert b"private" not in r.content
    assert head(api) == before


async def test_dot_files_can_be_read_and_removed(api):
    path = "knowledge/.pics/.bowl"
    api.forge.push(REPO, {path: "peas"})
    assert (await request(api, "GET", path)).content == b"peas"
    await request(
        api, "PUT", path, 422, "invalid_path", content=b"x", headers={"If-Match": "*"}
    )
    await request(api, "DELETE", path)
    await request(api, "GET", path, 404, "not_found")


async def test_move_links_and_delete(api):
    menu = "knowledge/menu.md"
    text = (
        "---\ntitle: '[[bowl.png]]'\nphoto: '![[bowl.png]]'\n---\n"
        "![Bowl](bowl.png) ![[bowl.png|300]] [[bowl.png]]\r\n"
        '[Dish](<bowl.png#Salt>) [Dish](bowl.png#Salt "Soup")\n'
        "`[[bowl.png]]`\n```\n![Bowl](bowl.png)\n```\n"
    )
    changed = (
        "---\ntitle: '[[bowl.png]]'\nphoto: '![[big bowl.png]]'\n---\n"
        "![Bowl](pics/big%20bowl.png) ![[big bowl.png|300]] [[big bowl.png]]\r\n"
        '[Dish](<pics/big bowl.png#Salt>) [Dish](pics/big%20bowl.png#Salt "Soup")\n'
        "`[[bowl.png]]`\n```\n![Bowl](bowl.png)\n```\n"
    )
    to = "knowledge/pics/big bowl.png"
    api.forge.push(REPO, {BOWL: PNG, menu: text})
    await api.sweep()
    count = len(api.forge.repos[REPO].commits)
    done = (
        await request(api, "PATCH", BOWL, json={"to": to, "version": blob(PNG)})
    ).json()
    assert len(api.forge.repos[REPO].commits) == count + 1
    assert done["commit"] == head(api)
    assert done["kind"] == "file" and done["size"] == len(PNG)
    assert done["version"] == done["previous_version"] == blob(PNG)
    assert (done["path"], done["moved_from"]) == (to, BOWL)
    assert not done["repeated"] and not done["already_applied"]
    assert done["links_updated"] == [
        {"path": menu, "id": "menu", "version": blob(changed.encode())}
    ]
    assert api.forge.log(REPO)[0].splitlines()[0] in (
        f"kb: move {BOWL}",
        f"kb: move {to}",
    )
    assert (
        await request(api, "GET", BOWL, params={"commit": done["previous_commit"]})
    ).content == PNG
    assert api.forge.raw(REPO, menu) == changed.encode()
    assert api.forge.raw(REPO, to) == PNG
    await request(api, "DELETE", to)
    assert api.forge.raw(REPO, menu) == changed.encode()
    assert all(
        t["kind"] is None
        for t in (await api.get(f"{NOTES}/menu", include="targets"))["targets"]
    )


async def test_capture_by_folder_and_disabled_move(api):
    path = "knowledge/recipes/bowl.png"
    other = "knowledge/pics/plate.png"
    api.forge.push(
        REPO, {SOUP: "[[bowl.png]] ![[plate.png]]", PIC: "first", other: "second"}
    )
    await api.sweep()
    await request(api, "PATCH", other, json={"to": path})
    assert api.forge.raw(REPO, SOUP) == b"[[pics/bowl.png]] ![[recipes/bowl.png]]"
    await request(api, "PATCH", path, json={"to": other, "update_links": False})
    assert api.forge.raw(REPO, SOUP) == b"[[pics/bowl.png]] ![[recipes/bowl.png]]"


async def test_move_validation(api):
    start = api.forge.push(REPO, {BOWL: "old", SOUP: "# Soup", PIC: "taken"})
    await request(
        api, "PATCH", "knowledge/missing", 404, "not_found", json={"to": BOWL}
    )
    await request(api, "PATCH", BOWL, 409, "path_exists", json={"to": PIC})
    await request(
        api, "PATCH", SOUP, 422, "invalid_path", json={"to": "knowledge/soup.pdf"}
    )
    for to in (
        "knowledge/menu.md",
        "knowledge/menu.md.md",
        *(f"knowledge/a{c}/b" for c in "[]#^|"),
    ):
        await request(api, "PATCH", BOWL, 422, "invalid_path", json={"to": to})
    for body in (
        {},
        {"to": PIC, "unknown": True},
        *({"to": PIC, "update_links": v} for v in ("false", 1, None)),
        {"to": PIC, "version": ""},
    ):
        await request(api, "PATCH", BOWL, 422, json=body)
    stale = await request(
        api,
        "PATCH",
        BOWL,
        412,
        "version_changed",
        json={"to": "knowledge/new.png", "version": OLD},
    )
    assert stale.json()["detail"]["file"] == {
        "path": BOWL,
        "size": 3,
        "version": blob(b"old"),
    }
    same = (await request(api, "PATCH", BOWL, json={"to": BOWL})).json()
    assert same["already_applied"] and same["commit"] is None
    assert head(api) == start


async def test_explicit_defaults_and_unindexed_markdown(api):
    index = "knowledge/index.md"
    broken = "knowledge/broken.md"
    first = "---\ntags: [\n---\n"
    api.forge.push(
        REPO,
        {BOWL: "peas", index: "![[bowl.png|300]]", broken: first + "![Bowl](bowl.png)"},
    )
    body = dict(
        to="knowledge/dish.png",
        update_links=True,
        version=None,
        message=None,
        idempotency_key=None,
    )
    moved = (await request(api, "PATCH", BOWL, json=body)).json()
    expected = {
        index: b"![[dish.png|300]]",
        broken: (first + "![Bowl](dish.png)").encode(),
    }
    for path, data in expected.items():
        assert api.forge.raw(REPO, path) == data
    assert sorted(moved["links_updated"], key=lambda row: row["path"]) == [
        {"path": p, "id": None, "version": blob(expected[p])} for p in sorted(expected)
    ]


@pytest.mark.parametrize("outcome", ["lose_answer", "collide"])
async def test_retry_and_repeat(api, outcome):
    api.forge.push(REPO, {BOWL: "old"})
    api.forge.script(outcome)
    body = {
        "to": PIC,
        "message": "Put the picture with the recipe",
        "idempotency_key": "move-bowl",
    }
    before = len(api.forge.repos[REPO].commits)
    first = (await request(api, "PATCH", BOWL, json=body)).json()
    assert head(api) == first["commit"] and not first["repeated"]
    assert api.forge.log(REPO)[0].startswith(body["message"])
    again = (await request(api, "PATCH", BOWL, json=body)).json()
    assert again == {**first, "repeated": True}
    await request(
        api,
        "PATCH",
        BOWL,
        409,
        "idempotency_key_reused",
        json={**body, "to": "knowledge/new"},
    )
    assert len(api.forge.repos[REPO].commits) == before + 1
    assert len(api.forge.commit_calls) == (1 if outcome == "lose_answer" else 2)


async def test_racing_writer_wins(api):
    api.forge.push(REPO, {BOWL: "first"})
    api.forge.before_commit = lambda: api.forge.push(REPO, {BOWL: "last"})
    r = await request(
        api,
        "PATCH",
        BOWL,
        412,
        "version_changed",
        json={"to": PIC, "version": blob(b"first")},
    )
    assert r.json()["detail"]["file"] == {
        "path": BOWL,
        "size": 4,
        "version": blob(b"last"),
    }
    assert api.forge.raw(REPO, BOWL) == b"last" and api.forge.raw(REPO, PIC) is None


async def test_repeat_key_when_the_forge_cannot_confirm_the_move(api):
    api.forge.push(REPO, {BOWL: "peas"})
    api.forge.script("lose_answer")
    body = {"to": PIC, "idempotency_key": "hidden-move"}
    with patch.object(api.forge, "get_commits", return_value=None):
        unknown = await request(
            api, "PATCH", BOWL, 503, "storage_unavailable", json=body
        )
        assert int(unknown.headers["retry-after"]) > 0
    landed = head(api)
    assert api.forge.raw(REPO, PIC) == b"peas"
    replay = (await request(api, "PATCH", BOWL, json=body)).json()
    assert replay["repeated"] and replay["commit"] == landed
    assert len(api.forge.commit_calls) == 1


async def test_mixed_batch_dry_run_and_repeat(api):
    path = "knowledge/menu.canvas"
    text = "Gemüse"
    dest = "knowledge/food/soup.md"
    start = api.forge.push(
        REPO,
        {BOWL: PNG, SOUP: "---\nid: soup\n---\n![Bowl](../bowl.png)\n", path: "old"},
    )
    await api.sweep()
    ops = [
        move(),
        move(SOUP, dest),
        put("knowledge/card", text),
        {"op": "delete_file", "path": path},
    ]
    preview = await batch(api, *ops, dry_run=True, idempotency_key="menu")
    assert preview["dry_run"] and preview["commit"] is None and head(api) == start
    done = await batch(api, *ops, idempotency_key="menu")
    assert done["commit"] == head(api) != start and not done["dry_run"]
    assert len(api.forge.commit_calls) == 1
    assert preview["results"] == done["results"]
    assert len(done["results"]) == 4
    moved, note, added, deleted = done["results"]
    for entry, op, new, source, previous, data in [
        (moved, "move_file", PIC, BOWL, PNG, PNG),
        (added, "put_file", "knowledge/card", None, None, text.encode()),
        (deleted, "delete_file", path, None, b"old", None),
    ]:
        expected = dict(
            id=None,
            op=op,
            path=new,
            moved_from=source,
            previous_version=blob(previous) if previous else None,
            size=len(data) if data else None,
            version=blob(data) if data else None,
            already_applied=False,
        )
        assert {k: entry[k] for k in expected} == expected
        assert api.forge.raw(REPO, new) == data
    assert note["id"] == "soup" and note["moved_from"] == SOUP
    assert (
        api.forge.raw(REPO, dest) == b"---\nid: soup\n---\n![Bowl](../pics/bowl.png)\n"
    )
    assert await batch(api, *ops, idempotency_key="menu") == {**done, "repeated": True}
    assert (await batch(api, move(), status=409, idempotency_key="menu"))["detail"][
        "code"
    ] == "idempotency_key_reused"


async def test_batch_refusals_are_atomic(api):
    start = api.forge.push(REPO, {BOWL: "peas", PIC: "rice"})
    for op, status, code in [
        (move(), 409, "path_exists"),
        (move(to=SOUP), 422, "invalid_path"),
        (put(PIC, "new", version=OLD), 412, "version_changed"),
        ({"op": "delete_file", "path": BOWL, "version": OLD}, 412, "version_changed"),
    ]:
        detail = (await batch(api, put("knowledge/menu", "x"), op, status=422))[
            "detail"
        ]
        assert detail["code"] == "operations_refused"
        (error,) = detail["errors"]
        assert (error["index"], error["status"], error["code"]) == (1, status, code)
    for op in (move(update_links=0), move(extra=True), move(version="")):
        await batch(api, op, status=422)
    assert head(api) == start


async def test_targets_use_live_files_and_preserve_distinct_spellings(api):
    card = "knowledge/recipes/card.md"
    note = b"---\nid: soup\n---\n# Soup\n"
    body = (
        "---\nphoto: '[[header.png]]'\n---\n"
        '![Bowl](<../pics/bowl.png#top> "Title") ![Again](../pics/bowl.png)\n'
        "[[soup#Salt|Soup]] [[soup]] ![[soup|300]] [[gone.png]]\n"
        "[[bowl.png]] [Bowl](bowl.png) [Peas](../peas%20soup.pdf#page=3)\n"
        "[x](#Salt) [[#Rice]] [a](https://example.invalid) [b](mailto:x@example.invalid)\n"
        "[x](//example.invalid) [x](../../memory/secret) `[[code]]`\n~~~\n![[fence]]\n~~~\n"
    )
    start = api.forge.push(REPO, {card: body, SOUP: note.decode(), PIC: "old"})
    await api.sweep()
    pdf = "knowledge/peas soup.pdf"
    local = "knowledge/recipes/pics/bowl.png"
    api.forge.push(REPO, {PIC: "changed", pdf: "new", local: "local", BOWL: "root"})
    result = await api.get(f"{NOTES}/card", include=["links", "targets"])
    assert "outgoing" in result["links"]
    expected = []
    for ref, embed, markdown, path, data in [
        ("../pics/bowl.png", True, True, PIC, b"changed"),
        ("soup", False, False, SOUP, note),
        ("soup", True, False, SOUP, note),
        ("gone.png", False, False, None, None),
        ("bowl.png", False, False, local, b"local"),
        ("bowl.png", False, True, BOWL, b"root"),
        ("../peas%20soup.pdf", False, True, pdf, b"new"),
    ]:
        expected.append(
            dict(
                ref=ref,
                embed=embed,
                markdown=markdown,
                path=path,
                id="soup" if path == SOUP else None,
                kind="note" if path == SOUP else "file" if path else None,
                version=blob(data) if data else None,
                size=len(data) if data else None,
            )
        )
    assert result["targets"] == expected
    assert (await api.get(f"{NOTES}/card", include="links,targets"))[
        "targets"
    ] == expected
    refused = await api.get(
        f"{NOTES}/card", include="targets", commit=start, status=422
    )
    assert refused["detail"]["code"] == "invalid_parameter"


async def test_feed_matches_equal_blobs_once_in_order(api):
    a, b, c, d, e = [f"knowledge/{p}.png" for p in "abcde"]
    api.forge.push(REPO, {b: "same", a: "same"})
    since = (await api.get(CHANGES, since="now"))["cursor"]
    api.forge.push(REPO, {a: None, b: None, e: "same", d: "same", c: "same"})
    entries = (await api.get(CHANGES, since=since))["changes"]
    assert [(row["change"], row["path"], row["moved_from"]) for row in entries] == [
        ("changed", c, a),
        ("changed", d, b),
        ("changed", e, None),
    ]
    assert all(
        row["version"] == blob(b"same") and row["kind"] == "file" for row in entries
    )


async def test_wait_and_index_after_file_only_write(api):
    since = (await api.get(CHANGES, since="now"))["cursor"]
    waiting = asyncio.create_task(api.get(CHANGES, since=since, wait=8))
    try:
        await asyncio.sleep(0.15)
        assert not waiting.done()
        with patch.object(
            api.embeddings, "embed_batch", wraps=api.embeddings.embed_batch
        ) as embed:
            done = (await request(api, "PUT", BOWL, content=PNG)).json()
            async with asyncio.timeout(3):
                (entry,) = (await waiting)["changes"]
                assert (entry["path"], entry["version"]) == (BOWL, blob(PNG))
            async with asyncio.timeout(5):
                while True:
                    index = (await api.get(BASE))["index"]
                    if (
                        index["state"] == "ready"
                        and index["indexed_commit"] == done["commit"]
                    ):
                        break
                    await asyncio.sleep(0.1)
            assert index["pending"] == 0
            embed.assert_not_called()
    finally:
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)


@pytest.mark.parametrize(
    "access,read,write",
    [
        ("owner", 200, 200),
        ("viewer", 200, 403),
        ("editor", 200, 200),
        ("read", 200, 403),
        ("scoped-read", 200, 403),
        ("scoped-write", 200, 200),
        ("other", (403, 404), (403, 404)),
    ],
    ids=["owner", "viewer", "editor", "read", "scoped-read", "scoped-write", "other"],
)
async def test_roles_and_scopes(api, access, read, write):
    owner, viewer = member(api), member(api, "viewer")
    user = viewer if access in ("viewer", "editor") else owner
    if access == "editor":
        api.people.roles[HOME, user] = "editor"
    scopes = {
        "read": ["knowledge:read"],
        "scoped-read": [f"knowledge:read:{HOME}"],
        "scoped-write": [f"knowledge:write:{HOME}"],
        "other": [f"knowledge:write:{WORK}"],
    }
    token = api.people.token(
        user, *scopes.get(access, ["knowledge:read", "knowledge:write"])
    )
    api.forge.push(REPO, {BOWL: "old"})
    listing = await api.http.get(f"/api/knowledge{FILES}", headers=auth(api, token))
    assert listing.status_code in ((403, 404) if access == "other" else (read,))
    await request(api, "GET", BOWL, read, token=token)
    await request(
        api, "PUT", BOWL, write, token=token, headers={"If-Match": "*"}, content=b"new"
    )
    await request(api, "PATCH", BOWL, write, token=token, json={"to": PIC})
    await request(api, "DELETE", PIC if write == 200 else BOWL, write, token=token)
    if write != 200:
        assert not api.forge.commit_calls


@pytest.mark.parametrize("method", ["GET", "PUT", "PATCH", "DELETE"])
async def test_connected(api, method):
    base = f"/bases/{CONNECTED}"
    args = {"PUT": {"content": b"x"}, "PATCH": {"json": {"to": PIC}}}.get(method, {})
    await request(api, method, BOWL, 501, "not_supported_here", base=base, **args)
    if method == "GET":
        for path, params in (("files", {}), ("notes/soup", {"include": "targets"})):
            answer = await api.get(f"{base}/{path}", status=501, **params)
            assert answer["detail"]["code"] == "not_supported_here"


async def test_archived(api):
    api.forge.push(REPO, {BOWL: "old"})
    api.people.projects[HOME]["status"] = "archived"
    await request(api, "GET", BOWL)
    await request(api, "PUT", PIC, 409, "archived", content=b"x")
    await request(api, "PATCH", BOWL, 409, "archived", json={"to": PIC})
    await request(api, "DELETE", BOWL)
    assert api.forge.raw(REPO, BOWL) is None


@pytest.mark.parametrize("tag", ["ready", "parallel-safe"])
async def test_note_owner_only(api, tag):
    editor = member(api, "viewer")
    api.people.roles[HOME, editor] = "editor"
    token = api.people.token(editor, "knowledge:write")
    ticket = f"---\ntags: [{tag}]\n---\n# Soup\n"
    await request(
        api, "PUT", SOUP, 403, "owner_only", token=token, content=ticket.encode()
    )
    for text in (ticket, "---\ntype: charter\n---\n# Soup\n"):
        api.forge.push(REPO, {SOUP: text})
        await api.sweep()
        await request(
            api,
            "PUT",
            SOUP,
            403,
            "owner_only",
            token=token,
            headers={"If-Match": "*"},
            content=b"# Soup\n",
        )
    await request(api, "DELETE", SOUP, 403, "owner_only", token=token)
    assert not api.forge.commit_calls


async def test_editor_cannot_move_charter_by_path(api):
    editor = member(api, "viewer")
    api.people.roles[HOME, editor] = "editor"
    token = api.people.token(editor, "knowledge:write")
    api.forge.push(REPO, {SOUP: "---\ntype: charter\n---\n# Soup\n"})
    await api.sweep()
    await request(
        api,
        "PATCH",
        SOUP,
        403,
        "owner_only",
        token=token,
        json={"to": "knowledge/broth.md"},
    )


def application(monkeypatch, mb=None):
    from orchestrator.application import DeploymentSettings, create_app

    monkeypatch.setenv("VECTOR_DB_URL", "postgresql://test:test@localhost/test")
    if mb is None:
        monkeypatch.delenv("KNOWLEDGE_FILE_MAX_MB", raising=False)
    else:
        monkeypatch.setenv("KNOWLEDGE_FILE_MAX_MB", str(mb))
    settings = DeploymentSettings.from_environment()
    assert settings.knowledge_file_max_bytes == (mb or 25) * MB
    return create_app(settings=settings)


def configure(api, monkeypatch, mb):
    """Use the installation's settings with the stage's forge and databases."""
    installed = application(
        monkeypatch, mb
    ).state.knowledge_bases_dependencies_factory()
    state = api.http._transport.app.state
    stage_deps = state.knowledge_bases_dependencies_factory()
    service = replace(
        installed.service,
        store=api.people,
        vector_db=api.pool,
        gitea_client=api.forge,
        knowledge_index=api.index,
        turns=stage_deps.service.turns,
    )
    state.knowledge_bases_dependencies_factory = lambda: replace(
        installed, service=service, store=api.people, feeds=stage_deps.feeds
    )


async def test_installation_advertises_files(api, monkeypatch):
    from orchestrator.application import create_app

    monkeypatch.setenv("VECTOR_DB_URL", "postgresql://test:test@localhost/test")
    app = create_app()
    app.state.store = api.people
    dep = replace(app.state.version_dependencies_factory(), store=api.people)
    app.state.version_dependencies_factory = lambda: dep
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://srw"
    ) as client:
        response = await client.get("/api/version", headers=auth(api))
        assert response.status_code == 200
        assert "files" in response.json()["knowledge_api"]


async def test_chart_setting():
    chart = Path(__file__).resolve().parents[1] / "helm"
    values = (chart / "values.yaml").read_text()
    assert yaml.safe_load(values)["orchestrator"]["knowledgeFileMaxMb"] == 25
    setting = values.index("knowledgeFileMaxMb:")
    comment = values[max(0, setting - 300) : setting].lower()
    assert "version" in comment and "full size" in comment
    schema = json.loads((chart / "values.schema.json").read_text())
    value = schema["properties"]["orchestrator"]["properties"]["knowledgeFileMaxMb"]
    assert (value["type"], value["minimum"], value["maximum"]) == ("integer", 1, 100)
    templates = "\n".join(
        p.read_text() for p in (chart / "templates").rglob("*") if p.is_file()
    )
    assert re.search(
        r"KNOWLEDGE_FILE_MAX_MB.{0,200}knowledgeFileMaxMb", templates, re.S
    )


async def test_default_limit(api, monkeypatch):
    assert (await api.get(BASE))["limits"] == {
        "note_bytes": 1_000_000,
        "file_bytes": 25 * MB,
    }
    application(monkeypatch)
    data = b"\x80" * (25 * MB)
    ok = await request(api, "PUT", BOWL, content=data)
    assert ok.json()["size"] == len(data)
    assert api.forge.raw(REPO, BOWL) == data
    big = await request(api, "PUT", PIC, 413, "file_too_large", content=data + b"x")
    assert "25 MB" in big.json()["detail"]["message"]


async def test_small_limit_drains_body_and_counts_utf8_bytes(api, monkeypatch):
    configure(api, monkeypatch, 1)
    assert (await api.get(BASE))["limits"] == {
        "note_bytes": 1_000_000,
        "file_bytes": MB,
    }
    data = "ü" * (MB // 2)
    await request(api, "PUT", BOWL, content=data.encode())
    for headers in ({"Content-Length": str(MB + 2)}, {}):
        drained = []

        async def chunks():
            for chunk in (data.encode(), b"x", b"y"):
                yield chunk
            drained.append(True)

        r = await request(
            api, "PUT", PIC, 413, "file_too_large", headers=headers, content=chunks()
        )
        assert drained and "1 MB" in r.json()["detail"]["message"]
    await batch(api, put(PIC, data))
    refused = await batch(api, put("knowledge/big", data + "x"), status=422)
    (error,) = refused["detail"]["errors"]
    assert (error["status"], error["code"]) == (413, "file_too_large")
    api.forge.push(REPO, {"knowledge/big": "x" * (MB + 1)})
    assert len((await request(api, "GET", "knowledge/big")).content) == MB + 1
    await request(
        api,
        "PATCH",
        "knowledge/big",
        413,
        "file_too_large",
        json={"to": "knowledge/new"},
    )
    await request(api, "DELETE", "knowledge/big")


async def test_read_ceiling(api):
    data = b"x" * (100 * MB)
    api.forge.push(REPO, {PIC: data, BOWL: data + b"x"})
    check_bytes(await request(api, "GET", PIC), PIC, data)
    await request(api, "GET", BOWL, 413, "file_too_large")


@pytest.mark.parametrize(
    "mb,total", [(25, 50), (60, 60)], ids=["floor", "larger-setting"]
)
async def test_commit_limit_and_dry_run(api, monkeypatch, mb, total):
    configure(api, monkeypatch, mb)
    half = "x" * (total // 2 * MB)
    start = api.forge.push(REPO, {BOWL: half, PIC: half})
    ops = [move(BOWL, "knowledge/a"), move(PIC, "knowledge/b")]
    with patch.object(api.forge, "read_blob", wraps=api.forge.read_blob) as fetch:
        preview = await batch(api, *ops, dry_run=True)
        assert preview["commit"] is None
        assert all(c.args[1] == "knowledge/index.md" for c in fetch.await_args_list)
    for dry in (True, False):
        refused = await batch(
            api, *ops, put("knowledge/c", "x"), dry_run=dry, status=413
        )
        assert refused["detail"]["code"] == "commit_too_large"
        assert "batches" in refused["detail"]["message"].lower()
        assert head(api) == start


async def test_upload_spools_and_body_time_is_excluded(api, monkeypatch):
    configure(api, monkeypatch, 4)
    spooled = asyncio.Event()
    rollover = tempfile.SpooledTemporaryFile.rollover

    def record(file):
        rollover(file)
        spooled.set()

    async def slow():
        yield b"x" * (2 * MB)
        assert spooled.is_set()
        await asyncio.sleep(21)
        yield b"y"

    monkeypatch.setattr(tempfile.SpooledTemporaryFile, "rollover", record)
    done = await request(api, "PUT", BOWL, content=slow())
    assert done.json()["size"] == 2 * MB + 1


async def test_write_deadline_after_the_body(api):
    async def stalled(*args, **kwargs):
        await asyncio.sleep(30)
        pytest.fail("forge call outlived the write deadline")

    start = head(api)
    with patch.object(api.forge, "commit_files", side_effect=stalled) as commit:
        async with asyncio.timeout(21):
            unavailable = await request(
                api, "PUT", BOWL, 503, "storage_unavailable", content=PNG
            )
        assert commit.await_count and int(unavailable.headers["retry-after"]) > 0
    assert head(api) == start


async def test_large_reads_hold_capacity_through_send_and_disconnect(api, monkeypatch):
    """Slow phones share the byte budget with other readers and writers."""
    size = 3 * MB
    state = api.http._transport.app.state
    budget = state.knowledge_bases_dependencies_factory().service.file_budget
    assert budget.capacity == 256 * MB
    api.forge.push(REPO, {BOWL: "x" * size})
    transport = api.http._transport
    app = transport.app
    blocked = asyncio.Queue()
    release = asyncio.Event()

    async def pause(scope, receive, send):
        async def send_body(message):
            if (
                scope["query_string"] == b""
                and scope["method"] == "GET"
                and message["type"] == "http.response.body"
                and message.get("body")
                and not release.is_set()
            ):
                blocked.put_nowait(None)
                await release.wait()
            await send(message)

        await app(scope, receive, send_body)

    # Test the normal route before pausing successful sends.
    assert len((await request(api, "GET", BOWL)).content) == size
    monkeypatch.setattr(transport, "app", pause)
    tasks = [asyncio.create_task(request(api, "GET", BOWL)) for _ in range(4)]
    try:
        async with asyncio.timeout(5):
            for _ in tasks:
                await blocked.get()
        assert (
            len((await request(api, "GET", BOWL, params={"commit": head(api)})).content)
            == size
        )
        assert budget.available == budget.capacity - 4 * size
        # One phone frees less than a writer needs. Two free enough.
        reserved = budget.available
        await budget.acquire(reserved)
        start = time.monotonic()
        r = await request(
            api, "GET", BOWL, 503, "storage_unavailable", params={"commit": head(api)}
        )
        assert 14 <= time.monotonic() - start < 20
        assert int(r.headers["retry-after"]) > 0
        pending = asyncio.create_task(request(api, "PUT", PIC, content=b"y" * size))
        tasks.append(pending)
        moving = asyncio.create_task(
            request(api, "PATCH", BOWL, json={"to": "knowledge/big.png"})
        )
        tasks.append(moving)
        await asyncio.sleep(0.25)
        assert not pending.done() and not moving.done()
        tasks[0].cancel()
        await asyncio.gather(tasks[0], return_exceptions=True)
        assert not pending.done() and not moving.done()
        tasks[1].cancel()
        async with asyncio.timeout(5):
            await asyncio.gather(pending, moving)
        release.set()
        await asyncio.gather(*tasks[2:4])
        budget.release(reserved)
        assert budget.available == budget.capacity
    finally:
        release.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
