"""Read back a picture above the Gitea contents limit through the KB API."""

from dataclasses import replace
from hashlib import sha1

import pytest

from tests import _kb_api
from tests._kb_api import BASE, HOME, postgres, stage  # noqa: F401
from tests.test_knowledge_history_real_gitea import REPO, forge as gitea, server  # noqa: F401

FILES = f"{BASE}/files/knowledge"
OLD = "bowl.png"
NEW = "pics/bowl.png"


@pytest.fixture
def repository(monkeypatch):
    monkeypatch.setattr(_kb_api, "REPO", REPO)


@pytest.mark.asyncio
async def test_picture_round_trip(repository, api, gitea):  # noqa: F811
    api.forge = gitea
    api.index = replace(api.index, gitea_client=gitea)
    state = api.http._transport.app.state
    deps = replace(state.knowledge_bases_dependencies_factory(), service=api.service())
    state.knowledge_bases_dependencies_factory = lambda: deps
    assert (await api.sweep())["errors"] == 0
    owner = next(
        user
        for (kb, user), role in api.people.roles.items()
        if kb == HOME and role == "owner"
    )
    auth = {"Authorization": "Bearer " + api.people.token(owner, "knowledge:read")}
    picture = b"\x89PNG\r\n\x1a\n" + (bytes(range(256)) * (12 * 4096))[8:]
    version = sha1(b"blob %d\0" % len(picture) + picture).hexdigest()

    async def read(path, status=200, **params):
        response = await api.http.get(
            f"/api/knowledge{FILES}/{path}", headers=auth, params=params
        )
        assert response.status_code == status, response.content[:200]
        return response

    note = b"# Soup\n\n![Bowl](bowl.png) ![[bowl.png|300]]\n"
    await api.ask("PUT", f"{FILES}/soup.md", content=note)
    assert (await read("soup.md")).content == note
    added = await api.ask(
        "PUT", f"{FILES}/{OLD}", content=picture, headers={"If-None-Match": "*"}
    )
    assert (added["version"], added["size"]) == (version, 12 * 1024**2)
    assert (await read(OLD)).content == picture

    moved = await api.ask(
        "PATCH", f"{FILES}/{OLD}", json={"to": "knowledge/" + NEW, "version": version}
    )
    assert moved["moved_from"] == "knowledge/" + OLD
    assert [row["id"] for row in moved["links_updated"]] == ["soup"]
    await read(OLD, 404)
    assert (await read(OLD, commit=moved["previous_commit"])).content == picture
    assert (await read(NEW, commit=moved["commit"])).content == picture
    changed = note.replace(b"(bowl.png)", b"(pics/bowl.png)")
    assert (await read("soup.md", commit=moved["commit"])).content == changed

    removed = await api.ask(
        "DELETE", f"{FILES}/{NEW}", headers={"If-Match": f'"{version}"'}
    )
    await read(NEW, 404)
    assert (await read("soup.md")).content == changed
    old = await read(NEW, commit=removed["previous_commit"])
    assert old.content == picture and old.headers["etag"] == f'"{version}"'
    restored = await api.ask(
        "PUT", f"{FILES}/{NEW}", content=old.content, headers={"If-None-Match": "*"}
    )
    assert restored["version"] == version
    assert (await read(NEW)).content == picture
    assert (await api.get(f"{BASE}/notes/soup", include="targets"))["targets"][0][
        "version"
    ] == version
