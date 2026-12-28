"""``commit_files`` of both forges, and the waiting line for a branch.

What the write command does next depends on the four answers it can get, so
each status a forge sends has to end as the right one of them.
"""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from orchestrator.services import gitea as gitea_mod
from shared.commit_turns import CommitTurns
from shared.runtime.services import forge

CREATE = {"path": "knowledge/a.md", "operation": "create", "content_b64": "eA=="}
UPDATE = {**CREATE, "operation": "update", "sha": "abc"}
DELETE = {"path": "knowledge/b.md", "operation": "delete", "sha": "def"}


def _gitea(answer):
    seen = []

    def handler(request):
        seen.append(request)
        return answer(request)

    client = gitea_mod.GiteaClient()
    client._initialized, client._url, client._user = True, "http://gitea", "srw"
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return client, seen


def _github(answer, monkeypatch):
    seen = []

    def handler(request):
        seen.append(request)
        return answer(request)

    monkeypatch.setattr(forge, "_transport", httpx.MockTransport(handler))
    repo = forge.ForgeRepo("github", "https://api.github.com", "me", "vault", "t")
    return forge.GitHubClient(repo), seen


@pytest.mark.asyncio
async def test_gitea_takes_several_files_in_one_commit():
    client, seen = _gitea(
        lambda _: httpx.Response(201, json={"commit": {"sha": "c1"}, "files": []})
    )
    done = await client.commit_files("vault", "main", [UPDATE, DELETE], "why")
    assert (done.status, done.commit_sha) == ("committed", "c1")
    ((request,),) = (seen,)
    assert (request.method, request.url.path) == (
        "POST",
        "/api/v1/repos/srw/vault/contents",
    )
    assert json.loads(request.content) == {
        "branch": "main",
        "message": "why",
        "files": [
            {
                "operation": "update",
                "path": "knowledge/a.md",
                "content": "eA==",
                "sha": "abc",
            },
            {"operation": "delete", "path": "knowledge/b.md", "sha": "def"},
        ],
    }
    with pytest.raises(gitea_mod.GiteaPathError):
        await client.commit_files("vault", "main", [{**CREATE, "path": "../x"}], "m")
    assert len(seen) == 1


def _gone(_request):
    raise httpx.ReadTimeout("no answer")


#: What a forge answers, and what the caller makes of it.
ANSWERS = [
    (lambda _: httpx.Response(422, json={}), "refused"),
    (lambda _: httpx.Response(409, json={}), "refused"),
    (lambda _: httpx.Response(404, json={}), "refused"),
    # Gitea's answer to a lost race for the branch.
    (lambda _: httpx.Response(500, json={}), "unknown"),
    (_gone, "unanswered"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("answer", "status"), ANSWERS)
async def test_what_gitea_says(answer, status):
    client, _ = _gitea(answer)
    assert (await client.commit_files("v", "main", [CREATE], "m")).status == status


@pytest.mark.asyncio
@pytest.mark.parametrize(("answer", "status"), ANSWERS)
async def test_what_github_says(answer, status, monkeypatch):
    client, _ = _github(answer, monkeypatch)
    done = await client.commit_files("vault", "main", [CREATE], "m")
    assert done.status == status


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("file", "method", "body"),
    [
        (CREATE, "PUT", {"content": "eA=="}),
        (UPDATE, "PUT", {"content": "eA==", "sha": "abc"}),
        (DELETE, "DELETE", {"sha": "def"}),
    ],
)
async def test_github_takes_one_file(file, method, body, monkeypatch):
    client, seen = _github(
        lambda _: httpx.Response(200, json={"commit": {"sha": "c1"}}), monkeypatch
    )
    done = await client.commit_files("vault", "main", [file], "why")
    assert (done.status, done.commit_sha) == ("committed", "c1")
    assert seen[0].method == method
    assert seen[0].url.path == f"/repos/me/vault/contents/{file['path']}"
    sent = json.loads(seen[0].content)
    assert sent == {"message": "why", "branch": "main", **body}
    two = await client.commit_files("vault", "main", [CREATE, DELETE], "why")
    assert two.status == "refused" and len(seen) == 1


@pytest.mark.asyncio
async def test_github_lists_commits_as_gitea_does(monkeypatch):
    commit = {
        "sha": "c1",
        "commit": {"message": "m", "author": {"name": "a", "date": "2026-12-25"}},
    }
    client, seen = _github(lambda _: httpx.Response(200, json=[commit]), monkeypatch)
    assert await client.get_commits("vault", sha="main", limit=50) == [
        {
            "sha": "c1",
            "parents": [],
            "message": "m",
            "author": "a",
            "date": "2026-12-25",
        }
    ]
    assert dict(seen[0].url.params) == {"sha": "main", "page": "1", "per_page": "50"}
    assert await client.get_commits("vault", files=True) is None


@pytest.mark.asyncio
async def test_commits_to_one_branch_go_one_after_the_other():
    running, most = [], 0

    async def handler(request):
        nonlocal most
        running.append(request)
        most = max(most, len(running))
        await asyncio.sleep(0.01)
        running.pop()
        return httpx.Response(201, json={})

    client, _ = _gitea(lambda _: None)
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    # The memory's, the agents' and the API's commits stand in one line.
    await asyncio.gather(
        client.commit_files("v", "main", [CREATE], "m"),
        client.change_files("v", "main", [CREATE], "m"),
        client.commit_text_file("v", "main", "a.md", "x", message="m"),
        client.delete_path("v", "main", "a.md", "m", expected_sha="abc"),
    )
    assert most == 1
    await asyncio.gather(
        client.commit_files("v", "main", [CREATE], "m"),
        client.commit_files("other", "main", [CREATE], "m"),
    )
    assert most == 2


@pytest.mark.asyncio
async def test_a_wait_has_a_limit_and_leaves_nothing_behind():
    turns, order = CommitTurns(), []

    async def hold(name, seconds):
        async with turns.take("v", patience=5) as mine:
            order.append((name, mine))
            await asyncio.sleep(seconds)

    first = asyncio.create_task(hold("first", 0.1))
    await asyncio.sleep(0)
    async with turns.take("v", patience=0.01) as mine:
        assert mine is False
    second = asyncio.create_task(hold("second", 0))
    third = asyncio.create_task(hold("third", 0))
    await asyncio.sleep(0)
    second.cancel()
    await asyncio.gather(first, second, third, return_exceptions=True)
    assert order == [("first", True), ("third", True)]
    assert turns._lines == {}


@pytest.mark.asyncio
async def test_path_pages_end_before_the_next_one_begins(monkeypatch):
    history = [
        {
            "sha": str(i),
            "parents": [{"sha": str(i - 1)}],
            "commit": {"message": "Groceries", "committer": {"date": "2026-01-03"}},
        }
        for i in range(130, 0, -1)
    ]

    def page(request):
        params = request.url.params
        assert params["sha"] == "start" and params["path"] == CREATE["path"]
        number = int(params["page"])
        start = (number - 1) * 50
        if "per_page" in params:
            assert params["per_page"] == "50"
            return httpx.Response(200, json=history[start : start + 50])
        assert params["limit"] == "50" and params["files"] == "false"
        return httpx.Response(200, json=history[start : start + number * 50])

    for client, _ in (_github(page, monkeypatch), _gitea(page)):
        seen = []
        for number in range(1, 5):
            seen.extend(
                await client.get_commits(
                    "vault", sha="start", page=number, limit=100, path=CREATE["path"]
                )
            )
        assert [c["sha"] for c in seen] == [c["sha"] for c in history]
        assert seen[0]["parents"] == ["129"]
        assert seen[0]["committed_at"] == "2026-01-03"


@pytest.mark.asyncio
async def test_a_missing_path_and_a_failed_request(monkeypatch):
    for status, expected in ((404, []), (500, None)):
        client, _ = _gitea(lambda _: httpx.Response(status))
        assert await client.get_commits("vault", path=CREATE["path"]) is None
        client, _ = _gitea(
            lambda r: httpx.Response(status)
            if "path" in r.url.params
            else httpx.Response(200, json=[{"sha": "a", "commit": {}}])
        )
        assert await client.get_commits("vault", path=CREATE["path"]) == expected
        client, _ = _github(
            lambda _: httpx.Response(200 if status == 404 else status, json=[]),
            monkeypatch,
        )
        assert await client.get_commits("vault", path=CREATE["path"]) == expected


@pytest.mark.asyncio
async def test_github_reads_text_at_a_commit(monkeypatch):
    blob = forge.git_blob_sha(b"x")
    content = {"type": "file", "encoding": "base64", "content": "eA==\n", "sha": blob}
    client, seen = _github(lambda _: httpx.Response(200, json=content), monkeypatch)
    assert await client.read_text_file(
        "vault", "knowledge/a #.md", ref="old"
    ) == forge.FileRead("found", "x", blob)
    assert str(seen[0].url).endswith("/vault/contents/knowledge/a%20%23.md?ref=old")
    assert (await client.read_text_file("vault", "a/../b")).status == "unavailable"
    assert len(seen) == 1
    content["sha"] = forge.git_blob_sha(b"target.md")
    link = await client.read_text_file("vault", "link.md")
    assert link.status == "unreadable" and not link.text
    for status, verdict in (
        (404, "missing"),
        (500, "unavailable"),
        (200, "unreadable"),
    ):
        client, _ = _github(
            lambda _: httpx.Response(status, json={**content, "encoding": "none"}),
            monkeypatch,
        )
        assert (
            await client.read_text_file("vault", "knowledge/a.md")
        ).status == verdict
