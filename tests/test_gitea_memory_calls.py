"""The forge calls personal memory needs, at the HTTP level.

``read_text_file`` tells found, missing, unreadable and unavailable apart;
``commit_text_file`` tells committed, refused and unknown apart and keeps the
forge's commit id and blob id; ``commit_exists`` answers None when the forge
does not; ``get_commits`` filters by path. The statuses are the ones Gitea
1.22.6 gave in the k3d probe (personal_memory.md §4.1).
"""

from __future__ import annotations

import base64
import json

import httpx
import pytest

from orchestrator.services import gitea as gitea_mod
from shared.runtime.services.forge import git_blob_sha

REPO = "project-0a1b2c3d-knowledge"


def _client(handler) -> gitea_mod.GiteaClient:
    client = gitea_mod.GiteaClient()
    client._url = "http://gitea"
    client._user = "srw-admin"
    client._initialized = True
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return client


def _content(text: bytes, **extra) -> dict:
    return {
        "type": "file",
        "encoding": "base64",
        "content": base64.b64encode(text).decode(),
        "sha": git_blob_sha(text),
        "last_commit_sha": "commit1",
        **extra,
    }


class TestRead:
    @pytest.mark.asyncio
    async def test_a_text_file_is_found_with_its_ids(self):
        seen = []

        def handler(request):
            seen.append(request)
            return httpx.Response(200, json=_content("- Uses pnpm\n".encode()))

        state = await _client(handler).read_text_file(
            REPO, "memory/MEMORY.md", ref="main"
        )

        assert state == gitea_mod.FileRead(
            "found", "- Uses pnpm\n", git_blob_sha(b"- Uses pnpm\n"), "commit1"
        )
        assert (
            seen[0].url.path
            == f"/api/v1/repos/srw-admin/{REPO}/contents/memory/MEMORY.md"
        )
        assert seen[0].url.params["ref"] == "main"

    @pytest.mark.parametrize(
        "response,status",
        [
            (httpx.Response(404, json={"message": "not found"}), "missing"),
            (httpx.Response(200, json=[{"type": "file"}]), "unreadable"),
            (httpx.Response(200, json=_content(b"\xff\xfe\x00")), "unreadable"),
            (httpx.Response(200, json=_content(b"x", encoding=None)), "unreadable"),
            (httpx.Response(500, text="boom"), "unavailable"),
            (httpx.Response(200, text="not json"), "unavailable"),
        ],
    )
    @pytest.mark.asyncio
    async def test_each_answer_has_its_status(self, response, status):
        state = await _client(lambda _r: response).read_text_file(
            REPO, "memory/MEMORY.md"
        )
        assert state.status == status

    @pytest.mark.asyncio
    async def test_no_answer_is_unavailable(self):
        def handler(request):
            raise httpx.ConnectTimeout("slow", request=request)

        state = await _client(handler).read_text_file(REPO, "memory/MEMORY.md")
        assert state.status == "unavailable"


class TestCommit:
    @pytest.mark.asyncio
    async def test_a_create_sends_no_sha_and_keeps_the_answer(self):
        bodies = []

        def handler(request):
            bodies.append(json.loads(request.content))
            return httpx.Response(
                201, json={"files": [{"sha": "blob2"}], "commit": {"sha": "commit2"}}
            )

        result = await _client(handler).commit_text_file(
            REPO, "main", "memory/MEMORY.md", "- x\n", message="memory: agent add"
        )

        assert result == gitea_mod.FileCommit("committed", "commit2", "blob2")
        (entry,) = bodies[0]["files"]
        assert entry["operation"] == "create" and "sha" not in entry
        assert base64.b64decode(entry["content"]).decode() == "- x\n"
        assert (
            bodies[0]["branch"] == "main"
            and bodies[0]["message"] == "memory: agent add"
        )

    @pytest.mark.asyncio
    async def test_an_update_and_a_delete_carry_the_blob_id(self):
        bodies = []

        def handler(request):
            bodies.append(json.loads(request.content))
            return httpx.Response(201, json={"files": [None], "commit": {"sha": "c"}})

        client = _client(handler)
        await client.commit_text_file(
            REPO, "main", "m", "y", message="m", blob_sha="blob1"
        )
        deleted = await client.commit_text_file(
            REPO, "main", "m", None, message="m", blob_sha="blob1"
        )

        assert [b["files"][0]["operation"] for b in bodies] == ["update", "delete"]
        assert all(b["files"][0]["sha"] == "blob1" for b in bodies)
        assert "content" not in bodies[1]["files"][0]
        assert deleted.status == "committed" and deleted.blob_sha is None

    @pytest.mark.asyncio
    async def test_a_delete_without_a_blob_id_is_a_programming_error(self):
        with pytest.raises(ValueError):
            await _client(lambda _r: httpx.Response(201)).commit_text_file(
                REPO, "main", "m", None, message="m"
            )

    @pytest.mark.parametrize(
        "response,status",
        [
            (httpx.Response(422, json={"message": "sha does not match"}), "refused"),
            (httpx.Response(409, json={"message": "conflict"}), "refused"),
            (httpx.Response(500, json={"message": "collision"}), "unknown"),
            (httpx.Response(404, json={"message": "no repo"}), "unknown"),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_refusal_is_not_an_outage(self, response, status):
        result = await _client(lambda _r: response).commit_text_file(
            REPO, "main", "m", "x", message="m", blob_sha="b"
        )
        assert result.status == status

    @pytest.mark.asyncio
    async def test_a_lost_answer_is_unknown(self):
        def handler(request):
            raise httpx.ReadTimeout("lost", request=request)

        result = await _client(handler).commit_text_file(
            REPO, "main", "m", "x", message="m"
        )
        assert result.status == "unknown"


class TestCommitsAndHistory:
    @pytest.mark.parametrize(
        "code,expected", [(200, True), (404, False), (422, False), (500, None)]
    )
    @pytest.mark.asyncio
    async def test_commit_exists(self, code, expected):
        seen = []

        def handler(request):
            seen.append(request)
            return httpx.Response(code, json={})

        assert await _client(handler).commit_exists(REPO, "abc123") is expected
        assert seen[0].url.path.endswith("/git/commits/abc123")

    @pytest.mark.asyncio
    async def test_history_is_filtered_by_path(self):
        seen = []

        def handler(request):
            seen.append(request)
            return httpx.Response(
                200,
                json=[
                    {
                        "sha": "c1",
                        "commit": {
                            "message": "memory: user add",
                            "author": {"name": "srw", "date": "2026-11-23T10:00:00Z"},
                        },
                    }
                ],
            )

        commits = await _client(handler).get_commits(
            REPO, sha="main", page=2, limit=20, path="memory/MEMORY.md"
        )

        assert commits[0]["sha"] == "c1" and commits[0]["message"] == "memory: user add"
        assert seen[0].url.params["path"] == "memory/MEMORY.md"
        assert seen[0].url.params["page"] == "2"

    @pytest.mark.asyncio
    async def test_an_uninitialised_client_answers_without_a_request(self):
        client = _client(lambda _r: pytest.fail("no request expected"))
        client._initialized = False
        assert (await client.read_text_file(REPO, "m")).status == "unavailable"
        assert (
            await client.commit_text_file(REPO, "main", "m", "x", message="m")
        ).status == ("unknown")
        assert await client.commit_exists(REPO, "abc") is None


class TestDeleteUser:
    """Account retirement's forge call (personal_memory.md §4.9)."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("lookup", "delete", "expected"),
        [
            ((200, {"login": "ann", "is_admin": False}), 204, True),
            ((404, {}), None, True),
            ((200, {"login": "boss", "is_admin": True}), None, "protected"),
            ((200, {"login": "srw-admin", "is_admin": False}), None, "protected"),
            ((200, {"login": "ann", "is_admin": False}), 500, False),
            ((503, {}), None, False),
        ],
    )
    async def test_it_deletes_with_purge_and_never_a_protected_account(
        self, lookup, delete, expected
    ):
        seen = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append((request.method, request.url.path, request.url.query.decode()))
            if request.method == "GET":
                return httpx.Response(lookup[0], json=lookup[1])
            return httpx.Response(delete or 500)

        login = lookup[1].get("login") or "ann"
        assert await _client(handler).delete_user(login, purge=True) == expected
        deletes = [s for s in seen if s[0] == "DELETE"]
        if delete is None:
            assert deletes == [], "nothing deleted"
        else:
            assert deletes == [("DELETE", f"/api/v1/admin/users/{login}", "purge=true")]
