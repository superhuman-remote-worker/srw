"""Files above 10 MiB are read whole from Gitea, never as empty files.

Above ``DEFAULT_MAX_BLOB_SIZE`` Gitea's contents route answers 200 with the
file's size and an empty ``content``. The forge here answers as Gitea 1.22.6
did on k3d (2026-12-25): content up to and including 10 MiB, none above, and
the raw route for every size.
"""

from __future__ import annotations

import base64
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from orchestrator.services import gitea as gitea_mod
from shared.runtime.services.forge import git_blob_sha
from orchestrator.services import project_loops, subjob_output
from orchestrator.services.cloud.base import SessionFolderHandle
from orchestrator.services.job_export import JobExportDependencies, deliver_job_outbox

MIB = 1024 * 1024
ROOT = "/api/v1/repos/srw/job-1"
JOB_ID = "682baab8-0000-4000-8000-000000000001"


class _Gitea:
    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = files
        self.requests: list[httpx.Request] = []
        self.raw_status = 200
        self.raw_cut = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        route, _, path = request.url.path.removeprefix(f"{ROOT}/").partition("/")
        body = self.files.get(path)
        if body is None:
            return httpx.Response(404, json={"message": "not found"})
        if route == "raw":
            sent = body[: len(body) - self.raw_cut]
            return httpx.Response(self.raw_status, content=sent)
        assert route == "contents"
        shown = body if len(body) <= 10 * MIB else b""
        return httpx.Response(
            200,
            json={
                "type": "file",
                "encoding": "base64",
                "size": len(body),
                "content": base64.b64encode(shown).decode(),
                "sha": git_blob_sha(body),
                "last_commit_sha": "commit1",
            },
        )

    def client(self) -> gitea_mod.GiteaClient:
        return _client(self)

    def routes(self) -> list[str]:
        return [
            r.url.path.removeprefix(f"{ROOT}/").split("/")[0] for r in self.requests
        ]


def _client(handler) -> gitea_mod.GiteaClient:
    client = gitea_mod.GiteaClient()
    client._url = "http://gitea"
    client._user = "srw"
    client._initialized = True
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return client


@pytest.fixture(scope="module")
def video() -> bytes:
    return bytes(range(256)) * (11 * MIB // 256)


class TestRead:
    @pytest.mark.asyncio
    async def test_a_file_above_10_mib_is_read_whole_at_the_same_ref(self, video):
        forge = _Gitea({"out/a ü.mp4": video})

        got = await forge.client().get_file_bytes("job-1", "out/a ü.mp4", ref="job/1")

        assert got == video
        assert forge.routes() == ["contents", "raw"]
        assert [r.url.params["ref"] for r in forge.requests] == ["job/1", "job/1"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("size", [0, 5, 10 * MIB])
    async def test_a_file_up_to_10_mib_takes_one_request(self, size):
        forge = _Gitea({"a.bin": b"x" * size})

        assert await forge.client().get_file_bytes("job-1", "a.bin") == b"x" * size
        assert forge.routes() == ["contents"]

    @pytest.mark.asyncio
    async def test_a_large_text_is_read_as_text(self):
        text = "ü" * (6 * MIB)
        forge = _Gitea({"a.md": text.encode()})

        assert await forge.client().get_file_content("job-1", "a.md") == text

    @pytest.mark.asyncio
    async def test_a_failed_or_cut_off_read_is_no_file(self, video):
        forge = _Gitea({"a.mp4": video})
        forge.raw_status = 500
        assert await forge.client().get_file_bytes("job-1", "a.mp4") is None

        forge.raw_status, forge.raw_cut = 200, 1
        assert await forge.client().get_file_bytes("job-1", "a.mp4") is None

    @pytest.mark.asyncio
    async def test_a_file_above_the_limit_is_refused_before_it_is_loaded(
        self, video, monkeypatch, caplog
    ):
        monkeypatch.setattr(gitea_mod, "MAX_FILE_READ_BYTES", len(video) - 1)
        forge = _Gitea({"private/a.mp4": video})

        with caplog.at_level(logging.WARNING):
            got = await forge.client().get_file_bytes(
                "job-1", "private/a.mp4", redact_coordinates=True
            )

        assert got is None
        assert forge.routes() == ["contents"]
        assert str(len(video)) in caplog.text
        assert "private/a.mp4" not in caplog.text

    @pytest.mark.asyncio
    async def test_the_memory_read_calls_a_large_file_unreadable_not_empty(self, video):
        read = await _Gitea({"m.md": video}).client().read_text_file("job-1", "m.md")
        empty = await _Gitea({"m.md": b""}).client().read_text_file("job-1", "m.md")

        assert (read.status, read.blob_sha) == ("unreadable", git_blob_sha(video))
        assert (empty.status, empty.text) == ("found", "")


@pytest.mark.asyncio
async def test_a_large_job_result_arrives_whole_in_the_cloud_folder(video):
    backend = MagicMock(backend_id="nextcloud")
    handle = SessionFolderHandle(backend="nextcloud", native_id="sessions/job")
    backend.ensure_session_folder = AsyncMock(return_value=handle)
    backend.create_session_folder = AsyncMock(return_value=handle)
    backend.put_session_file = AsyncMock()
    backend.ensure_user = AsyncMock(return_value="u")
    backend.share_session_folder = AsyncMock()
    store = MagicMock()
    store.update_job_exported_folder = AsyncMock(return_value=True)
    store.merge_job_context = AsyncMock(return_value=True)

    result = await deliver_job_outbox(
        job={
            "id": JOB_ID,
            "status": "completed",
            "description": "Cut the video",
            "freeze_data": {"deliverables": ["output/a.mp4"]},
            "user_id": "u1",
        },
        owner={"id": "u1", "email": "u@example.org"},
        dependencies=JobExportDependencies(
            store=store,
            forge=_Gitea({"output/a.mp4": video}).client(),
            cloud_router=SimpleNamespace(for_owner=lambda *_a, **_k: backend),
            resolve_job_repo=AsyncMock(return_value=("job-1", "main")),
        ),
    )

    assert result["files_copied"] == 1
    assert backend.put_session_file.await_args.kwargs["content"] == video


def _subjob_dependencies(tree: list[dict]) -> subjob_output.SubjobOutputDependencies:
    jobs = {
        "child-01": {
            "id": "child-01",
            "parent_job_id": "parent-1",
            "repo_name": "job-1",
            "branch_name": "subjob/child",
            "config_name": "designer",
            "context": {},
        },
        "parent-1": {"id": "parent-1", "branch_name": "main"},
    }
    store = MagicMock()
    store.get_job = AsyncMock(side_effect=jobs.get)
    store.update_job_merge_status = AsyncMock(return_value=True)
    store.merge_job_context = AsyncMock(return_value=True)
    forge = MagicMock(is_initialized=True)
    forge.list_tree = AsyncMock(return_value=tree)
    forge.list_contents = AsyncMock(return_value=[])
    forge.get_commits = AsyncMock(return_value=[])
    forge.get_file_bytes = AsyncMock(
        side_effect=lambda _r, path, ref, max_bytes: path.encode()
    )
    forge.change_files = AsyncMock(return_value=True)
    return subjob_output.SubjobOutputDependencies(store=store, forge=forge)


def _blob(path: str, size: int) -> dict:
    return {"path": path, "type": "blob", "sha": "beef", "size": size}


@pytest.mark.asyncio
async def test_a_graft_names_the_files_that_do_not_fit_one_commit():
    """A file that never fits must not fail the graft: a completion command
    would repeat it until the parent is stuck."""
    limit = gitea_mod.MAX_FILE_READ_BYTES
    dependencies = _subjob_dependencies(
        [
            _blob("output/a.md", 5),
            _blob("output/film.mp4", limit + 1),
            _blob("output/half.bin", limit - 5),
            _blob("output/one_more.md", 1),
            _blob("notes.md", limit),
        ]
    )

    result = await subjob_output.graft_subjob_output(
        "child-01", dependencies=dependencies
    )

    assert result["status"] == "grafted"
    files = {
        f["path"].split("/", 2)[2]: base64.b64decode(f["content_b64"]).decode()
        for f in dependencies.forge.change_files.await_args.args[2]
    }
    notice = files.pop("NOT_COPIED-child-01.md")
    assert files == {"a.md": "output/a.md", "half.bin": "output/half.bin"}
    assert "subjob/child" in notice
    assert (
        f"- output/film.mp4 ({limit + 1} bytes)\n- output/one_more.md (1 bytes)\n"
        in notice
    )


@pytest.mark.asyncio
async def test_deliverables_too_large_for_one_commit_merge_through_git():
    forge = MagicMock()
    forge.get_compare = AsyncMock(return_value={"total_commits": 1, "commits": []})
    forge.create_pr = AsyncMock(return_value={"number": 7, "url": "u", "state": "open"})
    forge.merge_pr = AsyncMock(return_value=True)
    forge.probe_pr_merged = AsyncMock(return_value=None)
    forge.list_pull_requests = AsyncMock(return_value=[])
    forge.get_commits = AsyncMock(return_value=[])
    forge.get_branch_head_sha = AsyncMock(return_value="c0ffee00" * 5)
    forge.get_file_bytes = AsyncMock()
    forge.change_files = AsyncMock()
    half = gitea_mod.MAX_FILE_READ_BYTES // 2 + 1
    forge.list_tree = AsyncMock(return_value=[_blob("a.bin", half), _blob("b", half)])

    status, _sha, notes = await project_loops.merge_loop_job_contribution(
        forge,
        {
            "id": JOB_ID,
            "repo_name": "project-1-jobs",
            "branch_name": "job/682baab8",
            "description": "Loop",
            "context": {"required_deliverables": ["a.bin", "b"]},
        },
        ctx={"loop_role": "developer", "loop_iteration": 1},
    )

    assert status == "merged"
    assert "too large for one commit" in notes[0]
    forge.merge_pr.assert_awaited_once()
    forge.get_file_bytes.assert_not_awaited()
    forge.change_files.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("length", [None, "40", "2"])
async def test_blob_stops_at_the_limit_with_or_without_a_size(length):
    class Body(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self):
            assert length != "40", "An oversize body should stay unread"
            yield b"12"
            yield b"34"
            raise AssertionError("The first block over the limit must stop the read")

        async def aclose(self):
            self.closed = True

    body = Body()

    def handler(request):
        assert request.url.raw_path == (
            f"{ROOT}/raw/knowledge/a%20%23.bin?ref=old".encode()
        )
        headers = {"Content-Length": length} if length else {}
        return httpx.Response(200, stream=body, headers=headers)

    client = _client(handler)
    result = await client.read_blob(
        "job-1",
        "knowledge/a #.bin",
        ref="old",
        version=git_blob_sha(b"12"),
        max_bytes=2,
    )
    assert result.status == "too_large" and not result.data
    assert result.size == (40 if length == "40" else None)
    assert body.closed
    await client.close()


@pytest.mark.asyncio
async def test_blob_does_not_return_a_prefix_after_a_timeout():
    class Body(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"12"
            raise httpx.ReadTimeout("no more data")

    client = _client(lambda request: httpx.Response(200, stream=Body()))
    result = await client.read_blob(
        "job-1", "knowledge/a.bin", ref="old", version=git_blob_sha(b"12"), max_bytes=2
    )
    assert result.status == "unavailable" and not result.data
    await client.close()
