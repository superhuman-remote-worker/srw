"""R1.B04 lane C — the job workspace-browser (Gitea proxy) routes.

Characterization first: before this extraction only two of the five routes had
any coverage at all (``tests/test_job_access.py`` pins the cross-user 403 on
``list_repo_contents``/``get_repo_file``; ``tests/test_gitea_path_safety.py``
drives three of them for traversal). Nothing pinned the refusal *order*
(gate → 503 → repo resolution), the exact 404 strings, the job-branch default
ref, the ``sha == "main"`` substitution, or the job-prefix tag filter. Those
are written down here before the move is relied on.
"""

from __future__ import annotations

import base64
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from orchestrator.routers.job_repo import (
    JobRepoDependencies,
    get_repo_diff,
    get_repo_file,
    list_repo_commits,
    list_repo_contents,
    list_repo_tags,
    router as job_repo_router,
)
from orchestrator.services import gitea as gitea_mod, job_repo_reads
from shared.commit_turns import CommitTurns
from tests._mounted_router import mount_router
from tests._route_inventory import mounted_route_objects


JOB_ID = "a6fa6f2a-9101-4c1e-9b9e-0000000000c1"
USER = {"id": "00000000-0000-0000-0000-0000000000u1".replace("u", "e")}
REPO = "job-a6fa6f2a"
BRANCH = "job/a6fa6f2a"


def _forge(**over):
    forge = SimpleNamespace(
        is_initialized=True,
        list_contents=AsyncMock(return_value=[{"name": "a.py", "type": "file"}]),
        get_file_bytes=AsyncMock(return_value=b"hello"),
        get_commits_between=AsyncMock(return_value={"total_commits": 1, "commits": []}),
        get_commits=AsyncMock(return_value=[{"sha": "abc"}]),
        get_diff=AsyncMock(return_value="--- a\n+++ b\n"),
        get_tags=AsyncMock(
            return_value=[
                {"name": "a6fa6f2a-v1", "sha": "1"},
                {"name": "deadbeef-v1", "sha": "2"},
            ]
        ),
    )
    for key, value in over.items():
        setattr(forge, key, value)
    return forge


def _deps(*, forge=None, resolve=None, gate=None, store=None):
    resolved = resolve or AsyncMock(return_value=(REPO, BRANCH))
    reads = job_repo_reads.JobRepoReadDependencies(
        forge=forge or _forge(), resolve_job_repo=resolved
    )
    route_deps = JobRepoDependencies(
        store=store or SimpleNamespace(name="store"),
        repo_reads=reads,
    )
    if gate is not None:
        route_deps = replace(route_deps, require_job_access=gate)
    else:
        route_deps = replace(
            route_deps,
            require_job_access=AsyncMock(return_value=(USER, {"id": JOB_ID})),
        )
    return route_deps


def _request():
    return SimpleNamespace(headers={})


class TestAuthorizationOrder:
    @pytest.mark.parametrize(
        ("handler", "kwargs"),
        [
            (list_repo_contents, {"path": "", "ref": None}),
            (get_repo_file, {"path": "a.py", "ref": None}),
            (
                list_repo_commits,
                {"sha": "main", "since_ref": None, "page": 1, "limit": 20},
            ),
            (get_repo_diff, {"base": "aaa", "head": "HEAD"}),
            (list_repo_tags, {"all_jobs": False}),
        ],
    )
    @pytest.mark.asyncio
    async def test_the_gate_refuses_before_the_forge_is_ever_touched(
        self, handler, kwargs
    ):
        gate = AsyncMock(side_effect=HTTPException(403, "Access denied"))
        forge = _forge()
        deps = _deps(forge=forge, gate=gate)

        with pytest.raises(HTTPException) as exc:
            await handler(_request(), JOB_ID, dependencies=deps, **kwargs)

        assert exc.value.status_code == 403
        gate.assert_awaited_once_with(_ANY_REQUEST, deps.store, JOB_ID)
        forge.list_contents.assert_not_awaited()
        deps.repo_reads.resolve_job_repo.assert_not_awaited()

    @pytest.mark.parametrize(
        ("handler", "kwargs", "detail"),
        [
            (list_repo_contents, {"path": "", "ref": None}, "Gitea not available"),
            (get_repo_file, {"path": "a.py", "ref": None}, "Gitea not available"),
            (
                list_repo_commits,
                {"sha": "main", "since_ref": None, "page": 1, "limit": 20},
                "Gitea not available",
            ),
            (get_repo_diff, {"base": "aaa", "head": "HEAD"}, "Gitea not available"),
            (list_repo_tags, {"all_jobs": False}, "Gitea not available"),
        ],
    )
    @pytest.mark.asyncio
    async def test_an_uninitialized_forge_is_a_503_before_repo_resolution(
        self, handler, kwargs, detail
    ):
        deps = _deps(forge=_forge(is_initialized=False))

        with pytest.raises(HTTPException) as exc:
            await handler(_request(), JOB_ID, dependencies=deps, **kwargs)

        assert exc.value.status_code == 503
        assert exc.value.detail == detail
        deps.repo_reads.resolve_job_repo.assert_not_awaited()


class _AnyRequest:
    def __eq__(self, other):
        return True

    def __repr__(self):
        return "<any request>"


_ANY_REQUEST = _AnyRequest()


class TestListRepoContents:
    @pytest.mark.asyncio
    async def test_the_job_branch_is_the_default_ref(self):
        deps = _deps()

        await list_repo_contents(
            _request(), JOB_ID, path="src", ref=None, dependencies=deps
        )

        deps.repo_reads.forge.list_contents.assert_awaited_once_with(
            REPO, "src", ref=BRANCH
        )

    @pytest.mark.asyncio
    async def test_an_explicit_ref_wins_over_the_job_branch(self):
        deps = _deps()

        await list_repo_contents(
            _request(), JOB_ID, path="src", ref="v2", dependencies=deps
        )

        deps.repo_reads.forge.list_contents.assert_awaited_once_with(
            REPO, "src", ref="v2"
        )

    @pytest.mark.asyncio
    async def test_a_missing_path_reports_the_root_as_a_slash(self):
        deps = _deps(forge=_forge(list_contents=AsyncMock(return_value=None)))

        with pytest.raises(HTTPException) as exc:
            await list_repo_contents(
                _request(), JOB_ID, path="", ref=None, dependencies=deps
            )

        assert exc.value.status_code == 404
        assert exc.value.detail == f"Path '/' not found in repo for job '{JOB_ID}'"

    @pytest.mark.asyncio
    async def test_an_empty_listing_is_returned_not_refused(self):
        deps = _deps(forge=_forge(list_contents=AsyncMock(return_value=[])))

        assert (
            await list_repo_contents(
                _request(), JOB_ID, path="src", ref=None, dependencies=deps
            )
            == []
        )


class TestGetRepoFile:
    @pytest.mark.asyncio
    async def test_returns_path_content_and_size(self):
        deps = _deps()

        assert await get_repo_file(
            _request(), JOB_ID, path="a.py", ref=None, dependencies=deps
        ) == {"path": "a.py", "content": "hello", "encoding": "utf-8", "size": 5}
        deps.repo_reads.forge.get_file_bytes.assert_awaited_once_with(
            REPO, "a.py", ref=BRANCH
        )

    @pytest.mark.asyncio
    async def test_a_binary_file_is_served_base64_not_a_404(self):
        # A PDF deliverable: the header is ASCII but the body bytes are not
        # UTF-8, which used to read as "not found".
        pdf = b"%PDF-1.7\n\xe2\xe3\xcf\xd3\n\x00\xff\x89"
        deps = _deps(forge=_forge(get_file_bytes=AsyncMock(return_value=pdf)))

        result = await get_repo_file(
            _request(), JOB_ID, path="output/report.pdf", ref=None, dependencies=deps
        )

        assert result == {
            "path": "output/report.pdf",
            "content": base64.b64encode(pdf).decode("ascii"),
            "encoding": "base64",
            "size": len(pdf),
        }
        assert base64.b64decode(result["content"]) == pdf

    @pytest.mark.asyncio
    async def test_a_binary_file_through_the_real_gitea_client_is_not_a_404(self):
        # The original bug lived in the client: its UTF-8 decode raised, the
        # broad except returned None, and the route said "not found".
        blob = b"SQLite format 3\x00\x10\x00\x01\x01\x00@  \x00\x00\x00\x02\xff\xfe"

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={"type": "file", "content": base64.b64encode(blob).decode()},
            )

        client = gitea_mod.GiteaClient.__new__(gitea_mod.GiteaClient)
        client._turns = CommitTurns()
        client._initialized = True
        client._url = "http://gitea"
        client._user = "srw"
        client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        deps = _deps(forge=client)

        result = await get_repo_file(
            _request(), JOB_ID, path="output/shop.db", ref=None, dependencies=deps
        )

        assert result["encoding"] == "base64"
        assert result["size"] == len(blob)
        assert base64.b64decode(result["content"]) == blob

    @pytest.mark.asyncio
    async def test_utf8_text_keeps_its_character_length_as_size(self):
        text = "Größe: 3 €"
        deps = _deps(
            forge=_forge(get_file_bytes=AsyncMock(return_value=text.encode("utf-8")))
        )

        assert await get_repo_file(
            _request(), JOB_ID, path="notes.md", ref=None, dependencies=deps
        ) == {"path": "notes.md", "content": text, "encoding": "utf-8", "size": 10}

    @pytest.mark.asyncio
    async def test_a_missing_file_is_a_404_naming_the_path(self):
        deps = _deps(forge=_forge(get_file_bytes=AsyncMock(return_value=None)))

        with pytest.raises(HTTPException) as exc:
            await get_repo_file(
                _request(), JOB_ID, path="gone.py", ref=None, dependencies=deps
            )

        assert exc.value.status_code == 404
        assert (
            exc.value.detail == f"File 'gone.py' not found in repo for job '{JOB_ID}', "
            "or too large to read"
        )

    @pytest.mark.asyncio
    async def test_an_empty_file_is_served_not_treated_as_missing(self):
        deps = _deps(forge=_forge(get_file_bytes=AsyncMock(return_value=b"")))

        assert await get_repo_file(
            _request(), JOB_ID, path="empty", ref=None, dependencies=deps
        ) == {"path": "empty", "content": "", "encoding": "utf-8", "size": 0}


class TestListRepoCommits:
    @pytest.mark.asyncio
    async def test_the_literal_main_default_is_replaced_by_the_job_branch(self):
        deps = _deps()

        await list_repo_commits(
            _request(),
            JOB_ID,
            sha="main",
            since_ref=None,
            page=1,
            limit=20,
            dependencies=deps,
        )

        deps.repo_reads.forge.get_commits.assert_awaited_once_with(
            REPO, sha=BRANCH, page=1, limit=20
        )

    @pytest.mark.asyncio
    async def test_main_survives_when_the_job_has_no_branch(self):
        deps = _deps(resolve=AsyncMock(return_value=(REPO, None)))

        await list_repo_commits(
            _request(),
            JOB_ID,
            sha="main",
            since_ref=None,
            page=1,
            limit=20,
            dependencies=deps,
        )

        deps.repo_reads.forge.get_commits.assert_awaited_once_with(
            REPO, sha="main", page=1, limit=20
        )

    @pytest.mark.asyncio
    async def test_since_ref_goes_through_the_compare_path_and_is_returned_raw(self):
        deps = _deps()

        result = await list_repo_commits(
            _request(),
            JOB_ID,
            sha="main",
            since_ref="base-sha",
            page=1,
            limit=20,
            dependencies=deps,
        )

        deps.repo_reads.forge.get_commits_between.assert_awaited_once_with(
            REPO, "base-sha", BRANCH
        )
        deps.repo_reads.forge.get_commits.assert_not_awaited()
        assert result == {"total_commits": 1, "commits": []}

    @pytest.mark.asyncio
    async def test_a_failed_compare_names_both_refs(self):
        deps = _deps(forge=_forge(get_commits_between=AsyncMock(return_value=None)))

        with pytest.raises(HTTPException) as exc:
            await list_repo_commits(
                _request(),
                JOB_ID,
                sha="main",
                since_ref="base-sha",
                page=1,
                limit=20,
                dependencies=deps,
            )

        assert exc.value.status_code == 404
        assert exc.value.detail == (
            f"Could not compare base-sha...{BRANCH} in repo for job '{JOB_ID}'"
        )

    @pytest.mark.asyncio
    async def test_a_listing_is_wrapped_with_its_length(self):
        deps = _deps()

        assert await list_repo_commits(
            _request(),
            JOB_ID,
            sha="abc",
            since_ref=None,
            page=2,
            limit=5,
            dependencies=deps,
        ) == {"total_commits": 1, "commits": [{"sha": "abc"}]}

    @pytest.mark.asyncio
    async def test_no_commits_is_a_404(self):
        deps = _deps(forge=_forge(get_commits=AsyncMock(return_value=None)))

        with pytest.raises(HTTPException) as exc:
            await list_repo_commits(
                _request(),
                JOB_ID,
                sha="abc",
                since_ref=None,
                page=1,
                limit=20,
                dependencies=deps,
            )

        assert exc.value.status_code == 404
        assert exc.value.detail == f"No commits found in repo for job '{JOB_ID}'"


class TestGetRepoDiff:
    @pytest.mark.asyncio
    async def test_the_job_branch_is_not_substituted_into_a_diff(self):
        deps = _deps()

        result = await get_repo_diff(
            _request(), JOB_ID, base="aaa", head="HEAD", dependencies=deps
        )

        deps.repo_reads.forge.get_diff.assert_awaited_once_with(REPO, "aaa", "HEAD")
        assert result == {"base": "aaa", "head": "HEAD", "diff": "--- a\n+++ b\n"}

    @pytest.mark.asyncio
    async def test_a_missing_diff_names_both_refs(self):
        deps = _deps(forge=_forge(get_diff=AsyncMock(return_value=None)))

        with pytest.raises(HTTPException) as exc:
            await get_repo_diff(
                _request(), JOB_ID, base="aaa", head="bbb", dependencies=deps
            )

        assert exc.value.status_code == 404
        assert exc.value.detail == (
            f"Could not get diff aaa...bbb in repo for job '{JOB_ID}'"
        )


class TestListRepoTags:
    @pytest.mark.asyncio
    async def test_tags_are_filtered_to_the_jobs_short_id_prefix(self):
        deps = _deps()

        assert await list_repo_tags(
            _request(), JOB_ID, all_jobs=False, dependencies=deps
        ) == [{"name": "a6fa6f2a-v1", "sha": "1"}]

    @pytest.mark.asyncio
    async def test_all_jobs_returns_the_whole_repo(self):
        deps = _deps()

        assert (
            len(
                await list_repo_tags(
                    _request(), JOB_ID, all_jobs=True, dependencies=deps
                )
            )
            == 2
        )

    @pytest.mark.asyncio
    async def test_no_tags_at_all_is_a_404(self):
        deps = _deps(forge=_forge(get_tags=AsyncMock(return_value=None)))

        with pytest.raises(HTTPException) as exc:
            await list_repo_tags(_request(), JOB_ID, all_jobs=False, dependencies=deps)

        assert exc.value.status_code == 404
        assert exc.value.detail == f"No tags found in repo for job '{JOB_ID}'"

    @pytest.mark.asyncio
    async def test_an_empty_tag_list_is_not_a_404(self):
        deps = _deps(forge=_forge(get_tags=AsyncMock(return_value=[])))

        assert (
            await list_repo_tags(_request(), JOB_ID, all_jobs=False, dependencies=deps)
            == []
        )


# =============================================================================
# Wire: paths, query parameters and per-invocation dependency resolution
# =============================================================================


class TestJobRepoWire:
    def test_routes_keep_their_paths_and_methods(self):
        app = mount_router(job_repo_router)
        # ``app.routes`` is not the API on FastAPI >= 0.139: an include is one
        # ``_IncludedRouter`` wrapper with no path or methods of its own, so the
        # obvious comprehension silently sees zero of these routes. The pin is
        # ``fastapi>=0.109.0``, so a fresh install resolves the new shape while a
        # long-lived venv sits on the old one — read it through the helper.
        declared = {
            (route.path, tuple(sorted(route.methods)))
            for route in mounted_route_objects(app)
        }

        assert ("/api/jobs/{job_id}/repo/contents", ("GET",)) in declared
        assert ("/api/jobs/{job_id}/repo/file", ("GET",)) in declared
        assert ("/api/jobs/{job_id}/repo/commits", ("GET",)) in declared
        assert ("/api/jobs/{job_id}/repo/diff", ("GET",)) in declared
        assert ("/api/jobs/{job_id}/repo/tags", ("GET",)) in declared

    def test_required_query_parameters_are_still_required(self):
        deps = _deps()
        app = mount_router(
            job_repo_router,
            factories={"job_repo_dependencies_factory": lambda: deps},
        )

        with TestClient(app) as client:
            assert client.get(f"/api/jobs/{JOB_ID}/repo/file").status_code == 422
            assert client.get(f"/api/jobs/{JOB_ID}/repo/diff").status_code == 422
            # contents/commits/tags all have defaults for every parameter.
            assert client.get(f"/api/jobs/{JOB_ID}/repo/contents").status_code == 200
            assert client.get(f"/api/jobs/{JOB_ID}/repo/commits").status_code == 200
            assert client.get(f"/api/jobs/{JOB_ID}/repo/tags").status_code == 200

    def test_the_commit_limit_bounds_are_enforced_by_the_route(self):
        deps = _deps()
        app = mount_router(
            job_repo_router,
            factories={"job_repo_dependencies_factory": lambda: deps},
        )

        with TestClient(app) as client:
            assert (
                client.get(
                    f"/api/jobs/{JOB_ID}/repo/commits", params={"limit": 101}
                ).status_code
                == 422
            )
            assert (
                client.get(
                    f"/api/jobs/{JOB_ID}/repo/commits", params={"page": 0}
                ).status_code
                == 422
            )

    def test_a_rebound_forge_is_observed_by_the_next_dependency_build(self):
        first = _deps()
        second = _deps(forge=_forge(is_initialized=False))
        holder = {"deps": first}
        app = mount_router(
            job_repo_router,
            factories={"job_repo_dependencies_factory": lambda: holder["deps"]},
        )

        with TestClient(app) as client:
            assert client.get(f"/api/jobs/{JOB_ID}/repo/tags").status_code == 200
            holder["deps"] = second
            response = client.get(f"/api/jobs/{JOB_ID}/repo/tags")

        assert response.status_code == 503
        assert response.json() == {"detail": "Gitea not available"}


class TestVirtualJobFiles:
    @pytest.fixture
    def virtual(self, monkeypatch):
        from shared.runtime.core.backends.object_store import InMemoryObjectStore
        from orchestrator.services import virtual_workspace
        from shared.runtime.core.backends import rclone

        class Store(InMemoryObjectStore):
            def list_bounded(self, prefix, max_bytes, max_entries):
                return self.list(prefix)

            def get_bounded(self, key, limit):
                raw = self.get(key)
                if len(raw) > limit:
                    raise rclone.RcloneSizeLimitExceeded(limit, len(raw))
                return raw

        storage = Store()
        monkeypatch.setattr(
            virtual_workspace,
            "virtual_workspace_rclone_spec",
            lambda: {
                "type": "s3",
                "root": "workspace-bucket",
                "config": {},
            },
        )
        monkeypatch.setattr(rclone, "RcloneObjectStore", lambda **_kwargs: storage)
        job = {"id": JOB_ID, "config_override": {"workspace": {"backend": "virtual"}}}
        deps = _deps(
            forge=_forge(is_initialized=False),
            gate=AsyncMock(side_effect=lambda *_args: (USER, job)),
        )
        deps = replace(
            deps,
            repo_reads=replace(
                deps.repo_reads, get_job=AsyncMock(side_effect=lambda _id: dict(job))
            ),
        )
        app = mount_router(job_repo_router)
        app.state.job_repo_dependencies_factory = lambda: deps
        return SimpleNamespace(
            store=storage, job=job, deps=deps, app=app, prefix=f"jobs/{JOB_ID}/"
        )

    def test_list_and_read_finished_files_without_git(self, virtual):
        virtual.job.update(status="completed", completed_at="2026-11-01T00:00:00Z")
        virtual.store.put(
            virtual.prefix + "output/report.md", "# Report: Köln".encode()
        )
        virtual.store.put(virtual.prefix + "output/empty.txt", b"")
        virtual.store.put("jobs/another-job/output/private.md", b"private")
        with TestClient(virtual.app) as client:
            root = client.get(f"/api/jobs/{JOB_ID}/repo/contents")
            assert root.json() == [
                {"name": "output", "path": "output", "type": "dir", "size": 0}
            ]
            listing = client.get(
                f"/api/jobs/{JOB_ID}/repo/contents", params={"path": "output"}
            )
            assert [entry["path"] for entry in listing.json()] == [
                "output/empty.txt",
                "output/report.md",
            ]
            read = client.get(
                f"/api/jobs/{JOB_ID}/repo/file", params={"path": "output/report.md"}
            )
            assert read.json() == {
                "path": "output/report.md",
                "content": "# Report: Köln",
                "encoding": "utf-8",
                "size": len("# Report: Köln"),
            }
            assert (
                client.get(
                    f"/api/jobs/{JOB_ID}/repo/file", params={"path": "output/empty.txt"}
                ).json()["content"]
                == ""
            )
        virtual.deps.repo_reads.resolve_job_repo.assert_not_awaited()

    @pytest.mark.parametrize(
        "path",
        [
            ".git/config",
            ".subagents/report.md",
            ".cache/token",
            ".ssh/id_rsa",
            "todos.yaml",
            "tools/index.md",
            "output/job_completion.json",
            ".srw_seeded",
            "secrets.txt",
            ".env.production",
            "app/.npmrc",
            ".aws/credentials",
            "output/client.pem",
            "output/id_ed25519",
            "trace.log",
            "citations.db",
            "repos/a/file",
        ],
    )
    def test_internal_files_are_neither_listed_nor_read(self, virtual, path):
        virtual.store.put(virtual.prefix + path, b"private")
        with TestClient(virtual.app) as client:
            assert client.get(f"/api/jobs/{JOB_ID}/repo/contents").json() == []
            response = client.get(
                f"/api/jobs/{JOB_ID}/repo/file", params={"path": path}
            )
            assert response.status_code == 404

    @pytest.mark.parametrize("path", ["app/.env.example", "output/environment.md"])
    def test_ordinary_names_near_credentials_stay_visible(self, virtual, path):
        virtual.store.put(virtual.prefix + path, b"text")
        with TestClient(virtual.app) as client:
            response = client.get(
                f"/api/jobs/{JOB_ID}/repo/file", params={"path": path}
            )
        assert response.json()["content"] == "text"

    @pytest.mark.parametrize(
        "path",
        [
            "../other/file",
            "/output/file",
            "output/../file",
            "output//file",
            "output/./file",
            "a\\b",
            "a\x00b",
        ],
    )
    def test_invalid_paths_never_reach_storage(self, virtual, path, monkeypatch):
        read = AsyncMock()
        monkeypatch.setattr(job_repo_reads, "with_virtual_workspace_store", read)
        with TestClient(virtual.app) as client:
            for endpoint in ["file", "contents"]:
                assert (
                    client.get(
                        f"/api/jobs/{JOB_ID}/repo/{endpoint}", params={"path": path}
                    ).status_code
                    == 422
                )
        read.assert_not_awaited()

    def test_no_files_includes_marker_only_directories(self, virtual):
        virtual.store.put(virtual.prefix + "output/.keep", b"")
        with TestClient(virtual.app) as client:
            response = client.get(f"/api/jobs/{JOB_ID}/repo/contents")
        assert response.status_code == 200
        assert response.json() == []

    @pytest.mark.parametrize("name", ["bad\nname", "bad\\name", "bad\x7fname"])
    def test_unrepresentable_names_do_not_hide_valid_files(self, virtual, name):
        virtual.store.put(virtual.prefix + "output/" + name, b"bad")
        virtual.store.put(virtual.prefix + "output/report.md", b"good")
        with TestClient(virtual.app) as client:
            response = client.get(
                f"/api/jobs/{JOB_ID}/repo/contents", params={"path": "output"}
            )
        assert response.status_code == 200
        assert response.json() == [
            {"name": "report.md", "path": "output/report.md", "type": "file", "size": 4}
        ]

    def test_binary_attachment_is_inert_and_json_shape_is_unchanged(self, virtual):
        raw = b"\x00\xff\x01"
        virtual.store.put(virtual.prefix + "output/Bericht ü.html", raw)
        with TestClient(virtual.app) as client:
            params = {"path": "output/Bericht ü.html"}
            response = client.get(f"/api/jobs/{JOB_ID}/repo/file", params=params)
            assert response.json()["encoding"] == "base64"
            assert base64.b64decode(response.json()["content"]) == raw
            response = client.get(
                f"/api/jobs/{JOB_ID}/repo/file", params={**params, "download": "true"}
            )
        assert response.content == raw
        assert response.headers["content-type"] == "application/octet-stream"
        assert (
            response.headers["content-disposition"]
            == "attachment; filename*=UTF-8''Bericht%20%C3%BC.html"
        )
        assert response.headers["cache-control"] == "private, no-store"
        assert response.headers["x-content-type-options"] == "nosniff"
        assert response.headers["referrer-policy"] == "no-referrer"
        assert (
            response.headers["content-security-policy"] == "default-src 'none'; sandbox"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("download", [False, True])
    @pytest.mark.parametrize("finish", ["sent", "cancelled", "disconnected"])
    async def test_response_capacity_lasts_through_send(
        self, virtual, monkeypatch, download, finish
    ):
        import asyncio
        from orchestrator.services import canvas_files

        slots = asyncio.Semaphore(1)
        monkeypatch.setattr(canvas_files, "_RESPONSE_BUFFER_SEMAPHORE", slots)
        virtual.store.put(virtual.prefix + "output/report.md", b"report")
        original = virtual.store.get_bounded

        def read(*args):
            assert slots.locked()
            return original(*args)

        monkeypatch.setattr(virtual.store, "get_bounded", read)
        response = await get_repo_file(
            _request(),
            JOB_ID,
            path="output/report.md",
            ref=None,
            download=download,
            dependencies=virtual.deps,
        )
        started, allow = asyncio.Event(), asyncio.Event()

        async def send(message):
            if message["type"] == "http.response.body":
                started.set()
                await allow.wait()
                if finish == "disconnected":
                    raise OSError("client disconnected")

        task = asyncio.create_task(response({"type": "http"}, None, send))
        await asyncio.wait_for(started.wait(), 1)
        try:
            assert slots.locked()
        finally:
            if finish == "cancelled":
                task.cancel()
            else:
                allow.set()
        if finish == "sent":
            await task
        else:
            with pytest.raises(
                asyncio.CancelledError if finish == "cancelled" else OSError
            ):
                await task
        assert slots._value == 1

    @pytest.mark.asyncio
    async def test_slow_job_downloads_leave_buffers_for_canvas(
        self, virtual, monkeypatch
    ):
        import asyncio
        from orchestrator.routers import job_repo
        from orchestrator.services import canvas_files

        monkeypatch.setattr(
            canvas_files, "_RESPONSE_BUFFER_SEMAPHORE", asyncio.Semaphore(4)
        )
        monkeypatch.setattr(job_repo, "_JOB_FILE_SLOTS", asyncio.Semaphore(2))
        monkeypatch.setattr(job_repo, "MATERIALIZATION_QUEUE_TIMEOUT", 0.1)
        virtual.store.put(virtual.prefix + "output/report.md", b"report")

        async def download():
            return await get_repo_file(
                _request(),
                JOB_ID,
                path="output/report.md",
                ref=None,
                download=True,
                dependencies=virtual.deps,
            )

        unsent = [await download(), await download()]
        with pytest.raises(HTTPException) as busy:
            await download()
        assert busy.value.status_code == 503
        (await canvas_files.acquire_canvas_response_lease()).release()
        unsent[0]._lease.release()
        await download()

    @pytest.mark.asyncio
    async def test_response_capacity_is_reserved_before_reading(
        self, virtual, monkeypatch
    ):
        import asyncio
        from orchestrator.services import canvas_files

        slots = asyncio.Semaphore(0)
        monkeypatch.setattr(canvas_files, "_RESPONSE_BUFFER_SEMAPHORE", slots)
        monkeypatch.setattr(canvas_files, "MATERIALIZATION_QUEUE_TIMEOUT", 0.01)
        read = AsyncMock()
        monkeypatch.setattr(job_repo_reads, "with_virtual_workspace_store", read)
        with pytest.raises(HTTPException) as raised:
            await get_repo_file(
                _request(),
                JOB_ID,
                path="output/report.md",
                ref=None,
                download=True,
                dependencies=virtual.deps,
            )
        assert raised.value.status_code == 503
        assert raised.value.detail == "Workspace storage is busy"
        assert slots._value == 0
        read.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure", ["storage", "source", "access"])
    async def test_response_capacity_is_released_before_send_on_error(
        self, virtual, monkeypatch, failure
    ):
        import asyncio
        from orchestrator.services import canvas_files

        slots = asyncio.Semaphore(1)
        monkeypatch.setattr(canvas_files, "_RESPONSE_BUFFER_SEMAPHORE", slots)
        if failure != "storage":
            virtual.store.put(virtual.prefix + "output/report.md", b"report")
        if failure == "source":
            virtual.deps.repo_reads.get_job.side_effect = lambda _id: None
        if failure == "access":
            virtual.deps.require_job_access.side_effect = [
                (USER, virtual.job),
                HTTPException(403, "Access denied"),
            ]
        with pytest.raises(HTTPException) as raised:
            await get_repo_file(
                _request(),
                JOB_ID,
                path="output/report.md",
                ref=None,
                download=True,
                dependencies=virtual.deps,
            )
        assert (
            raised.value.status_code
            == {"storage": 404, "source": 409, "access": 403}[failure]
        )
        assert slots._value == 1

    @pytest.mark.parametrize("endpoint", ["contents", "file"])
    def test_outage_is_a_sanitized_error(self, virtual, monkeypatch, endpoint):
        def fail(*_args):
            raise RuntimeError("private-bucket/credential/endpoint")

        monkeypatch.setattr(virtual.store, "list", fail)
        monkeypatch.setattr(virtual.store, "get_bounded", fail)
        with TestClient(virtual.app) as client:
            response = client.get(
                f"/api/jobs/{JOB_ID}/repo/{endpoint}",
                params={"path": "output/report.md"},
            )
        assert response.status_code == 503
        assert "private-bucket" not in response.text

    def test_missing_is_404_and_oversize_is_413(self, virtual, monkeypatch):
        monkeypatch.setattr(job_repo_reads, "MAX_JOB_FILE_BYTES", 4)
        virtual.store.put(virtual.prefix + "output/big", b"12345")
        with TestClient(virtual.app) as client:
            for name, status in [("absent", 404), ("big", 413)]:
                response = client.get(
                    f"/api/jobs/{JOB_ID}/repo/file", params={"path": f"output/{name}"}
                )
                assert response.status_code == status

    @pytest.mark.parametrize("endpoint", ["contents", "file"])
    def test_a_workspace_change_during_read_is_refused(
        self, virtual, monkeypatch, endpoint
    ):
        virtual.store.put(virtual.prefix + "output/report.md", b"report")
        method = "list" if endpoint == "contents" else "get_bounded"
        original = getattr(virtual.store, method)

        def change(*args):
            result = original(*args)
            virtual.job["config_override"]["workspace"]["backend"] = "sandbox"
            return result

        monkeypatch.setattr(virtual.store, method, change)
        with TestClient(virtual.app) as client:
            response = client.get(
                f"/api/jobs/{JOB_ID}/repo/{endpoint}",
                params={"path": "output/report.md" if endpoint == "file" else ""},
            )
        assert response.status_code == 409

    def test_access_revoked_during_download_withholds_bytes(self, virtual, monkeypatch):
        virtual.store.put(virtual.prefix + "output/report.md", b"private")
        gate = virtual.deps.require_job_access

        async def revoke(*args):
            if gate.await_count > 1:
                raise HTTPException(403, "Access denied")
            return USER, virtual.job

        gate.side_effect = revoke
        with TestClient(virtual.app) as client:
            response = client.get(
                f"/api/jobs/{JOB_ID}/repo/file",
                params={"path": "output/report.md", "download": True},
            )
        assert response.status_code == 403
        assert b"private" not in response.content

    @pytest.mark.parametrize("endpoint", ["contents", "file"])
    def test_virtual_revisions_are_refused(self, virtual, endpoint):
        with TestClient(virtual.app) as client:
            response = client.get(
                f"/api/jobs/{JOB_ID}/repo/{endpoint}",
                params={"path": "output/report.md", "ref": "main"},
            )
        assert response.status_code == 400

    def test_upgraded_job_uses_git_including_files_copied_from_virtual(self, virtual):
        virtual.job["config_override"]["workspace"]["backend"] = "sandbox"
        virtual.deps.repo_reads.forge.is_initialized = True
        virtual.deps.repo_reads.forge.get_file_bytes.return_value = (
            b"copied report and new edits"
        )
        with TestClient(virtual.app) as client:
            response = client.get(
                f"/api/jobs/{JOB_ID}/repo/file", params={"path": "output/report.md"}
            )
        assert response.json()["content"] == "copied report and new edits"
        virtual.deps.repo_reads.forge.get_file_bytes.assert_awaited_once_with(
            REPO, "output/report.md", ref=BRANCH
        )

    @pytest.mark.parametrize(
        "bad_key", ["jobs/other/output/secret", f"jobs/{JOB_ID}/output/../../secret"]
    )
    def test_provider_cannot_return_a_path_outside_the_job(
        self, virtual, monkeypatch, bad_key
    ):
        from shared.runtime.core.backends.object_store import ObjectInfo

        monkeypatch.setattr(
            virtual.store, "list", lambda _prefix: [ObjectInfo(bad_key, 1)]
        )
        with TestClient(virtual.app) as client:
            response = client.get(f"/api/jobs/{JOB_ID}/repo/contents")
        assert response.status_code in {422, 503}

    def test_provider_cannot_return_a_sibling_directory(self, virtual, monkeypatch):
        from shared.runtime.core.backends.object_store import ObjectInfo

        monkeypatch.setattr(
            virtual.store,
            "list",
            lambda _prefix: [ObjectInfo(virtual.prefix + "other/private.md", 1)],
        )
        with TestClient(virtual.app) as client:
            response = client.get(
                f"/api/jobs/{JOB_ID}/repo/contents", params={"path": "output"}
            )
        assert response.status_code == 503

    @pytest.mark.parametrize("kind", [None, "memory"])
    def test_non_durable_storage_is_unavailable_not_empty(
        self, virtual, monkeypatch, kind
    ):
        from orchestrator.services import virtual_workspace

        monkeypatch.setattr(
            virtual_workspace,
            "virtual_workspace_rclone_spec",
            lambda: None if kind is None else {"type": kind},
        )
        with TestClient(virtual.app) as client:
            assert client.get(f"/api/jobs/{JOB_ID}/repo/contents").status_code == 503


@pytest.mark.asyncio
async def test_virtual_job_file_growth_is_bounded_in_the_transport(
    monkeypatch, tmp_path
):
    import os
    from orchestrator.services import virtual_workspace
    from tests.test_canvas_slice1_backend import _write_streaming_rclone

    _write_streaming_rclone(tmp_path)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ.get('PATH', '')}")
    marker = tmp_path / "terminated"
    monkeypatch.setattr(
        virtual_workspace,
        "virtual_workspace_rclone_spec",
        lambda: {
            "type": "s3",
            "root": "bucket",
            "config": {"marker": str(marker)},
        },
    )
    monkeypatch.setattr(job_repo_reads, "MAX_JOB_FILE_BYTES", 1024)
    job = {"id": JOB_ID, "config_override": {"workspace": {"backend": "virtual"}}}
    deps = _deps()
    with pytest.raises(HTTPException) as raised:
        await job_repo_reads.get_repo_file(
            job_id=JOB_ID,
            path="output/report.md",
            ref=None,
            authorized_job=job,
            dependencies=deps.repo_reads,
        )
    assert raised.value.status_code == 413
    with pytest.raises(ProcessLookupError):
        os.kill(int(marker.read_text()), 0)


@pytest.mark.parametrize("mode", ["bytes", "entries"])
def test_virtual_listing_overflow_is_a_plain_413(monkeypatch, tmp_path, mode):
    import os
    from orchestrator.services import virtual_workspace
    from tests.test_rclone_object_store import _write_listing_rclone

    _write_listing_rclone(tmp_path)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ.get('PATH', '')}")
    marker = tmp_path / "pid"
    monkeypatch.setattr(
        virtual_workspace,
        "virtual_workspace_rclone_spec",
        lambda: {"type": "s3", "config": {"mode": mode, "marker": str(marker)}},
    )
    monkeypatch.setattr(job_repo_reads, "MAX_JOB_LIST_BYTES", 4096)
    monkeypatch.setattr(job_repo_reads, "MAX_JOB_LIST_ENTRIES", 3)
    job = {"id": JOB_ID, "config_override": {"workspace": {"backend": "virtual"}}}
    deps = _deps(gate=AsyncMock(return_value=(USER, job)))
    app = mount_router(job_repo_router)
    app.state.job_repo_dependencies_factory = lambda: deps
    with TestClient(app) as client:
        response = client.get(f"/api/jobs/{JOB_ID}/repo/contents")
    assert response.status_code == 413
    assert response.json() == {"detail": "Directory listing is too large"}
    with pytest.raises(ProcessLookupError):
        os.kill(int(marker.read_text()), 0)


@pytest.mark.asyncio
async def test_cancelled_storage_request_keeps_capacity_until_worker_exits(monkeypatch):
    import asyncio
    import threading
    from orchestrator.services import virtual_workspace
    from shared.runtime.core.backends import rclone

    started = threading.Event()
    release = threading.Event()
    second_started = threading.Event()
    closed = []
    monkeypatch.setattr(
        virtual_workspace, "_WORKSPACE_READ_SLOTS", asyncio.Semaphore(1)
    )
    monkeypatch.setattr(
        virtual_workspace,
        "virtual_workspace_rclone_spec",
        lambda: {"type": "s3", "root": "bucket"},
    )
    monkeypatch.setattr(
        rclone,
        "RcloneObjectStore",
        lambda **_kwargs: SimpleNamespace(close=lambda: closed.append(True)),
    )

    def blocking(_store):
        started.set()
        assert release.wait(5)

    task = asyncio.create_task(virtual_workspace.with_virtual_workspace_store(blocking))
    while not started.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    second = asyncio.create_task(
        virtual_workspace.with_virtual_workspace_store(
            lambda _store: second_started.set()
        )
    )
    try:
        await asyncio.sleep(0.05)
        assert not second_started.is_set()
        assert closed == []
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    await second
    assert second_started.is_set()
    assert closed == [True, True]


@pytest.mark.asyncio
@pytest.mark.parametrize("caller_kind", ["owner", "outsider", "other_project_scope"])
async def test_virtual_files_keep_the_real_job_access_gate(
    monkeypatch,
    user_a,
    user_b,
    project_b,
    job_a,
    fake_db,
    fake_request,
    caller_kind,
):
    from orchestrator.security import access
    from shared.runtime.core.backends.object_store import InMemoryObjectStore

    job_a["config_override"] = {"workspace": {"backend": "virtual"}}
    caller = user_b if caller_kind == "outsider" else dict(user_a)
    if caller_kind == "other_project_scope":
        caller.update(auth_method="mcp", scopes=[f"project:{project_b['id']}"])
    monkeypatch.setattr(access, "require_approved_user", AsyncMock(return_value=caller))
    storage = InMemoryObjectStore()
    storage.put(f"jobs/{job_a['id']}/output/report.md", b"report")
    monkeypatch.setattr(
        storage,
        "list_bounded",
        lambda prefix, _bytes, _entries: storage.list(prefix),
        raising=False,
    )

    async def read(operation):
        return operation(storage)

    storage_call = AsyncMock(side_effect=read)
    monkeypatch.setattr(job_repo_reads, "with_virtual_workspace_store", storage_call)
    deps = JobRepoDependencies(
        store=fake_db,
        repo_reads=job_repo_reads.JobRepoReadDependencies(
            forge=_forge(is_initialized=False),
            resolve_job_repo=AsyncMock(),
            get_job=fake_db.get_job,
        ),
    )
    if caller_kind == "owner":
        entries = await list_repo_contents(
            fake_request, str(job_a["id"]), path="", ref=None, dependencies=deps
        )
        assert entries == [
            {"name": "output", "path": "output", "type": "dir", "size": 0}
        ]
    else:
        with pytest.raises(HTTPException) as raised:
            await list_repo_contents(
                fake_request, str(job_a["id"]), path="", ref=None, dependencies=deps
            )
        assert raised.value.status_code == 403
        storage_call.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("size", [0, 20 * 1024 * 1024])
async def test_git_download_distinguishes_empty_from_omitted_content(size):
    deps = _deps(
        forge=_forge(
            get_file_bytes=AsyncMock(return_value=b""),
            list_contents=AsyncMock(
                return_value=[{"path": "output/report.pdf", "size": size}]
            ),
        )
    )
    if size:
        with pytest.raises(HTTPException) as raised:
            await get_repo_file(
                _request(),
                JOB_ID,
                path="output/report.pdf",
                ref=None,
                download=True,
                dependencies=deps,
            )
        assert raised.value.status_code == 413
    else:
        response = await get_repo_file(
            _request(),
            JOB_ID,
            path="output/report.pdf",
            ref=None,
            download=True,
            dependencies=deps,
        )
        assert response.body == b""
        assert response.headers["content-type"] == "application/octet-stream"
