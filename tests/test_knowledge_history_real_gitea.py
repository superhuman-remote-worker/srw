"""Follow a note across a push and three overlapping Gitea 1.22 path pages."""

from __future__ import annotations

import secrets
import time
import uuid
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import docker
import httpx
import pytest
import pytest_asyncio

from orchestrator.security.knowledge_access import KnowledgeBase
from orchestrator.services.gitea import GiteaClient
from orchestrator.services.kb_changes import FeedMemory
from orchestrator.services.kb_history import History
from orchestrator.services.kb_reindex import KbRepoRef

OLD = "knowledge/menu.md"
NEW = "knowledge/party/menu.md"
REPO = "party"


@pytest.fixture
def server(monkeypatch):
    try:
        engine = docker.from_env()
    except docker.errors.DockerException as exc:
        pytest.skip(f"no container runtime: {exc}")
    with closing(engine):
        container = engine.containers.run(
            "gitea/gitea:1.22-rootless",
            detach=True,
            ports={"3000/tcp": ("127.0.0.1", None)},
            tmpfs={
                "/var/lib/gitea": "uid=1000,gid=1000,exec",
                "/etc/gitea": "uid=1000,gid=1000",
                "/tmp": "mode=1777",
            },
            environment={
                "GITEA__server__DISABLE_SSH": "true",
                "GITEA__security__INSTALL_LOCK": "true",
                "GITEA__database__DB_TYPE": "sqlite3",
                "GITEA__repository__DEFAULT_BRANCH": "main",
                "GITEA__service__DISABLE_REGISTRATION": "true",
            },
        )
        try:
            container.reload()
            port = container.ports["3000/tcp"][0]["HostPort"]
            url = f"http://127.0.0.1:{port}"
            with httpx.Client(base_url=url, timeout=1) as http:
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    try:
                        if http.get("/api/v1/version").is_success:
                            break
                    except httpx.TransportError:
                        pass
                    time.sleep(0.1)
                else:
                    pytest.fail("Gitea did not start")

            password = secrets.token_hex(16)
            monkeypatch.setenv("GITEA_INTERNAL_URL", url)
            monkeypatch.setenv("GITEA_ADMIN_USER", "baker")
            monkeypatch.setenv("GITEA_ADMIN_PASSWORD", password)

            def shell(script):
                result = container.exec_run(
                    ["sh", "-ec", script], environment={"PASS": password}, demux=True
                )
                stdout, stderr = result.output
                assert result.exit_code == 0, stderr
                return (stdout or b"").decode().splitlines()

            shell(
                "gitea admin user create --config /etc/gitea/app.ini --username baker "
                '--email baker@example.invalid --password "$PASS" --admin --must-change-password=false'
            )
            yield shell
        finally:
            container.remove(force=True, v=True)


@pytest_asyncio.fixture
async def forge(server):
    client = GiteaClient()
    try:
        assert await client.ensure_initialized()
        assert await client.create_repo(REPO, intent_marker=str(uuid.uuid4()))
        yield client
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_history_through_gitea(forge, server):
    commits = server(f"""
        git clone -q "http://baker:$PASS@127.0.0.1:3000/baker/{REPO}.git" /tmp/menu
        cd /tmp/menu
        git config user.name Baker
        git config user.email baker@example.invalid
        mkdir -p knowledge/party
        echo Pie > {OLD}
        git add {OLD}
        git commit -qm menu
        echo Cake >> {OLD}
        git commit -qam dessert
        git mv {OLD} {NEW}
        git commit -qm move
        move=$(git rev-parse HEAD)
        git rm -q {NEW}
        git commit -qm delete
        git restore --source="$move" --staged --worktree {NEW}
        git commit -qm "kb: restore menu" -m "SRW-Restored: $move"
        for i in $(seq 1 130); do
            echo "$i" >> {NEW}
            git commit -qam "edit $i"
        done
        git log -135 --format=%H
        other=$(git commit-tree HEAD^{{tree}} -p HEAD -m side)
        git merge -q --no-ff -m merge "$other"
        git push -q
    """)
    assert len(set(commits)) == 135
    *edits, restored, gone, move, edited, made = commits
    expected = [(sha, "changed", NEW) for sha in edits] + [
        (restored, "restored", NEW),
        (gone, "deleted", NEW),
        (move, "moved", NEW),
        (edited, "changed", OLD),
        (made, "created", OLD),
    ]
    kb = KnowledgeBase(id=uuid.uuid4(), name="Party", role="owner")
    ref = KbRepoRef(forge="gitea", repo_url="", owner="baker", repo=REPO, branch="main")
    index = SimpleNamespace(fetch=AsyncMock(return_value=[]))
    history = History(kb, ref, forge, SimpleNamespace(vector_db=index), FeedMemory())
    seen, cursor = [], None
    for _ in range(len(expected)):
        page = await history.versions("menu", 20, cursor)
        assert len(page["versions"]) <= 20
        seen.extend(page["versions"])
        cursor = page["cursor"]
        if cursor is None:
            break
    else:
        pytest.fail("history never ended")
    assert [(v["commit"], v["change"], v["path"]) for v in seen] == expected
    assert seen[-3]["moved_from"] == OLD and seen[-5]["restored_from"] == move
    assert (await history.note("menu", edited))["body"] == "Pie\nCake\n"

    # Cursors can start a fresh log at each turn. Ask the forge for later
    # pages of one fixed log too, where the second page overlaps the third.
    for number in range(1, 5):
        page = await forge.get_commits(REPO, sha=edits[0], path=NEW, page=number)
        start = (number - 1) * 50
        assert [c["sha"] for c in page] == commits[:-2][start : start + 50]
        assert [c["parents"] for c in page] == [
            [sha] for sha in commits[1:-1][start : start + 50]
        ]
    assert [c["sha"] for c in await forge.get_commits(REPO, path=OLD)] == [
        move,
        edited,
        made,
    ]
    assert await forge.get_commits(REPO, path="knowledge/absent.md") == []
    unknown = "1" * 40
    assert await forge.get_commits(REPO, sha=unknown, path=NEW) is None
    for sha, exists in ((gone, True), (unknown, False)):
        assert await forge.commit_exists(REPO, sha) is exists
        assert (await forge.read_text_file(REPO, NEW, ref=sha)).status == "missing"
